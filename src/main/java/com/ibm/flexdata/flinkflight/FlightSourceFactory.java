//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight;

import com.google.protobuf.util.JsonFormat;
import io.substrait.proto.Plan;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.flink.api.connector.source.Boundedness;

import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

/**
 * Factory that creates a {@link FlightSource} from a
 * {@link org.apache.flink.table.api.TableDescriptor}.
 *
 * <p>
 * Registered under the connector identifier {@value #IDENTIFIER} via Java SPI
 * ({@code META-INF/services/org.apache.flink.table.factories.Factory}).
 */
public class FlightSourceFactory implements DynamicTableSourceFactory {

	public static final String IDENTIFIER = "flight-source";

	// Flight server connection options
	public static final String FLIGHT_SERVER_PREFIX = "flight_server";
	public static final ConfigOption<String> SERVER_GRPC_URL = ConfigOptions
			.key(FLIGHT_SERVER_PREFIX + ".grpc_url").stringType().noDefaultValue();
	public static final ConfigOption<String> SERVER_TLS_ROOT_CERTS_B64 = ConfigOptions
			.key(FLIGHT_SERVER_PREFIX + ".tls_root_certs_b64").stringType().noDefaultValue();
	public static final ConfigOption<String> SERVER_CERT_CHAIN_B64 = ConfigOptions
			.key(FLIGHT_SERVER_PREFIX + ".cert_chain_b64").stringType().noDefaultValue();
	public static final ConfigOption<String> SERVER_PRIVATE_KEY_B64 = ConfigOptions
			.key(FLIGHT_SERVER_PREFIX + ".private_key_b64").stringType().noDefaultValue();
	public static final ConfigOption<String> SERVER_OVERRIDE_HOSTNAME = ConfigOptions
			.key(FLIGHT_SERVER_PREFIX + ".override_hostname").stringType().noDefaultValue();
	public static final ConfigOption<Boolean> SERVER_DISABLE_SERVER_VERIFICATION = ConfigOptions
			.key(FLIGHT_SERVER_PREFIX + ".disable_server_verification").booleanType().defaultValue(false);
	public static final ConfigOption<List<String>> DESCRIPTOR_PATH = ConfigOptions.key("flight_descriptor.path")
			.stringType().asList().noDefaultValue();

	public static final ConfigOption<String> DESCRIPTOR_COMMAND_B64 = ConfigOptions.key("flight_descriptor.command_b64")
			.stringType().noDefaultValue();
	public static final ConfigOption<Boolean> DESCRIPTOR_IS_COMMAND = ConfigOptions
			.key("flight_descriptor.is_command").booleanType().defaultValue(false);

	/**
	 * Optional SQL query. When set, Flight SQL protocol is used instead of plain Flight:
	 * the query is executed via {@code FlightSqlClient.execute(sql)} and the resulting
	 * {@link org.apache.arrow.flight.FlightInfo} drives split discovery.
	 *
	 * <p>Mutually exclusive with {@link #QUERY_SUBSTRAIT_B64} and {@link #QUERY_SUBSTRAIT_JSON}.
	 */
	public static final ConfigOption<String> QUERY_SQL = ConfigOptions
			.key("query.sql").stringType().noDefaultValue();

	/**
	 * Optional Substrait plan, Base64-encoded serialised protobuf bytes.
	 * When set, Flight SQL {@code executeSubstrait} is used instead of plain Flight or SQL.
	 *
	 * <p>Mutually exclusive with {@link #QUERY_SQL} and {@link #QUERY_SUBSTRAIT_JSON}.
	 */
	public static final ConfigOption<String> QUERY_SUBSTRAIT_B64 = ConfigOptions
			.key("query.substrait.b64").stringType().noDefaultValue();

	/**
	 * Optional Substrait plan as a JSON-encoded protobuf message (Protobuf JSON format).
	 * When set, Flight SQL {@code executeSubstrait} is used instead of plain Flight or SQL.
	 * The JSON is parsed into a {@link Plan} protobuf and serialised to bytes at planning time.
	 *
	 * <p>Mutually exclusive with {@link #QUERY_SQL} and {@link #QUERY_SUBSTRAIT_B64}.
	 */
	public static final ConfigOption<String> QUERY_SUBSTRAIT_JSON = ConfigOptions
			.key("query.substrait.json").stringType().noDefaultValue();

	/** Controls whether the source is bounded (batch) or continuous (streaming). */
	public static final ConfigOption<Boundedness> SOURCE_BOUNDEDNESS = ConfigOptions
			.key("source.boundedness").enumType(Boundedness.class).defaultValue(Boundedness.BOUNDED);

	@Override
	public String factoryIdentifier() {
		return IDENTIFIER;
	}

	@Override
	public DynamicTableSource createDynamicTableSource(Context context) {
		FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
		helper.validate();
		RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();

		// Parse host/port from grpc URL
		String grpcUrl = helper.getOptions().get(SERVER_GRPC_URL);
		URI uri = URI.create(grpcUrl != null && grpcUrl.contains("://") ? grpcUrl
				: "grpc://" + (grpcUrl != null ? grpcUrl : "localhost:8815"));
		String host = uri.getHost() != null ? uri.getHost() : "localhost";
		int port = uri.getPort() != -1 ? uri.getPort() : 8815;

		// Decode optional TLS material
		String tlsRootCertsB64 = helper.getOptions().get(SERVER_TLS_ROOT_CERTS_B64);
		String certChainB64 = helper.getOptions().get(SERVER_CERT_CHAIN_B64);
		String privateKeyB64 = helper.getOptions().get(SERVER_PRIVATE_KEY_B64);
		String overrideHostname = helper.getOptions().get(SERVER_OVERRIDE_HOSTNAME);
		boolean disableVerification = helper.getOptions().get(SERVER_DISABLE_SERVER_VERIFICATION);
		boolean useTls = isTlsUrl(grpcUrl)
				|| tlsRootCertsB64 != null || certChainB64 != null || privateKeyB64 != null;

		byte[] tlsRootCerts = tlsRootCertsB64 != null ? Base64.getDecoder().decode(tlsRootCertsB64) : null;
		byte[] certChain = certChainB64 != null ? Base64.getDecoder().decode(certChainB64) : null;
		byte[] privateKey = privateKeyB64 != null ? Base64.getDecoder().decode(privateKeyB64) : null;

		// Serializable connection config
		FlightSource.ConnectionConfig connConfig = new FlightSource.ConnectionConfig(
				host, port, useTls, tlsRootCerts, certChain, privateKey,
				overrideHostname, disableVerification);

		// Serializable descriptor config
		boolean isCommand = helper.getOptions().get(DESCRIPTOR_IS_COMMAND);
		List<String> descriptorPath = helper.getOptions().get(DESCRIPTOR_PATH);
		String descriptorCommandB64 = helper.getOptions().get(DESCRIPTOR_COMMAND_B64);

		byte[] descriptorCommand = descriptorCommandB64 != null ? Base64.getDecoder().decode(descriptorCommandB64)
				: null;

		FlightSource.DescriptorConfig descConfig = (isCommand && descriptorCommand != null)
				? new FlightSource.DescriptorConfig(descriptorCommand)
				: new FlightSource.DescriptorConfig(descriptorPath);

		Boundedness boundedness = helper.getOptions().get(SOURCE_BOUNDEDNESS);
		String querySql = helper.getOptions().get(QUERY_SQL);
		String substraitB64 = helper.getOptions().get(QUERY_SUBSTRAIT_B64);
		String substraitJson = helper.getOptions().get(QUERY_SUBSTRAIT_JSON);

		// Enforce mutual exclusion: at most one query mode may be set
		long queryModeCount = (querySql != null ? 1 : 0)
				+ (substraitB64 != null ? 1 : 0)
				+ (substraitJson != null ? 1 : 0);
		if (queryModeCount > 1) {
			throw new ValidationException(
					"flight-source: 'query.sql', 'query.substrait.b64', and 'query.substrait.json' "
					+ "are mutually exclusive — set at most one.");
		}

		// Without a query, a plain-Flight descriptor is required
		if (queryModeCount == 0 && descriptorPath == null && descriptorCommand == null) {
			throw new ValidationException(
					"flight-source: set one of 'query.sql', 'query.substrait.b64', 'query.substrait.json', "
					+ "'flight_descriptor.path' or 'flight_descriptor.command_b64'.");
		}

		// Resolve the Substrait plan bytes (null when not using Substrait)
		byte[] substraitPlanBytes = null;
		if (substraitB64 != null) {
			try {
				substraitPlanBytes = Base64.getDecoder().decode(substraitB64);
			} catch (IllegalArgumentException e) {
				throw new ValidationException(
						"flight-source: 'query.substrait.b64' is not valid Base64: " + e.getMessage(), e);
			}
		} else if (substraitJson != null) {
			try {
				Plan.Builder planBuilder = Plan.newBuilder();
				JsonFormat.parser().ignoringUnknownFields().merge(substraitJson, planBuilder);
				substraitPlanBytes = planBuilder.build().toByteArray();
			} catch (Exception e) {
				throw new ValidationException(
						"flight-source: 'query.substrait.json' could not be parsed as a Substrait Plan: "
						+ e.getMessage(), e);
			}
		}

		// Build the non-serializable Arrow objects for use in the planner
		// (asSummaryString etc.)
		BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
		Location location = connConfig.toLocation();
		FlightClient.Builder clientBuilder = FlightClient.builder(allocator, location);
		// descriptor is only needed for asSummaryString — Substrait mode uses it for display only
		FlightDescriptor descriptor;
		if (querySql != null) {
			descriptor = FlightDescriptor.command(querySql.getBytes(StandardCharsets.UTF_8));
		} else if (substraitPlanBytes != null) {
			descriptor = FlightDescriptor.command(substraitPlanBytes);
		} else {
			descriptor = descConfig.toFlightDescriptor();
		}

		return new FlightSource(rowType, connConfig, descConfig, querySql, substraitPlanBytes,
				boundedness, clientBuilder, descriptor);
	}

	/** True when the URL scheme requests TLS ({@code grpc+tls://} or {@code grpcs://}). */
	static boolean isTlsUrl(String grpcUrl) {
		return grpcUrl != null && (grpcUrl.startsWith("grpc+tls://") || grpcUrl.startsWith("grpcs://"));
	}

	@Override
	public Set<ConfigOption<?>> requiredOptions() {

		Set<ConfigOption<?>> requiredOpts = new HashSet<>();
		requiredOpts.add(SERVER_GRPC_URL);
		return requiredOpts;
	}

	@Override
	public Set<ConfigOption<?>> optionalOptions() {
		Set<ConfigOption<?>> opts = new HashSet<>();
		opts.add(SERVER_TLS_ROOT_CERTS_B64);
		opts.add(SERVER_CERT_CHAIN_B64);
		opts.add(SERVER_PRIVATE_KEY_B64);
		opts.add(SERVER_OVERRIDE_HOSTNAME);
		opts.add(SERVER_DISABLE_SERVER_VERIFICATION);
		opts.add(DESCRIPTOR_PATH);
		opts.add(DESCRIPTOR_COMMAND_B64);
		opts.add(DESCRIPTOR_IS_COMMAND);
		opts.add(QUERY_SQL);
		opts.add(QUERY_SUBSTRAIT_B64);
		opts.add(QUERY_SUBSTRAIT_JSON);
		opts.add(SOURCE_BOUNDEDNESS);
		return opts;
	}
}
