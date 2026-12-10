//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight;

import java.net.URI;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

/**
 * Factory that creates a {@link FlightSink} from a
 * {@link org.apache.flink.table.api.TableDescriptor}.
 *
 * <p>
 * Registered under the connector identifier {@value #IDENTIFIER} via Java SPI
 * ({@code META-INF/services/org.apache.flink.table.factories.Factory}).
 *
 * <p>Connection and descriptor options are shared with {@link FlightSourceFactory}.
 * The additional {@value #SINK_BATCH_SIZE_KEY} option controls how many rows are
 * buffered before a single {@code putNext()} call is issued to the Flight server.
 */
public class FlightSinkFactory implements DynamicTableSinkFactory {

    public static final String IDENTIFIER = "flight-sink";

    /** Number of rows to buffer before flushing a batch via {@code putNext()}. */
    public static final String SINK_BATCH_SIZE_KEY = "sink.batch_size";
    public static final ConfigOption<Integer> SINK_BATCH_SIZE = ConfigOptions
            .key(SINK_BATCH_SIZE_KEY).intType().defaultValue(1000);

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();
        RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();

        // Parse host/port from grpc URL (same logic as FlightSourceFactory)
        String grpcUrl = helper.getOptions().get(FlightSourceFactory.SERVER_GRPC_URL);
        URI uri = URI.create(grpcUrl != null && grpcUrl.contains("://") ? grpcUrl
                : "grpc://" + (grpcUrl != null ? grpcUrl : "localhost:8815"));
        String host = uri.getHost() != null ? uri.getHost() : "localhost";
        int port = uri.getPort() != -1 ? uri.getPort() : 8815;

        // Decode optional TLS material
        String tlsRootCertsB64 = helper.getOptions().get(FlightSourceFactory.SERVER_TLS_ROOT_CERTS_B64);
        String certChainB64 = helper.getOptions().get(FlightSourceFactory.SERVER_CERT_CHAIN_B64);
        String privateKeyB64 = helper.getOptions().get(FlightSourceFactory.SERVER_PRIVATE_KEY_B64);
        String overrideHostname = helper.getOptions().get(FlightSourceFactory.SERVER_OVERRIDE_HOSTNAME);
        boolean disableVerification = helper.getOptions().get(FlightSourceFactory.SERVER_DISABLE_SERVER_VERIFICATION);
        boolean useTls = FlightSourceFactory.isTlsUrl(grpcUrl)
                || tlsRootCertsB64 != null || certChainB64 != null || privateKeyB64 != null;

        byte[] tlsRootCerts = tlsRootCertsB64 != null ? Base64.getDecoder().decode(tlsRootCertsB64) : null;
        byte[] certChain = certChainB64 != null ? Base64.getDecoder().decode(certChainB64) : null;
        byte[] privateKey = privateKeyB64 != null ? Base64.getDecoder().decode(privateKeyB64) : null;

        FlightSource.ConnectionConfig connConfig = new FlightSource.ConnectionConfig(
                host, port, useTls, tlsRootCerts, certChain, privateKey,
                overrideHostname, disableVerification);

        // Descriptor config
        boolean isCommand = helper.getOptions().get(FlightSourceFactory.DESCRIPTOR_IS_COMMAND);
        List<String> descriptorPath = helper.getOptions().get(FlightSourceFactory.DESCRIPTOR_PATH);
        String descriptorCommandB64 = helper.getOptions().get(FlightSourceFactory.DESCRIPTOR_COMMAND_B64);
        byte[] descriptorCommand = descriptorCommandB64 != null
                ? Base64.getDecoder().decode(descriptorCommandB64)
                : null;

        if (descriptorPath == null && descriptorCommand == null) {
            throw new ValidationException(
                    "flight-sink: set 'flight_descriptor.path' or 'flight_descriptor.command_b64'.");
        }

        FlightSource.DescriptorConfig descConfig = (isCommand && descriptorCommand != null)
                ? new FlightSource.DescriptorConfig(descriptorCommand)
                : new FlightSource.DescriptorConfig(descriptorPath);

        int batchSize = helper.getOptions().get(SINK_BATCH_SIZE);

        return new FlightSink(rowType, connConfig, descConfig, batchSize);
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> opts = new HashSet<>();
        opts.add(FlightSourceFactory.SERVER_GRPC_URL);
        return opts;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> opts = new HashSet<>();
        opts.add(FlightSourceFactory.SERVER_TLS_ROOT_CERTS_B64);
        opts.add(FlightSourceFactory.SERVER_CERT_CHAIN_B64);
        opts.add(FlightSourceFactory.SERVER_PRIVATE_KEY_B64);
        opts.add(FlightSourceFactory.SERVER_OVERRIDE_HOSTNAME);
        opts.add(FlightSourceFactory.SERVER_DISABLE_SERVER_VERIFICATION);
        opts.add(FlightSourceFactory.DESCRIPTOR_PATH);
        opts.add(FlightSourceFactory.DESCRIPTOR_COMMAND_B64);
        opts.add(FlightSourceFactory.DESCRIPTOR_IS_COMMAND);
        opts.add(SINK_BATCH_SIZE);
        return opts;
    }
}
