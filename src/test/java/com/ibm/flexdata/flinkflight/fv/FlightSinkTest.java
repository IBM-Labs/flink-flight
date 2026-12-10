//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.fv;

import com.ibm.flexdata.flinkflight.FlightSink;
import com.ibm.flexdata.flinkflight.FlightSinkFactory;
import com.ibm.flexdata.flinkflight.FlightSourceFactory;
import com.ibm.flexdata.flinkflight.support.FlightTestConfig;
import com.ibm.flexdata.flinkflight.support.RequiresFlightServer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.SecurityOptions;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Expressions;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.HashMap;

/**
 * Integration tests for {@link FlightSink}.
 *
 * <p>Disabled until a Flight server with {@code do_put} support is available.
 * The DuckDB Flight SQL server does not implement {@code do_put} (write path).
 */
@Disabled("Requires a Flight server with do_put support — DuckDB Flight SQL is read-only")
public class FlightSinkTest {

    private static final String FLIGHT_URL = FlightTestConfig.grpcUrl();
    private static final String DESCRIPTOR_PATH = "home";

    private static TableEnvironment buildTableEnv() {
        Configuration conf = new Configuration();
        conf.set(SecurityOptions.DELEGATION_TOKENS_ENABLED, false);
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inBatchMode()
                .withConfiguration(conf)
                .build();
        return TableEnvironment.create(settings);
    }

    // -------------------------------------------------------------------------
    // Table API test
    // -------------------------------------------------------------------------

    /**
     * Writes five rows of {@code (o_custkey, o_totalprice)} data to the Flight
     * sink using the Table API and {@link TableDescriptor}.
     */
    @Test
    @RequiresFlightServer
    public void testFlightSink() throws Exception {
        TableEnvironment tEnv = buildTableEnv();

        // Source: inline values with the same schema as the Flight source tests
        Table sourceData = tEnv.fromValues(
                DataTypes.ROW(
                        DataTypes.FIELD("o_custkey",    DataTypes.BIGINT()),
                        DataTypes.FIELD("o_totalprice", DataTypes.DECIMAL(15, 2))
                ),
                Expressions.row(1L, new java.math.BigDecimal("100.00")),
                Expressions.row(2L, new java.math.BigDecimal("250.50")),
                Expressions.row(1L, new java.math.BigDecimal("75.25")),
                Expressions.row(3L, new java.math.BigDecimal("999.99")),
                Expressions.row(2L, new java.math.BigDecimal("10.01"))
        );

        // Sink: Flight endpoint using the same descriptor path as the source test
        tEnv.createTemporaryTable("flight_out",
                TableDescriptor.forConnector(FlightSinkFactory.IDENTIFIER)
                        .schema(Schema.newBuilder()
                                .column("o_custkey",    DataTypes.BIGINT())
                                .column("o_totalprice", DataTypes.DECIMAL(15, 2))
                                .build())
                        .option(FlightSourceFactory.SERVER_GRPC_URL.key(), FLIGHT_URL)
                        .option(FlightSourceFactory.DESCRIPTOR_PATH.key(), DESCRIPTOR_PATH)
                        .option(FlightSinkFactory.SINK_BATCH_SIZE.key(), "10")
                        .build());

        System.out.println("Inserting rows into Flight sink via Table API");
        sourceData.executeInsert("flight_out").await();
        System.out.println("Flight sink Table API insert complete");
    }

    // -------------------------------------------------------------------------
    // SQL test
    // -------------------------------------------------------------------------

    /**
     * Same data, same sink — driven entirely through SQL DDL and DML.
     */
    @Test
    @RequiresFlightServer
    public void testFlightSinkSql() throws Exception {
        TableEnvironment tEnv = buildTableEnv();

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE flight_out (" +
                "  o_custkey    BIGINT," +
                "  o_totalprice DECIMAL(15, 2)" +
                ") WITH (" +
                "  'connector'                 = 'flight-sink'," +
                "  'flight_server.grpc_url'    = '" + FLIGHT_URL + "'," +
                "  'flight_descriptor.path'    = '" + DESCRIPTOR_PATH + "'," +
                "  'sink.batch_size'           = '10'" +
                ")"
        );

        System.out.println("Inserting rows into Flight sink via SQL");
        tEnv.executeSql(
                "INSERT INTO flight_out VALUES " +
                "  (1, 100.00)," +
                "  (2, 250.50)," +
                "  (1,  75.25)," +
                "  (3, 999.99)," +
                "  (2,  10.01)"
        ).await();
        System.out.println("Flight sink SQL insert complete");
    }
}
