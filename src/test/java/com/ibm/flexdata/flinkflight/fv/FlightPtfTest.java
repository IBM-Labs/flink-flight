//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.fv;

import com.ibm.flexdata.flinkflight.FlightQueryFunction;
import com.ibm.flexdata.flinkflight.support.FlightTestConfig;
import com.ibm.flexdata.flinkflight.support.FlinkTestBase;
import com.ibm.flexdata.flinkflight.support.RequiresFlightServer;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FV tests for the {@code flight_query} Polymorphic Table Function (PTF).
 *
 * <p>Exercises {@code TABLE(flight_query(url, sql))} syntax directly — without
 * a connector DDL declaration — against the DuckDB TPC-H Flight SQL server.
 * Covers row streaming, Flink-side aggregation, server-side filtering, and
 * error propagation.
 *
 * <p>All tests are skipped when the server is unreachable.
 * Unit tests (Arrow schema conversion, URL parsing) are in
 * {@link com.ibm.flexdata.flinkflight.unit.FlightQueryFunctionTest}.
 *
 * <h2>PTF usage reference</h2>
 * <pre>{@code
 * tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);
 *
 * SELECT o_orderstatus, COUNT(*) AS cnt
 * FROM TABLE(
 *   flight_query(
 *     'grpc://localhost:4010',
 *     'SELECT o_orderstatus FROM orders'
 *   )
 * )
 * GROUP BY o_orderstatus;
 * }</pre>
 */
@RequiresFlightServer
public class FlightPtfTest extends FlinkTestBase {

    private static final String GRPC_URL = FlightTestConfig.grpcUrl();

    /** Smoke test: PTF streams rows from TPC-H {@code orders}. */
    @Test
    public void testRowCount() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();
        tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);

        List<Row> rows = collectAll(tEnv.executeSql(
                "SELECT COUNT(*) AS cnt FROM TABLE("
                + "  flight_query('" + GRPC_URL + "', 'SELECT o_orderkey FROM orders')"
                + ")"
        ));
        assertFalse(rows.isEmpty());
        long count = ((Number) rows.get(0).getField(0)).longValue();
        System.out.println("PTF orders row count: " + count);
        assertTrue(count > 0, "Expected rows from TPC-H orders via PTF");
    }

    /**
     * PTF + Flink-side GROUP BY over {@code o_orderstatus}.
     * TPC-H defines exactly three statuses (F, O, P).
     */
    @Test
    public void testFlinkSideAggregation() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();
        tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);

        List<Row> rows = collectAll(tEnv.executeSql(
                "SELECT o_orderstatus, COUNT(*) AS cnt"
                + " FROM TABLE("
                + "  flight_query('" + GRPC_URL + "', 'SELECT o_orderstatus FROM orders')"
                + ")"
                + " GROUP BY o_orderstatus ORDER BY o_orderstatus"
        ));
        System.out.println("PTF order status groups: " + rows);
        assertEquals(3, rows.size(), "Expected 3 TPC-H order status groups (F, O, P)");
    }

    /**
     * WHERE clause in the PTF SQL argument is executed server-side: filtered
     * {@code lineitem} row count must be less than the full table count.
     */
    @Test
    public void testServerSideFilter() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();
        tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);

        long mailCount = ptfCount(tEnv, "SELECT l_orderkey FROM lineitem WHERE l_shipmode = ''MAIL''");
        long allCount  = ptfCount(tEnv, "SELECT l_orderkey FROM lineitem");

        System.out.printf("PTF lineitem MAIL: %d  /  all: %d%n", mailCount, allCount);
        assertTrue(mailCount > 0, "Expected MAIL rows via PTF");
        assertTrue(mailCount < allCount, "Filtered count should be less than full count");
    }

    /** Server-rejected SQL must propagate as an exception to the caller. */
    @Test
    public void testInvalidQueryPropagatesError() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();
        tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);

        boolean threw = false;
        try {
            collectAll(tEnv.executeSql(
                    "SELECT COUNT(*) FROM TABLE("
                    + "  flight_query('" + GRPC_URL + "', 'SELECT * FROM nonexistent_xyz_table')"
                    + ")"
            ));
        } catch (Exception e) {
            threw = true;
            System.out.println("Got expected error: " + e.getMessage());
        }
        assertTrue(threw, "Expected exception for invalid query");
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private long ptfCount(TableEnvironment tEnv, String sql) throws Exception {
        List<Row> rows = collectAll(tEnv.executeSql(
                "SELECT COUNT(*) FROM TABLE(flight_query('" + GRPC_URL + "', '" + sql + "'))"
        ));
        return ((Number) rows.get(0).getField(0)).longValue();
    }
}
