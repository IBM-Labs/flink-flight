//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.fv;

import com.ibm.flexdata.flinkflight.support.FlinkTestBase;
import com.ibm.flexdata.flinkflight.support.InProcessFlightSqlServer;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FV tests for the {@code flight-source} connector against an
 * {@link InProcessFlightSqlServer}, so no external Flight server is needed.
 *
 * <p>Covers:
 * <ul>
 *   <li>Bounded {@code query.sql} read — exact rows and values, and the SQL
 *       string reaches the server unchanged.</li>
 *   <li>Multi-endpoint read — rows from 3 endpoints are collected exactly once
 *       with parallelism 3.</li>
 * </ul>
 */
// A lost split or missing no-more-splits signal hangs the job rather than failing it
@Timeout(value = 2, unit = TimeUnit.MINUTES)
public class InProcessFlightSqlSourceTest extends FlinkTestBase {

    private static final String QUERY = "SELECT id, name FROM t";

    private static String sourceDdl(String grpcUrl) {
        return "CREATE TEMPORARY TABLE t_in ("
                + "  id   INT,"
                + "  name VARCHAR"
                + ") WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + grpcUrl + "',"
                + "  'query.sql'              = '" + QUERY + "',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")";
    }

    private static List<Row> expectedRows() {
        return IntStream.range(0, InProcessFlightSqlServer.ROW_COUNT)
                .mapToObj(id -> Row.of(id, "name-" + id))
                .toList();
    }

    private static List<Row> sortedById(List<Row> rows) {
        return rows.stream()
                .sorted((a, b) -> Integer.compare((Integer) a.getField(0), (Integer) b.getField(0)))
                .toList();
    }

    @Test
    public void testBoundedSelectReturnsExactRows() throws Exception {
        try (InProcessFlightSqlServer server = new InProcessFlightSqlServer(1)) {
            TableEnvironment tEnv = buildBatchEnv();
            tEnv.executeSql(sourceDdl(server.grpcUrl()));

            List<Row> rows = collectAll(tEnv.executeSql("SELECT id, name FROM t_in"));

            assertEquals(expectedRows(), sortedById(rows));
            assertEquals(List.of(QUERY), server.receivedQueries());
        }
    }

    @Test
    public void testMultipleEndpointsReadExactlyOnce() throws Exception {
        try (InProcessFlightSqlServer server = new InProcessFlightSqlServer(3)) {
            TableEnvironment tEnv = buildBatchEnv();
            tEnv.getConfig().set("parallelism.default", "3");
            tEnv.executeSql(sourceDdl(server.grpcUrl()));

            List<Row> rows = collectAll(tEnv.executeSql("SELECT id, name FROM t_in"));

            // Any lost or duplicated split shows up as a missing or repeated row
            assertEquals(expectedRows(), sortedById(rows));
        }
    }
}
