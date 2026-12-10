//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.fv;

import com.ibm.flexdata.flinkflight.support.FlinkTestBase;
import com.ibm.flexdata.flinkflight.support.InProcessFlightSqlServer;
import org.apache.flink.table.api.TableEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FV tests for the {@code flight-sink} connector against an
 * {@link InProcessFlightSqlServer}, so no external Flight server is needed.
 */
@Timeout(value = 2, unit = TimeUnit.MINUTES)
public class InProcessFlightSinkTest extends FlinkTestBase {

    private static String sinkDdl(String grpcUrl, int batchSize) {
        return "CREATE TEMPORARY TABLE t_out ("
                + "  id   INT,"
                + "  name VARCHAR"
                + ") WITH ("
                + "  'connector'              = 'flight-sink',"
                + "  'flight_server.grpc_url' = '" + grpcUrl + "',"
                + "  'flight_descriptor.path' = 'out',"
                + "  'sink.batch_size'        = '" + batchSize + "'"
                + ")";
    }

    @Test
    public void testSinkDeliversAllRowsAcrossBatches() throws Exception {
        try (InProcessFlightSqlServer server = new InProcessFlightSqlServer(1)) {
            TableEnvironment tEnv = buildBatchEnv();
            tEnv.executeSql(sinkDdl(server.grpcUrl(), 2));

            tEnv.executeSql("INSERT INTO t_out VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')").await();

            List<List<Object>> received = server.receivedPutRows().stream()
                    .sorted(Comparator.comparingInt(r -> (Integer) r.get(0)))
                    .toList();
            assertEquals(5, received.size());
            assertEquals(1, received.get(0).get(0));
            assertEquals("a", received.get(0).get(1).toString());
            assertEquals("e", received.get(4).get(1).toString());
        }
    }

    @Test
    public void testServerErrorFailsJob() throws Exception {
        try (InProcessFlightSqlServer server = new InProcessFlightSqlServer(1)) {
            server.failPuts();
            TableEnvironment tEnv = buildBatchEnv();
            tEnv.executeSql(sinkDdl(server.grpcUrl(), 2));

            assertThrows(Exception.class,
                    () -> tEnv.executeSql("INSERT INTO t_out VALUES (1, 'a'), (2, 'b'), (3, 'c')").await());
        }
    }
}
