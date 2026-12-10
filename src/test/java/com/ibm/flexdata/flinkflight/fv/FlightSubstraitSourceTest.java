//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.fv;

import com.google.protobuf.util.JsonFormat;
import com.ibm.flexdata.flinkflight.support.FlightTestConfig;
import com.ibm.flexdata.flinkflight.support.FlinkTestBase;
import com.ibm.flexdata.flinkflight.support.RequiresFlightServer;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import io.substrait.proto.Version;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;

import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FV tests for the {@code flight-source} connector using Substrait plans.
 *
 * <p>Both {@code query.substrait.b64} (Base64-encoded protobuf bytes) and
 * {@code query.substrait.json} (Protobuf JSON text) are exercised against the
 * DuckDB TPC-H Flight SQL server using the {@code nation} table — the smallest
 * TPC-H table (25 rows), keeping the tests fast.
 *
 * <p>All tests are skipped when the server is unreachable.
 *
 * <h2>Plan format confirmed against DuckDB</h2>
 * The server requires a {@link ReadRel} with a {@code base_schema} that names
 * every output column, plus matching output names on the {@link RelRoot}.
 * Column types use {@link Type.String} (Substrait unbounded string) for VARCHAR
 * and {@link Type.I32} for INT — DuckDB maps both to its own widened types at
 * execution time.
 */
@RequiresFlightServer
public class FlightSubstraitSourceTest extends FlinkTestBase {

    private static final String GRPC_URL = FlightTestConfig.grpcUrl();

    // -------------------------------------------------------------------------
    // Substrait plan builders
    // -------------------------------------------------------------------------

    /**
     * Builds a {@code SELECT * FROM nation} Substrait plan equivalent to:
     * <pre>{@code SELECT n_nationkey, n_name, n_regionkey, n_comment FROM nation}</pre>
     *
     * <p>nation schema: n_nationkey INT, n_name VARCHAR, n_regionkey INT, n_comment VARCHAR
     */
    static Plan nationReadPlan() {
        Type i32 = Type.newBuilder().setI32(
                Type.I32.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE)
                        .build()).build();
        Type str = Type.newBuilder().setString(
                Type.String.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE)
                        .build()).build();

        NamedStruct schema = NamedStruct.newBuilder()
                .addNames("n_nationkey").addNames("n_name")
                .addNames("n_regionkey").addNames("n_comment")
                .setStruct(Type.Struct.newBuilder()
                        .addTypes(i32).addTypes(str)
                        .addTypes(i32).addTypes(str)
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .build())
                .build();

        ReadRel read = ReadRel.newBuilder()
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("nation").build())
                .setBaseSchema(schema)
                .build();

        RelRoot root = RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setRead(read).build())
                .addNames("n_nationkey").addNames("n_name")
                .addNames("n_regionkey").addNames("n_comment")
                .build();

        return Plan.newBuilder()
                .setVersion(Version.newBuilder()
                        .setMajorNumber(0).setMinorNumber(53).setPatchNumber(0)
                        .setProducer("flink-flight").build())
                .addRelations(PlanRel.newBuilder().setRoot(root).build())
                .build();
    }

    /** Returns the nation plan serialised to raw protobuf bytes. */
    static byte[] nationPlanBytes() {
        return nationReadPlan().toByteArray();
    }

    /** Returns the nation plan as Base64 (for {@code query.substrait.b64}). */
    static String nationPlanB64() {
        return Base64.getEncoder().encodeToString(nationPlanBytes());
    }

    /** Returns the nation plan as Protobuf JSON text (for {@code query.substrait.json}). */
    static String nationPlanJson() throws Exception {
        return JsonFormat.printer().print(nationReadPlan());
    }

    // -------------------------------------------------------------------------
    // query.substrait.b64 tests
    // -------------------------------------------------------------------------

    /**
     * Smoke test: {@code query.substrait.b64} with the nation READ plan returns rows.
     * TPC-H nation has exactly 25 rows.
     */
    @Test
    public void testSubstraitB64ReturnsRows() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE nation_substrait_b64 ("
                + "  n_nationkey BIGINT, n_name VARCHAR, n_regionkey BIGINT, n_comment VARCHAR"
                + ") WITH ("
                + "  'connector'                = 'flight-source',"
                + "  'flight_server.grpc_url'   = '" + GRPC_URL + "',"
                + "  'query.substrait.b64'      = '" + nationPlanB64() + "',"
                + "  'source.boundedness'       = 'BOUNDED'"
                + ")"
        );

        List<Row> rows = collectAll(tEnv.executeSql("SELECT * FROM nation_substrait_b64"));
        System.out.println("substrait.b64 nation rows: " + rows.size());
        assertFalse(rows.isEmpty(), "query.substrait.b64: nation returned no rows");
        assertTrue(rows.size() == 25, "TPC-H nation has exactly 25 rows, got: " + rows.size());
    }

    /**
     * Aggregation over the Substrait-backed table.
     * TPC-H nation maps to 5 regions (AFRICA, AMERICA, ASIA, EUROPE, MIDDLE EAST) — so
     * COUNT(*) GROUP BY n_regionkey must produce exactly 5 groups.
     */
    @Test
    public void testSubstraitB64AggregationByRegion() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE nation_b64_agg ("
                + "  n_nationkey BIGINT, n_name VARCHAR, n_regionkey BIGINT, n_comment VARCHAR"
                + ") WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                + "  'query.substrait.b64'    = '" + nationPlanB64() + "',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")"
        );

        List<Row> rows = collectAll(tEnv.executeSql(
                "SELECT n_regionkey, COUNT(*) AS nation_count"
                + " FROM nation_b64_agg GROUP BY n_regionkey ORDER BY n_regionkey"
        ));
        System.out.println("substrait.b64 region groups: " + rows);
        assertFalse(rows.isEmpty(), "query.substrait.b64 aggregation returned no rows");
        assertTrue(rows.size() == 5, "Expected 5 TPC-H regions, got: " + rows.size());
    }

    // -------------------------------------------------------------------------
    // query.substrait.json tests
    // -------------------------------------------------------------------------

    /**
     * Smoke test: {@code query.substrait.json} with the same nation plan returns rows.
     * The factory parses the JSON back to protobuf bytes — the plan seen by the server
     * must be identical to the b64 variant.
     */
    @Test
    public void testSubstraitJsonReturnsRows() throws Exception {
        String json = nationPlanJson();
        TableEnvironment tEnv = buildBatchEnv();

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE nation_substrait_json ("
                + "  n_nationkey BIGINT, n_name VARCHAR, n_regionkey BIGINT, n_comment VARCHAR"
                + ") WITH ("
                + "  'connector'                = 'flight-source',"
                + "  'flight_server.grpc_url'   = '" + GRPC_URL + "',"
                + "  'query.substrait.json'     = '" + json.replace("'", "''").replace("\n", " ") + "',"
                + "  'source.boundedness'       = 'BOUNDED'"
                + ")"
        );

        List<Row> rows = collectAll(tEnv.executeSql("SELECT * FROM nation_substrait_json"));
        System.out.println("substrait.json nation rows: " + rows.size());
        assertFalse(rows.isEmpty(), "query.substrait.json: nation returned no rows");
        assertTrue(rows.size() == 25, "TPC-H nation has exactly 25 rows, got: " + rows.size());
    }

    /**
     * Flink-side join: nation (Substrait) × region (SQL) to verify the Substrait
     * source participates correctly in Flink plan composition.
     * The join must produce exactly 25 rows (one region name per nation).
     */
    @Test
    public void testSubstraitB64JoinWithSqlSource() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();

        // Nation via Substrait b64
        tEnv.executeSql(
                "CREATE TEMPORARY TABLE nation_join ("
                + "  n_nationkey BIGINT, n_name VARCHAR, n_regionkey BIGINT, n_comment VARCHAR"
                + ") WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                + "  'query.substrait.b64'    = '" + nationPlanB64() + "',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")"
        );

        // Region via SQL
        tEnv.executeSql(
                "CREATE TEMPORARY TABLE region_sql ("
                + "  r_regionkey BIGINT, r_name VARCHAR, r_comment VARCHAR"
                + ") WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                + "  'query.sql'              = 'SELECT r_regionkey, r_name, r_comment FROM region',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")"
        );

        List<Row> rows = collectAll(tEnv.executeSql(
                "SELECT n.n_name, r.r_name"
                + " FROM nation_join n JOIN region_sql r ON n.n_regionkey = r.r_regionkey"
                + " ORDER BY n.n_name"
        ));
        System.out.println("substrait JOIN sql rows: " + rows.size());
        assertFalse(rows.isEmpty(), "Substrait×SQL join returned no rows");
        assertTrue(rows.size() == 25, "Expected 25 nation-region join rows, got: " + rows.size());
    }
}
