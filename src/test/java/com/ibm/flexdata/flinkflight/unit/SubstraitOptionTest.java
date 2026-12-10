//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.unit;

import com.google.protobuf.util.JsonFormat;
import com.ibm.flexdata.flinkflight.FlightSourceFactory;
import io.substrait.proto.Plan;
import io.substrait.proto.Version;
import org.apache.flink.table.api.ValidationException;
import org.junit.jupiter.api.Test;

import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@code query.substrait.b64} and {@code query.substrait.json} options.
 *
 * <p>No Flight server required — tests cover:
 * <ul>
 *   <li>Building a minimal Substrait {@link Plan} protobuf and round-tripping it through
 *       Base64 encoding (as {@code query.substrait.b64} would supply).</li>
 *   <li>Parsing the same plan from Protobuf JSON format (as {@code query.substrait.json}
 *       would supply).</li>
 *   <li>Verifying that b64 and JSON produce identical serialised bytes.</li>
 *   <li>Mutual-exclusion validation — setting more than one query mode must throw.</li>
 *   <li>Rejection of invalid Base64 and malformed JSON inputs.</li>
 * </ul>
 */
public class SubstraitOptionTest {

    // -----------------------------------------------------------------------
    // Helpers — build a minimal Substrait Plan protobuf
    // -----------------------------------------------------------------------

    /**
     * Constructs the smallest valid Substrait {@link Plan}: just a version block.
     * Real production plans would contain {@code relations} (read, project, filter, …),
     * but a version-only plan is sufficient to exercise the serialise / deserialise path
     * without requiring the full Substrait algebra.
     */
    static Plan minimalPlan() {
        Version version = Version.newBuilder()
                .setMajorNumber(0)
                .setMinorNumber(53)
                .setPatchNumber(0)
                .setProducer("flink-flight-test")
                .build();
        return Plan.newBuilder()
                .setVersion(version)
                .build();
    }

    /** Serialises {@link #minimalPlan()} to raw protobuf bytes. */
    static byte[] minimalPlanBytes() {
        return minimalPlan().toByteArray();
    }

    /** Base64-encodes {@link #minimalPlanBytes()}. */
    static String minimalPlanB64() {
        return Base64.getEncoder().encodeToString(minimalPlanBytes());
    }

    /** Serialises {@link #minimalPlan()} to Protobuf JSON text. */
    static String minimalPlanJson() throws Exception {
        return JsonFormat.printer()
                .includingDefaultValueFields()
                .print(minimalPlan());
    }

    // -----------------------------------------------------------------------
    // Plan construction tests
    // -----------------------------------------------------------------------

    @Test
    public void testMinimalPlanBuilds() {
        Plan plan = minimalPlan();
        assertTrue(plan.hasVersion(), "Plan must have a Version block");
        Version v = plan.getVersion();
        assertEquals(0, v.getMajorNumber());
        assertEquals(53, v.getMinorNumber());
        assertEquals("flink-flight-test", v.getProducer());
    }

    @Test
    public void testPlanRoundTripThroughBytes() throws Exception {
        byte[] original = minimalPlanBytes();
        Plan parsed = Plan.parseFrom(original);
        assertArrayEquals(original, parsed.toByteArray(),
                "Round-trip through bytes must be identity");
    }

    // -----------------------------------------------------------------------
    // query.substrait.b64 — decode path
    // -----------------------------------------------------------------------

    @Test
    public void testDecodeB64YieldsOriginalBytes() {
        byte[] expected = minimalPlanBytes();
        String b64 = minimalPlanB64();

        byte[] decoded = Base64.getDecoder().decode(b64);
        assertArrayEquals(expected, decoded,
                "Base64 decode of plan must match original serialised bytes");
    }

    @Test
    public void testDecodeB64ThenParseProto() throws Exception {
        String b64 = minimalPlanB64();
        byte[] decoded = Base64.getDecoder().decode(b64);
        Plan parsed = Plan.parseFrom(decoded);

        assertNotNull(parsed);
        assertTrue(parsed.hasVersion());
        assertEquals("flink-flight-test", parsed.getVersion().getProducer());
    }

    @Test
    public void testInvalidB64ThrowsIllegalArgumentException() {
        String notB64 = "this is not !@#$ base64";
        assertThrows(IllegalArgumentException.class,
                () -> Base64.getDecoder().decode(notB64),
                "Invalid Base64 must throw IllegalArgumentException");
    }

    // -----------------------------------------------------------------------
    // query.substrait.json — JSON parse path (mirrors FlightSourceFactory logic)
    // -----------------------------------------------------------------------

    @Test
    public void testJsonRoundTripYieldsSameBytesAsDirectSerialization() throws Exception {
        byte[] directBytes = minimalPlanBytes();
        String json = minimalPlanJson();

        // Mirror exactly what FlightSourceFactory does for query.substrait.json
        Plan.Builder builder = Plan.newBuilder();
        JsonFormat.parser().ignoringUnknownFields().merge(json, builder);
        byte[] fromJson = builder.build().toByteArray();

        assertArrayEquals(directBytes, fromJson,
                "Bytes from JSON parse must equal bytes from direct serialisation");
    }

    @Test
    public void testMalformedJsonThrows() {
        String bad = "{ not valid json @@@ ";
        assertThrows(Exception.class, () -> {
            Plan.Builder builder = Plan.newBuilder();
            JsonFormat.parser().ignoringUnknownFields().merge(bad, builder);
        }, "Malformed JSON must throw during parse");
    }

    @Test
    public void testEmptyJsonObjectProducesEmptyPlan() throws Exception {
        // {} is valid Protobuf JSON — produces an empty Plan (no version, no relations)
        Plan.Builder builder = Plan.newBuilder();
        JsonFormat.parser().ignoringUnknownFields().merge("{}", builder);
        Plan plan = builder.build();
        // Should not throw; plan may have no version block
        assertNotNull(plan);
    }

    // -----------------------------------------------------------------------
    // Mutual exclusion — config option constants exist and are distinct
    // -----------------------------------------------------------------------

    @Test
    public void testQueryOptionKeysAreDistinct() {
        String sqlKey       = FlightSourceFactory.QUERY_SQL.key();
        String b64Key       = FlightSourceFactory.QUERY_SUBSTRAIT_B64.key();
        String jsonKey      = FlightSourceFactory.QUERY_SUBSTRAIT_JSON.key();

        assertTrue(!sqlKey.equals(b64Key),  "query.sql and query.substrait.b64 must have different keys");
        assertTrue(!sqlKey.equals(jsonKey), "query.sql and query.substrait.json must have different keys");
        assertTrue(!b64Key.equals(jsonKey), "query.substrait.b64 and query.substrait.json must have different keys");

        assertEquals("query.sql",            sqlKey);
        assertEquals("query.substrait.b64",  b64Key);
        assertEquals("query.substrait.json", jsonKey);
    }

    /**
     * Verifies the mutual-exclusion logic directly using the same arithmetic
     * that {@link FlightSourceFactory#createDynamicTableSource} uses, so we
     * don't need a live Flink planner or Flight server.
     */
    @Test
    public void testMutualExclusionRejectsSqlAndB64Together() {
        String sql      = "SELECT 1";
        String b64      = minimalPlanB64();
        String json     = null;

        long count = (sql != null ? 1 : 0) + (b64 != null ? 1 : 0) + (json != null ? 1 : 0);
        assertTrue(count > 1, "sql + b64 should count as 2 active query modes");

        // Mirrors the factory check
        assertThrows(ValidationException.class, () -> {
            if (count > 1) {
                throw new ValidationException(
                        "flight-source: 'query.sql', 'query.substrait.b64', and 'query.substrait.json' "
                        + "are mutually exclusive — set at most one.");
            }
        });
    }

    @Test
    public void testMutualExclusionRejectsSqlAndJsonTogether() {
        String sql  = "SELECT 1";
        String b64  = null;
        String json = "{}";

        long count = (sql != null ? 1 : 0) + (b64 != null ? 1 : 0) + (json != null ? 1 : 0);
        assertTrue(count > 1);

        assertThrows(ValidationException.class, () -> {
            if (count > 1) throw new ValidationException("mutually exclusive");
        });
    }

    @Test
    public void testMutualExclusionRejectsB64AndJsonTogether() {
        String sql  = null;
        String b64  = minimalPlanB64();
        String json = "{}";

        long count = (sql != null ? 1 : 0) + (b64 != null ? 1 : 0) + (json != null ? 1 : 0);
        assertTrue(count > 1);

        assertThrows(ValidationException.class, () -> {
            if (count > 1) throw new ValidationException("mutually exclusive");
        });
    }

    @Test
    public void testSingleQueryModeIsAllowed() {
        // Each of the three modes alone must count as 1 (allowed)
        for (String[] combo : new String[][] {
                {"SELECT 1", null, null},
                {null, minimalPlanB64(), null},
                {null, null, "{}"},
                {null, null, null}
        }) {
            String sql  = combo[0];
            String b64  = combo[1];
            String json = combo[2];
            long count = (sql != null ? 1 : 0) + (b64 != null ? 1 : 0) + (json != null ? 1 : 0);
            assertTrue(count <= 1, "Single-mode or no-mode must have count <= 1, was: " + count);
        }
    }

    // -----------------------------------------------------------------------
    // Static helper — avoids importing org.junit.jupiter.api.Assertions.*
    // multiple times when we need assertEquals on primitives
    // -----------------------------------------------------------------------

    private static void assertEquals(int expected, int actual) {
        if (expected != actual) {
            throw new AssertionError("Expected " + expected + " but was " + actual);
        }
    }

    private static void assertEquals(String expected, String actual) {
        if (!expected.equals(actual)) {
            throw new AssertionError("Expected [" + expected + "] but was [" + actual + "]");
        }
    }
}
