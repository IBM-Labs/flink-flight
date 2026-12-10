//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.unit;

import com.ibm.flexdata.flinkflight.FlightQueryFunction;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for {@link FlightQueryFunction} — no Flight server required.
 *
 * <p>Covers Arrow-to-Flink schema conversion and URL parsing.
 * Integration tests that require a live DuckDB TPC-H server are in
 * {@link com.ibm.flexdata.flinkflight.fv.FlightQueryFunctionIntegrationTest}.
 */
public class FlightQueryFunctionTest {

    @Test
    public void testArrowSchemaToRowType_basicTypes() {
        List<Field> fields = List.of(
                new Field("id",   new FieldType(true, new ArrowType.Int(32, true), null), List.of()),
                new Field("name", new FieldType(true, new ArrowType.Utf8(), null), List.of()),
                new Field("price", new FieldType(true,
                        new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE), null), List.of()),
                new Field("active", new FieldType(false, new ArrowType.Bool(), null), List.of())
        );
        Schema schema = new Schema(fields);

        org.apache.flink.table.types.logical.RowType rowType =
                FlightQueryFunction.arrowSchemaToRowType(schema);

        assertEquals(4, rowType.getFieldCount());
        assertEquals("id",     rowType.getFieldNames().get(0));
        assertEquals("name",   rowType.getFieldNames().get(1));
        assertEquals("price",  rowType.getFieldNames().get(2));
        assertEquals("active", rowType.getFieldNames().get(3));

        assertEquals(org.apache.flink.table.types.logical.LogicalTypeRoot.INTEGER,
                rowType.getTypeAt(0).getTypeRoot());
        assertEquals(org.apache.flink.table.types.logical.LogicalTypeRoot.VARCHAR,
                rowType.getTypeAt(1).getTypeRoot());
        assertEquals(org.apache.flink.table.types.logical.LogicalTypeRoot.DOUBLE,
                rowType.getTypeAt(2).getTypeRoot());
        assertEquals(org.apache.flink.table.types.logical.LogicalTypeRoot.BOOLEAN,
                rowType.getTypeAt(3).getTypeRoot());
    }

    @Test
    public void testConnectionParams_grpcUrl() {
        FlightQueryFunction.ConnectionParams p =
                FlightQueryFunction.ConnectionParams.parse("grpc://myhost:9999");
        assertEquals("myhost", p.host);
        assertEquals(9999, p.port);
        assertFalse(p.useTls);
    }

    @Test
    public void testConnectionParams_grpcTlsUrl() {
        FlightQueryFunction.ConnectionParams p =
                FlightQueryFunction.ConnectionParams.parse("grpc+tls://secure.host:443");
        assertEquals("secure.host", p.host);
        assertEquals(443, p.port);
        assertTrue(p.useTls);
    }

    @Test
    public void testConnectionParams_defaultPort() {
        FlightQueryFunction.ConnectionParams p =
                FlightQueryFunction.ConnectionParams.parse("grpc://localhost");
        assertEquals("localhost", p.host);
        assertEquals(8815, p.port);
    }
}
