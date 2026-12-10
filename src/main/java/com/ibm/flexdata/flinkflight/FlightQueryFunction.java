//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight;

import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.flink.types.Row;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * A Polymorphic Table Function (PTF) that queries a Flight or Flight SQL endpoint
 * and emits its rows into a Flink SQL pipeline — without any intermediate DDL.
 *
 * <h2>Registration</h2>
 * Register once per {@link TableEnvironment}:
 * <pre>{@code
 * tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);
 * }</pre>
 *
 * <h2>Usage — positional arguments</h2>
 * <pre>{@code
 * -- Register once:
 * -- tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);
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
 *
 * <h2>Return type</h2>
 * Emits {@link Row} objects whose field order matches the columns returned by
 * the Flight SQL query.  Each Arrow field type is mapped to the closest Flink
 * {@link LogicalType}.  Downstream SQL operators can reference columns by
 * position ({@code f0}, {@code f1}, …) unless you alias them in the LATERAL
 * TABLE projection.
 *
 * <h2>TLS</h2>
 * Use a {@code grpc+tls://} URL prefix to enable TLS.  The server certificate
 * must be trusted by the default JVM trust-store; mTLS is not supported
 * through this function (use the {@code flight-source} connector for full
 * TLS options).
 */
public class FlightQueryFunction extends TableFunction<Row> {

    /** Lazily resolved row type — populated on first {@link #eval} call. */
    private transient RowType resolvedRowType;

    // -----------------------------------------------------------------------
    // Type inference — called at query-planning time
    // -----------------------------------------------------------------------

    /**
     * Provides Flink's planner with the output row type by connecting to the
     * Flight SQL server and calling {@code getSchema(sql)} (a metadata-only
     * round-trip that returns the schema without fetching any rows).
     *
     * <p>Both arguments must be string literals so the planner can extract
     * them at planning time.  If the server is unreachable or the SQL is
     * invalid, a {@link org.apache.flink.table.api.ValidationException} is
     * thrown — this surfaces as a SQL validation error, matching the behaviour
     * of {@code testPtfInvalidQueryRaisesError}.
     */
    @Override
    public TypeInference getTypeInference(DataTypeFactory typeFactory) {
        return TypeInference.newBuilder()
                .outputTypeStrategy(callContext -> {
                    // Both args must be literals at planning time
                    Optional<String> urlOpt = callContext.getArgumentValue(0, String.class);
                    Optional<String> sqlOpt  = callContext.getArgumentValue(1, String.class);
                    if (urlOpt.isEmpty() || sqlOpt.isEmpty()) {
                        return Optional.empty();
                    }
                    String url = urlOpt.get();
                    String sql = sqlOpt.get();

                    // Fetch schema from server — metadata only, no rows
                    Schema arrowSchema = fetchSchema(url, sql);
                    RowType rowType = arrowSchemaToRowType(arrowSchema);
                    DataType dataType = TypeConversions.fromLogicalToDataType(rowType);
                    return Optional.of(dataType);
                })
                .build();
    }

    /**
     * Connects to the Flight SQL server and retrieves the Arrow schema for
     * the given SQL statement without fetching any row data.
     */
    private static Schema fetchSchema(String url, String sql) {
        ConnectionParams params = ConnectionParams.parse(url);
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
             FlightClient flightClient = buildClient(allocator, params);
             FlightSqlClient sqlClient = new FlightSqlClient(flightClient)) {

            FlightInfo info = sqlClient.execute(sql);
            return info.getSchema();
        } catch (Exception e) {
            throw new org.apache.flink.table.api.ValidationException(
                    "flight_query: could not resolve schema for SQL [" + sql + "]: " + e.getMessage(), e);
        }
    }

    // -----------------------------------------------------------------------
    // eval — called once per output row at runtime
    // -----------------------------------------------------------------------

    /**
     * Entry point called by the Flink runtime.  Connects to the Flight SQL
     * endpoint, executes the query, and collects all rows.
     *
     * <p>Arguments are typed {@link Object} to handle both {@code java.lang.String}
     * (simple SELECT path) and {@code BinaryStringData} (GROUP BY / correlate
     * code-gen path) transparently.
     *
     * @param urlObj gRPC URL of the Flight server, e.g. {@code grpc://host:8815}
     *               or {@code grpc+tls://host:443}.
     * @param sqlObj SQL statement to execute via Flight SQL.
     */
    public void eval(Object urlObj, Object sqlObj) {
        String url = urlObj.toString();
        String sql = sqlObj.toString();
        try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            ConnectionParams params = ConnectionParams.parse(url);
            try (FlightClient flightClient = buildClient(allocator, params);
                 FlightSqlClient sqlClient = new FlightSqlClient(flightClient)) {

                FlightInfo info = sqlClient.execute(sql);
                RowType rowType = ensureRowType(info.getSchema());

                for (FlightEndpoint endpoint : info.getEndpoints()) {
                    Location doGetLocation = endpoint.getLocations().isEmpty()
                            ? params.toLocation()
                            : endpoint.getLocations().get(0);
                    URI locUri = doGetLocation.getUri();
                    String host = (locUri != null && locUri.getHost() != null)
                            ? locUri.getHost() : params.host;
                    int port = (locUri != null && locUri.getPort() != -1)
                            ? locUri.getPort() : params.port;

                    Location readLocation = params.useTls
                            ? Location.forGrpcTls(host, port)
                            : Location.forGrpcInsecure(host, port);

                    try (FlightClient readClient = FlightClient.builder(allocator, readLocation).build();
                         FlightStream stream = readClient.getStream(endpoint.getTicket())) {
                        while (stream.next()) {
                            VectorSchemaRoot root = stream.getRoot();
                            int rowCount = root.getRowCount();
                            for (int r = 0; r < rowCount; r++) {
                                collect(toRow(root, r, rowType));
                            }
                        }
                    }
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("flight_query failed: " + e.getMessage(), e);
        }
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    private RowType ensureRowType(Schema schema) {
        if (resolvedRowType == null) {
            resolvedRowType = arrowSchemaToRowType(schema);
        }
        return resolvedRowType;
    }

    /**
     * Converts an Arrow {@link Schema} to a Flink {@link RowType},
     * mapping each Arrow field type to the closest Flink {@link LogicalType}.
     */
    public static RowType arrowSchemaToRowType(Schema schema) {
        List<Field> fields = schema.getFields();
        List<RowType.RowField> rowFields = new ArrayList<>(fields.size());
        for (Field f : fields) {
            LogicalType lt = arrowTypeToLogical(f.getType(), f.isNullable());
            rowFields.add(new RowType.RowField(f.getName(), lt));
        }
        return RowType.of(
                rowFields.stream().map(RowType.RowField::getType).toArray(LogicalType[]::new),
                rowFields.stream().map(RowType.RowField::getName).toArray(String[]::new));
    }

    private static LogicalType arrowTypeToLogical(ArrowType arrowType, boolean nullable) {
        LogicalType lt;
        if (arrowType instanceof ArrowType.Bool) {
            lt = new org.apache.flink.table.types.logical.BooleanType();
        } else if (arrowType instanceof ArrowType.Int) {
            ArrowType.Int intType = (ArrowType.Int) arrowType;
            int bitWidth = intType.getBitWidth();
            if (bitWidth <= 8) lt = new org.apache.flink.table.types.logical.TinyIntType();
            else if (bitWidth <= 16) lt = new org.apache.flink.table.types.logical.SmallIntType();
            else if (bitWidth <= 32) lt = new org.apache.flink.table.types.logical.IntType();
            else lt = new org.apache.flink.table.types.logical.BigIntType();
        } else if (arrowType instanceof ArrowType.FloatingPoint) {
            ArrowType.FloatingPoint fp = (ArrowType.FloatingPoint) arrowType;
            lt = fp.getPrecision() == org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE
                    ? new org.apache.flink.table.types.logical.FloatType()
                    : new org.apache.flink.table.types.logical.DoubleType();
        } else if (arrowType instanceof ArrowType.Decimal) {
            ArrowType.Decimal dec = (ArrowType.Decimal) arrowType;
            lt = new org.apache.flink.table.types.logical.DecimalType(dec.getPrecision(), dec.getScale());
        } else if (arrowType instanceof ArrowType.Utf8 || arrowType instanceof ArrowType.LargeUtf8) {
            lt = new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE);
        } else if (arrowType instanceof ArrowType.Binary || arrowType instanceof ArrowType.LargeBinary) {
            lt = new org.apache.flink.table.types.logical.VarBinaryType(Integer.MAX_VALUE);
        } else if (arrowType instanceof ArrowType.Date) {
            lt = new org.apache.flink.table.types.logical.DateType();
        } else if (arrowType instanceof ArrowType.Time) {
            lt = new org.apache.flink.table.types.logical.TimeType();
        } else if (arrowType instanceof ArrowType.Timestamp) {
            ArrowType.Timestamp ts = (ArrowType.Timestamp) arrowType;
            lt = ts.getTimezone() != null
                    ? new org.apache.flink.table.types.logical.LocalZonedTimestampType(6)
                    : new org.apache.flink.table.types.logical.TimestampType(6);
        } else {
            // Fallback: represent as STRING
            lt = new org.apache.flink.table.types.logical.VarCharType(Integer.MAX_VALUE);
        }
        return nullable ? lt.copy(true) : lt.copy(false);
    }

    private Row toRow(VectorSchemaRoot root, int rowIdx, RowType rowType) {
        Row row = new Row(rowType.getFieldCount());
        List<FieldVector> vectors = root.getFieldVectors();
        for (int col = 0; col < rowType.getFieldCount(); col++) {
            LogicalType type = rowType.getTypeAt(col);
            FieldVector vector = vectors.get(col);
            row.setField(col, readValue(vector, rowIdx, type));
        }
        return row;
    }

    private Object readValue(FieldVector vector, int rowIdx, LogicalType type) {
        if (vector.isNull(rowIdx)) return null;
        switch (type.getTypeRoot()) {
            case BOOLEAN:
                return ((BitVector) vector).get(rowIdx) != 0;
            case TINYINT:
                return ((TinyIntVector) vector).get(rowIdx);
            case SMALLINT:
                return ((SmallIntVector) vector).get(rowIdx);
            case INTEGER:
                if (vector instanceof DecimalVector)
                    return ((DecimalVector) vector).getObject(rowIdx).intValue();
                if (vector instanceof BigIntVector)
                    return (int) ((BigIntVector) vector).get(rowIdx);
                return ((IntVector) vector).get(rowIdx);
            case BIGINT:
                if (vector instanceof DecimalVector)
                    return ((DecimalVector) vector).getObject(rowIdx).longValue();
                if (vector instanceof BigIntVector)
                    return ((BigIntVector) vector).get(rowIdx);
                return Long.parseLong(vector.getObject(rowIdx).toString());
            case FLOAT:
                return ((Float4Vector) vector).get(rowIdx);
            case DOUBLE:
                if (vector instanceof DecimalVector)
                    return ((DecimalVector) vector).getObject(rowIdx).doubleValue();
                return ((Float8Vector) vector).get(rowIdx);
            case DECIMAL:
                // Row fields use external conversion classes: DECIMAL -> BigDecimal
                return ((DecimalVector) vector).getObject(rowIdx);
            case CHAR:
            case VARCHAR:
                return new String(((VarCharVector) vector).get(rowIdx),
                        java.nio.charset.StandardCharsets.UTF_8);
            case BINARY:
            case VARBINARY:
                return ((VarBinaryVector) vector).get(rowIdx);
            case DATE:
                return java.time.LocalDate.ofEpochDay(((DateDayVector) vector).get(rowIdx));
            case TIME_WITHOUT_TIME_ZONE:
                return java.time.LocalTime.ofNanoOfDay(((TimeMilliVector) vector).get(rowIdx) * 1_000_000L);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return toTimestampData(vector, rowIdx).toLocalDateTime();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return toTimestampData(vector, rowIdx).toInstant();
            default:
                Object obj = vector.getObject(rowIdx);
                return obj == null ? null : obj.toString();
        }
    }

    private static TimestampData toTimestampData(FieldVector vector, int rowIdx) {
        if (vector instanceof TimeStampMicroVector) {
            long micros = ((TimeStampMicroVector) vector).get(rowIdx);
            return TimestampData.fromEpochMillis(
                    Math.floorDiv(micros, 1_000L), (int) Math.floorMod(micros, 1_000L) * 1_000);
        }
        return TimestampData.fromEpochMillis(((TimeStampMilliVector) vector).get(rowIdx));
    }

    private static FlightClient buildClient(BufferAllocator allocator, ConnectionParams p) {
        return FlightClient.builder(allocator, p.toLocation()).build();
    }

    // -----------------------------------------------------------------------
    // Connection parameter parsing
    // -----------------------------------------------------------------------

    public static final class ConnectionParams {
        public final String host;
        public final int port;
        public final boolean useTls;

        public ConnectionParams(String host, int port, boolean useTls) {
            this.host = host;
            this.port = port;
            this.useTls = useTls;
        }

        public static ConnectionParams parse(String url) {
            // Normalise: grpc+tls:// → grpc:// for URI parsing, track TLS flag
            boolean tls = url.startsWith("grpc+tls://") || url.startsWith("grpcs://");
            String normalised = url
                    .replaceFirst("^grpc\\+tls://", "grpc://")
                    .replaceFirst("^grpcs://", "grpc://");
            if (!normalised.contains("://")) {
                normalised = "grpc://" + normalised;
            }
            URI uri = URI.create(normalised);
            String host = uri.getHost() != null ? uri.getHost() : "localhost";
            int port = uri.getPort() != -1 ? uri.getPort() : 8815;
            return new ConnectionParams(host, port, tls);
        }

        Location toLocation() {
            return useTls
                    ? Location.forGrpcTls(host, port)
                    : Location.forGrpcInsecure(host, port);
        }
    }
}
