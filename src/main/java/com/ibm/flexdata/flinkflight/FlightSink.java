//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight;

import org.apache.arrow.flight.AsyncPutListener;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.IOException;
import java.util.List;

/**
 * A custom Flink {@link DynamicTableSink} that writes rows to an Apache Arrow Flight server
 * using {@link FlightClient#startPut}.
 *
 * <p>Rows are buffered into Arrow {@link VectorSchemaRoot} batches and flushed via
 * {@code putNext()} when the batch reaches {@code batchSize} rows, or at end-of-input.
 *
 * <p>Delivery is best-effort at-least-once: buffered rows are sent to the server on every
 * Flink flush (including checkpoints), but the server's acknowledgement is only awaited at
 * end-of-input, because the Flight {@code DoPut} stream reports its result when it is
 * completed. Server errors are surfaced on the next write or flush, and when the stream is
 * completed. Exactly-once requires server-side transaction support and is not provided in
 * this version. Each parallel writer opens its own {@code DoPut} stream to the same descriptor.
 */
public class FlightSink implements DynamicTableSink {

    private final RowType rowType;
    private final FlightSource.ConnectionConfig connConfig;
    private final FlightSource.DescriptorConfig descConfig;
    private final int batchSize;

    public FlightSink(RowType rowType,
            FlightSource.ConnectionConfig connConfig,
            FlightSource.DescriptorConfig descConfig,
            int batchSize) {
        this.rowType = rowType;
        this.connConfig = connConfig;
        this.descConfig = descConfig;
        this.batchSize = batchSize;
    }

    // -------------------------------------------------------------------------
    // DynamicTableSink interface
    // -------------------------------------------------------------------------

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        return ChangelogMode.insertOnly();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        return SinkV2Provider.of(new FlightSinkConnector(rowType, connConfig, descConfig, batchSize));
    }

    @Override
    public DynamicTableSink copy() {
        return new FlightSink(rowType, connConfig, descConfig, batchSize);
    }

    @Override
    public String asSummaryString() {
        return String.format("FlightSink{host=%s, port=%d}", connConfig.host, connConfig.port);
    }

    // -------------------------------------------------------------------------
    // SinkV2 Connector
    // -------------------------------------------------------------------------

    public static class FlightSinkConnector implements Sink<RowData> {

        private static final long serialVersionUID = 1L;

        private final RowType rowType;
        private final FlightSource.ConnectionConfig connConfig;
        private final FlightSource.DescriptorConfig descConfig;
        private final int batchSize;

        public FlightSinkConnector(RowType rowType,
                FlightSource.ConnectionConfig connConfig,
                FlightSource.DescriptorConfig descConfig,
                int batchSize) {
            this.rowType = rowType;
            this.connConfig = connConfig;
            this.descConfig = descConfig;
            this.batchSize = batchSize;
        }

        @Override
        public SinkWriter<RowData> createWriter(WriterInitContext initContext) {
            return new FlightSinkWriter(rowType, connConfig, descConfig, batchSize);
        }
    }

    // -------------------------------------------------------------------------
    // Sink Writer
    // -------------------------------------------------------------------------

    public static class FlightSinkWriter implements SinkWriter<RowData> {

        private final RowType rowType;
        private final int batchSize;

        private BufferAllocator allocator;
        private FlightClient client;
        private VectorSchemaRoot root;
        private FlightClient.ClientStreamListener streamListener;
        private final AsyncPutListener putListener = new AsyncPutListener();
        private boolean streamCompleted = false;
        private int pendingRows = 0;

        public FlightSinkWriter(RowType rowType,
                FlightSource.ConnectionConfig connConfig,
                FlightSource.DescriptorConfig descConfig,
                int batchSize) {
            this.rowType = rowType;
            this.batchSize = batchSize;

            // Open connection and start the put stream immediately so the writer
            // is ready to accept rows without lazy-init synchronisation.
            this.allocator = new RootAllocator(Long.MAX_VALUE);
            this.client = connConfig.buildClient(allocator);
            Schema schema = FlinkArrowSchemaConverter.toArrowSchema(rowType);
            this.root = VectorSchemaRoot.create(schema, allocator);
            FlightDescriptor descriptor = descConfig.toFlightDescriptor();
            this.streamListener = client.startPut(descriptor, root, putListener);
        }

        /**
         * Fails fast if the server has already ended the stream. {@code AsyncPutListener}
         * reports done as soon as the call terminates; {@code getResult()} then throws if
         * that was an error.
         */
        private void checkStreamHealthy() {
            if (!streamCompleted && putListener.isCancelled()) {
                try {
                    putListener.getResult();
                } catch (RuntimeException e) {
                    throw new IllegalStateException("Flight server returned an error during put", e);
                }
                throw new IllegalStateException("Flight server ended the put stream unexpectedly");
            }
        }

        @Override
        public void write(RowData element, Context context) throws IOException {
            checkStreamHealthy();
            writeRow(element, pendingRows);
            pendingRows++;
            if (pendingRows >= batchSize) {
                flushBatch();
            }
        }

        @Override
        public void flush(boolean endOfInput) throws IOException {
            checkStreamHealthy();
            if (pendingRows > 0) {
                flushBatch();
            }
            if (endOfInput && !streamCompleted) {
                streamListener.completed();
                streamCompleted = true;
                streamListener.getResult(); // blocks until server acknowledges; throws on server error
            }
        }

        @Override
        public void close() throws Exception {
            // A stream that was not completed by flush(true) means the job failed or was
            // cancelled; abort it so the server does not treat a partial put as complete.
            // Resource-release errors are suppressed so they cannot mask the original failure.
            if (!streamCompleted && streamListener != null) {
                try {
                    streamListener.error(new java.util.concurrent.CancellationException("Flight sink closed before end of input"));
                } catch (Exception ignored) {
                }
                streamCompleted = true;
            }
            try {
                if (root != null) {
                    root.close();
                    root = null;
                }
            } catch (Exception ignored) {
            }
            try {
                if (client != null) {
                    client.close();
                    client = null;
                }
            } catch (Exception ignored) {
            }
            try {
                if (allocator != null) {
                    allocator.close();
                    allocator = null;
                }
            } catch (Exception ignored) {
            }
        }

        // -------------------------------------------------------------------------
        // Batch helpers
        // -------------------------------------------------------------------------

        private void flushBatch() {
            root.setRowCount(pendingRows);
            streamListener.putNext();
            root.clear();
            pendingRows = 0;
        }

        /**
         * Writes a single {@link RowData} row into the Arrow vectors at the given index.
         */
        private void writeRow(RowData row, int rowIdx) {
            List<FieldVector> vectors = root.getFieldVectors();
            for (int col = 0; col < rowType.getFieldCount(); col++) {
                LogicalType type = rowType.getTypeAt(col);
                FieldVector vector = vectors.get(col);
                if (row.isNullAt(col)) {
                    vector.setNull(rowIdx);
                } else {
                    writeValue(vector, rowIdx, row, col, type);
                }
            }
        }

        private void writeValue(FieldVector vector, int rowIdx, RowData row, int col, LogicalType type) {
            switch (type.getTypeRoot()) {
                case BOOLEAN:
                    ((BitVector) vector).setSafe(rowIdx, row.getBoolean(col) ? 1 : 0);
                    break;
                case TINYINT:
                    ((TinyIntVector) vector).setSafe(rowIdx, row.getByte(col));
                    break;
                case SMALLINT:
                    ((SmallIntVector) vector).setSafe(rowIdx, row.getShort(col));
                    break;
                case INTEGER:
                    ((IntVector) vector).setSafe(rowIdx, row.getInt(col));
                    break;
                case BIGINT:
                    ((BigIntVector) vector).setSafe(rowIdx, row.getLong(col));
                    break;
                case FLOAT:
                    ((Float4Vector) vector).setSafe(rowIdx, row.getFloat(col));
                    break;
                case DOUBLE:
                    ((Float8Vector) vector).setSafe(rowIdx, row.getDouble(col));
                    break;
                case DECIMAL: {
                    DecimalType dt = (DecimalType) type;
                    DecimalData dd = row.getDecimal(col, dt.getPrecision(), dt.getScale());
                    ((DecimalVector) vector).setSafe(rowIdx, dd.toBigDecimal());
                    break;
                }
                case CHAR:
                case VARCHAR: {
                    StringData sd = row.getString(col);
                    byte[] bytes = sd.toBytes();
                    ((VarCharVector) vector).setSafe(rowIdx, bytes, 0, bytes.length);
                    break;
                }
                case BINARY:
                case VARBINARY: {
                    byte[] bytes = row.getBinary(col);
                    ((VarBinaryVector) vector).setSafe(rowIdx, bytes, 0, bytes.length);
                    break;
                }
                case DATE:
                    ((org.apache.arrow.vector.DateDayVector) vector).setSafe(rowIdx, row.getInt(col));
                    break;
                case TIME_WITHOUT_TIME_ZONE:
                    ((org.apache.arrow.vector.TimeMilliVector) vector).setSafe(rowIdx, row.getInt(col));
                    break;
                case TIMESTAMP_WITHOUT_TIME_ZONE: {
                    org.apache.flink.table.types.logical.TimestampType tt =
                            (org.apache.flink.table.types.logical.TimestampType) type;
                    org.apache.flink.table.data.TimestampData ts = row.getTimestamp(col, tt.getPrecision());
                    ((org.apache.arrow.vector.TimeStampMicroVector) vector)
                            .setSafe(rowIdx, ts.getMillisecond() * 1_000L + ts.getNanoOfMillisecond() / 1_000L);
                    break;
                }
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
                    org.apache.flink.table.types.logical.LocalZonedTimestampType ltt =
                            (org.apache.flink.table.types.logical.LocalZonedTimestampType) type;
                    org.apache.flink.table.data.TimestampData ts = row.getTimestamp(col, ltt.getPrecision());
                    ((org.apache.arrow.vector.TimeStampMicroTZVector) vector)
                            .setSafe(rowIdx, ts.getMillisecond() * 1_000L + ts.getNanoOfMillisecond() / 1_000L);
                    break;
                }
                default:
                    throw new UnsupportedOperationException(
                            "Unsupported Flink type for Flight sink: " + type);
            }
        }
    }
}
