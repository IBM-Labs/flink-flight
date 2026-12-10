//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight;

import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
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
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;

/**
 * A custom Flink {@link ScanTableSource} that reads rows from an Apache Arrow Flight stream
 * using the modern FLIP-27 {@link Source} API.
 */
public class FlightSource implements ScanTableSource {

    // -------------------------------------------------------------------------
    // Serializable config records passed into the Flink Source graph
    // -------------------------------------------------------------------------

    /**
     * Serializable snapshot of the connection parameters needed to build a
     * {@link FlightClient} on each task-manager worker.
     */
    public static class ConnectionConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        final String host;
        final int port;
        final boolean useTls;
        final byte[] tlsRootCerts;   // nullable
        final byte[] certChain;      // nullable
        final byte[] privateKey;     // nullable
        final String overrideHostname; // nullable
        final boolean disableServerVerification;

        public ConnectionConfig(
                String host, int port,
                boolean useTls,
                byte[] tlsRootCerts, byte[] certChain, byte[] privateKey,
                String overrideHostname, boolean disableServerVerification) {
            this.host = host;
            this.port = port;
            this.useTls = useTls;
            this.tlsRootCerts = tlsRootCerts;
            this.certChain = certChain;
            this.privateKey = privateKey;
            this.overrideHostname = overrideHostname;
            this.disableServerVerification = disableServerVerification;
        }

        /** Build a ready-to-connect {@link FlightClient} from this config. */
        FlightClient buildClient(BufferAllocator allocator) {
            return buildClient(allocator, host, port);
        }

        /**
         * Build a client for an explicit host/port (e.g. an endpoint location) while
         * keeping this config's TLS settings.
         */
        FlightClient buildClient(BufferAllocator allocator, String targetHost, int targetPort) {
            Location loc = useTls
                    ? Location.forGrpcTls(targetHost, targetPort)
                    : Location.forGrpcInsecure(targetHost, targetPort);
            FlightClient.Builder b = FlightClient.builder(allocator, loc);
            if (useTls) {
                if (tlsRootCerts != null)
                    b.trustedCertificates(new java.io.ByteArrayInputStream(tlsRootCerts));
                if (certChain != null && privateKey != null)
                    b.clientCertificate(
                            new java.io.ByteArrayInputStream(certChain),
                            new java.io.ByteArrayInputStream(privateKey));
                if (overrideHostname != null)
                    b.overrideHostname(overrideHostname);
                if (disableServerVerification)
                    b.verifyServer(false);
            }
            return b.build();
        }

        /** The fallback {@link Location} for this connection (used when an endpoint omits locations). */
        Location toLocation() {
            return useTls
                    ? Location.forGrpcTls(host, port)
                    : Location.forGrpcInsecure(host, port);
        }
    }

    /**
     * Serializable snapshot of a {@link FlightDescriptor}: either a path or a command.
     */
    public static class DescriptorConfig implements Serializable {
        private static final long serialVersionUID = 1L;
        final boolean isCommand;
        final List<String> path;      // used when isCommand=false
        final byte[] command;   // used when isCommand=true

        public DescriptorConfig(List<String> path) {
            this.isCommand = false;
            this.path = path;
            this.command = null;
        }

        public DescriptorConfig(byte[] command) {
            this.isCommand = true;
            this.path = null;
            this.command = command;
        }

        FlightDescriptor toFlightDescriptor() {
            return isCommand
                    ? FlightDescriptor.command(command)
                    : FlightDescriptor.path(path);
        }
    }

    // -------------------------------------------------------------------------
    // FlightSource fields
    // -------------------------------------------------------------------------

    private final RowType rowType;
    // Serializable configs — passed into the Flink Source graph
    private final ConnectionConfig connConfig;
    private final DescriptorConfig descConfig;
    /** Optional Flight SQL query. When non-null, Flight SQL protocol is used. */
    private final String sql;
    /**
     * Optional Substrait plan bytes. When non-null, {@link org.apache.arrow.flight.sql.FlightSqlClient#executeSubstrait}
     * is used instead of {@link org.apache.arrow.flight.sql.FlightSqlClient#execute}.
     * Mutually exclusive with {@link #sql}.
     */
    private final byte[] substraitPlanBytes;
    private final Boundedness boundedness;
    // Non-serializable Arrow objects — kept for asSummaryString / copy only
    private final FlightClient.Builder clientBuilder;
    private final FlightDescriptor descriptor;
   
    public FlightSource(RowType rowType,
    		ConnectionConfig connConfig, DescriptorConfig descConfig,
    		String sql, byte[] substraitPlanBytes, Boundedness boundedness,
    		FlightClient.Builder clientBuilder, FlightDescriptor descriptor) {
    	this.rowType = rowType;
    	this.connConfig = connConfig;
    	this.descConfig = descConfig;
    	this.sql = sql;
    	this.substraitPlanBytes = substraitPlanBytes;
    	this.boundedness = boundedness;
    	this.clientBuilder = clientBuilder;
    	this.descriptor = descriptor;
    }

    // -------------------------------------------------------------------------
    // ScanTableSource interface
    // -------------------------------------------------------------------------

    @Override
    public ChangelogMode getChangelogMode() {
        return ChangelogMode.insertOnly();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
    	return SourceProvider.of(new FlightSourceConnector(rowType, connConfig, descConfig, sql, substraitPlanBytes, boundedness));
    }
   
    @Override
    public DynamicTableSource copy() {
    	return new FlightSource(rowType, connConfig, descConfig, sql, substraitPlanBytes, boundedness, clientBuilder, descriptor);
    }
   
    @Override
    public String asSummaryString() {
    	if (sql != null) return String.format("FlightSource{sql=%s}", sql);
    	if (substraitPlanBytes != null) return String.format("FlightSource{substraitPlanBytes=%d bytes}", substraitPlanBytes.length);
    	return String.format("FlightSource{descriptor=%s}", descriptor);
    }

    // -------------------------------------------------------------------------
    // FLIP-27 Source Connector
    // -------------------------------------------------------------------------

    public static class FlightSourceConnector
            implements Source<RowData, FlightSourceSplit, FlightEnumeratorState> {

        private final RowType rowType;
        private final ConnectionConfig connConfig;
        private final DescriptorConfig descConfig;
        private final String sql;
        private final byte[] substraitPlanBytes;
        private final Boundedness boundedness;
      
        public FlightSourceConnector(RowType rowType, ConnectionConfig connConfig,
        		DescriptorConfig descConfig, String sql, byte[] substraitPlanBytes, Boundedness boundedness) {
        	this.rowType = rowType;
        	this.connConfig = connConfig;
        	this.descConfig = descConfig;
        	this.sql = sql;
        	this.substraitPlanBytes = substraitPlanBytes;
        	this.boundedness = boundedness;
        }

        @Override
        public Boundedness getBoundedness() {
            return boundedness;
        }

        @Override
        public SplitEnumerator<FlightSourceSplit, FlightEnumeratorState> createEnumerator(
        		SplitEnumeratorContext<FlightSourceSplit> enumContext) {
        	return new FlightSplitEnumerator(enumContext, connConfig, descConfig, sql, substraitPlanBytes, Collections.emptyList());
        }
      
        @Override
        public SplitEnumerator<FlightSourceSplit, FlightEnumeratorState> restoreEnumerator(
        		SplitEnumeratorContext<FlightSourceSplit> enumContext,
        		FlightEnumeratorState checkpoint) {
        	return new FlightSplitEnumerator(enumContext, connConfig, descConfig, sql, substraitPlanBytes, checkpoint.getRemainingSplits());
        }

        @Override
        public SimpleVersionedSerializer<FlightSourceSplit> getSplitSerializer() {
            return new FlightSourceSplitSerializer();
        }

        @Override
        public SimpleVersionedSerializer<FlightEnumeratorState> getEnumeratorCheckpointSerializer() {
            return new FlightEnumeratorStateSerializer();
        }

        @Override
        public SourceReader<RowData, FlightSourceSplit> createReader(SourceReaderContext readerContext) {
            return new FlightSourceReader(rowType, connConfig, readerContext);
        }
    }

    // -------------------------------------------------------------------------
    // Split
    // -------------------------------------------------------------------------

    public static class FlightSourceSplit implements SourceSplit, Serializable {
        private static final long serialVersionUID = 1L;

        private final String splitId;
        private final String host;
        private final int port;
        private final byte[] ticketBytes;

        public FlightSourceSplit(String splitId, String host, int port, byte[] ticketBytes) {
            this.splitId = splitId;
            this.host = host;
            this.port = port;
            this.ticketBytes = ticketBytes;
        }

        @Override
        public String splitId() {
            return splitId;
        }

        public String getHost() {
            return host;
        }

        public int getPort() {
            return port;
        }

        public byte[] getTicketBytes() {
            return ticketBytes;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof FlightSourceSplit)) return false;
            FlightSourceSplit that = (FlightSourceSplit) o;
            return port == that.port && Objects.equals(splitId, that.splitId) && Objects.equals(host, that.host)
                    && java.util.Arrays.equals(ticketBytes, that.ticketBytes);
        }

        @Override
        public int hashCode() {
            return 31 * Objects.hash(splitId, host, port) + java.util.Arrays.hashCode(ticketBytes);
        }
    }

    // -------------------------------------------------------------------------
    // Split Serializer
    // -------------------------------------------------------------------------

    public static class FlightSourceSplitSerializer implements SimpleVersionedSerializer<FlightSourceSplit> {
        private static final int CURRENT_VERSION = 1;

        @Override
        public int getVersion() {
            return CURRENT_VERSION;
        }

        @Override
        public byte[] serialize(FlightSourceSplit split) throws IOException {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(baos);
            out.writeUTF(split.splitId());
            out.writeUTF(split.getHost());
            out.writeInt(split.getPort());
            out.writeInt(split.getTicketBytes().length);
            out.write(split.getTicketBytes());
            out.flush();
            return baos.toByteArray();
        }

        @Override
        public FlightSourceSplit deserialize(int version, byte[] serialized) throws IOException {
            if (version != CURRENT_VERSION) {
                throw new IOException("Unsupported split serializer version: " + version);
            }
            ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
            DataInputStream in = new DataInputStream(bais);
            String splitId = in.readUTF();
            String host = in.readUTF();
            int port = in.readInt();
            int ticketLen = in.readInt();
            byte[] ticketBytes = new byte[ticketLen];
            in.readFully(ticketBytes);
            return new FlightSourceSplit(splitId, host, port, ticketBytes);
        }
    }

    // -------------------------------------------------------------------------
    // Enumerator Checkpoint State & Serializer
    // -------------------------------------------------------------------------

    public static class FlightEnumeratorState implements Serializable {
        private static final long serialVersionUID = 1L;
        private final List<FlightSourceSplit> remainingSplits;

        public FlightEnumeratorState(List<FlightSourceSplit> remainingSplits) {
            this.remainingSplits = remainingSplits;
        }

        public List<FlightSourceSplit> getRemainingSplits() {
            return remainingSplits;
        }
    }

    public static class FlightEnumeratorStateSerializer implements SimpleVersionedSerializer<FlightEnumeratorState> {
        private static final int CURRENT_VERSION = 1;
        private final FlightSourceSplitSerializer splitSerializer = new FlightSourceSplitSerializer();

        @Override
        public int getVersion() {
            return CURRENT_VERSION;
        }

        @Override
        public byte[] serialize(FlightEnumeratorState state) throws IOException {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(baos);
            out.writeInt(state.getRemainingSplits().size());
            for (FlightSourceSplit split : state.getRemainingSplits()) {
                byte[] splitBytes = splitSerializer.serialize(split);
                out.writeInt(splitBytes.length);
                out.write(splitBytes);
            }
            out.flush();
            return baos.toByteArray();
        }

        @Override
        public FlightEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
            if (version != CURRENT_VERSION) {
                throw new IOException("Unsupported enumerator state serializer version: " + version);
            }
            ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
            DataInputStream in = new DataInputStream(bais);
            int count = in.readInt();
            List<FlightSourceSplit> splits = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int len = in.readInt();
                byte[] splitBytes = new byte[len];
                in.readFully(splitBytes);
                splits.add(splitSerializer.deserialize(splitSerializer.getVersion(), splitBytes));
            }
            return new FlightEnumeratorState(splits);
        }
    }

    // -------------------------------------------------------------------------
    // Split Enumerator
    // -------------------------------------------------------------------------

    public static class FlightSplitEnumerator implements SplitEnumerator<FlightSourceSplit, FlightEnumeratorState> {

        private final SplitEnumeratorContext<FlightSourceSplit> context;
        private final ConnectionConfig connConfig;
        private final DescriptorConfig descConfig;
        /** Non-null when Flight SQL mode is active. */
        private final String sql;
        /** Non-null when Substrait mode is active. Mutually exclusive with {@link #sql}. */
        private final byte[] substraitPlanBytes;
        private final Queue<FlightSourceSplit> unassignedSplits;
        private boolean initialized = false;
      
        public FlightSplitEnumerator(
        		SplitEnumeratorContext<FlightSourceSplit> context,
        		ConnectionConfig connConfig,
        		DescriptorConfig descConfig,
        		String sql,
        		byte[] substraitPlanBytes,
        		List<FlightSourceSplit> restoredSplits) {
        	this.context = context;
        	this.connConfig = connConfig;
        	this.descConfig = descConfig;
        	this.sql = sql;
        	this.substraitPlanBytes = substraitPlanBytes;
        	this.unassignedSplits = new ArrayDeque<>(restoredSplits);
        	if (!restoredSplits.isEmpty()) {
        		this.initialized = true;
        	}
        }

        @Override
        public void start() {
            if (!initialized) {
                discoverSplits();
                initialized = true;
            }
        }

        private void discoverSplits() {
        	try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        		 FlightClient client = connConfig.buildClient(allocator)) {
        		final FlightInfo info;
        		if (sql != null) {
        			// Flight SQL path: execute the SQL query
        			try (FlightSqlClient sqlClient = new FlightSqlClient(client)) {
        				info = sqlClient.execute(sql);
        			}
        		} else if (substraitPlanBytes != null) {
        			// Substrait path: send the plan bytes via executeSubstrait
        			try (FlightSqlClient sqlClient = new FlightSqlClient(client)) {
        				info = sqlClient.executeSubstrait(
        						new FlightSqlClient.SubstraitPlan(substraitPlanBytes, ""));
        			}
        		} else {
        			// Plain Flight path: use the configured descriptor
        			info = client.getInfo(descConfig.toFlightDescriptor());
        		}
                int splitIndex = 0;
                for (FlightEndpoint endpoint : info.getEndpoints()) {
                    List<Location> epLocations = endpoint.getLocations();
                    Location doGetLocation = epLocations.isEmpty()
                            ? connConfig.toLocation()
                            : epLocations.get(0);
                    URI uri = doGetLocation.getUri();
                    String splitHost = (uri != null && uri.getHost() != null) ? uri.getHost() : connConfig.host;
                    int splitPort = (uri != null && uri.getPort() != -1) ? uri.getPort() : connConfig.port;
                    byte[] ticketBytes = endpoint.getTicket().getBytes();
                    String splitId = "split-" + splitIndex++;
                    unassignedSplits.add(new FlightSourceSplit(splitId, splitHost, splitPort, ticketBytes));
                }
            } catch (Exception e) {
                throw new RuntimeException("Failed to discover Flight endpoints", e);
            }
        }

        @Override
        public void handleSplitRequest(int subtaskId, String requesterHostname) {
            assignSplitsToSubtask(subtaskId);
        }

        @Override
        public void addSplitsBack(List<FlightSourceSplit> splits, int subtaskId) {
            unassignedSplits.addAll(splits);
            assignSplitsToSubtask(subtaskId);
        }

        @Override
        public void addReader(int subtaskId) {
            assignSplitsToSubtask(subtaskId);
        }

        private void assignSplitsToSubtask(int subtaskId) {
            if (!unassignedSplits.isEmpty()) {
                FlightSourceSplit split = unassignedSplits.poll();
                if (split != null) {
                    context.assignSplits(new SplitsAssignment<>(Collections.singletonMap(subtaskId, List.of(split))));
                }
            }
            if (unassignedSplits.isEmpty()) {
                context.signalNoMoreSplits(subtaskId);
            }
        }

        @Override
        public FlightEnumeratorState snapshotState(long checkpointId) throws Exception {
            return new FlightEnumeratorState(new ArrayList<>(unassignedSplits));
        }

        @Override
        public void close() throws IOException {
        }
    }

    // -------------------------------------------------------------------------
    // Source Reader
    // -------------------------------------------------------------------------

    public static class FlightSourceReader implements SourceReader<RowData, FlightSourceSplit> {

        private final RowType rowType;
        private final ConnectionConfig connConfig;
        private final SourceReaderContext readerContext;
        private final Queue<FlightSourceSplit> pendingSplits = new ArrayDeque<>();
        private boolean noMoreSplits = false;
        private boolean splitRequested = false;
        // Completed when there is something for pollNext to do; replaced with a
        // pending future when the reader goes idle so Flink stops polling.
        private CompletableFuture<Void> availability = CompletableFuture.completedFuture(null);

        private BufferAllocator allocator;
        private FlightClient currentClient;
        private FlightStream currentStream;
        private VectorSchemaRoot currentRoot;
        private int currentRowIdx = 0;
        private int currentBatchRowCount = 0;

        public FlightSourceReader(RowType rowType, ConnectionConfig connConfig,
                SourceReaderContext readerContext) {
            this.rowType = rowType;
            this.connConfig = connConfig;
            this.readerContext = readerContext;
        }

        @Override
        public void start() {
            allocator = new RootAllocator(Long.MAX_VALUE);
        }

        @Override
        public InputStatus pollNext(ReaderOutput<RowData> output) throws Exception {
            while (true) {
                if (currentStream != null) {
                    if (currentRowIdx < currentBatchRowCount) {
                        RowData row = toRowData(currentRoot, currentRowIdx++);
                        output.collect(row);
                        return InputStatus.MORE_AVAILABLE;
                    }
                    if (currentStream.next()) {
                        currentRoot = currentStream.getRoot();
                        currentBatchRowCount = currentRoot.getRowCount();
                        currentRowIdx = 0;
                        continue;
                    }
                    // End of stream for current split
                    closeCurrentSplit();
                }

                if (!pendingSplits.isEmpty()) {
                    FlightSourceSplit nextSplit = pendingSplits.poll();
                    openSplit(nextSplit);
                    continue;
                }

                if (noMoreSplits) {
                    return InputStatus.END_OF_INPUT;
                }

                // Idle: ask the enumerator for more work (it replies with a split
                // or signalNoMoreSplits) so this reader can't wait forever.
                if (!splitRequested) {
                    readerContext.sendSplitRequest();
                    splitRequested = true;
                }
                if (availability.isDone()) {
                    availability = new CompletableFuture<>();
                }
                return InputStatus.NOTHING_AVAILABLE;
            }
        }

        private void openSplit(FlightSourceSplit split) {
            currentClient = connConfig.buildClient(allocator, split.getHost(), split.getPort());
            Ticket ticket = new Ticket(split.getTicketBytes());
            currentStream = currentClient.getStream(ticket);
            currentRowIdx = 0;
            currentBatchRowCount = 0;
        }

        private void closeCurrentSplit() {
            if (currentStream != null) {
                try {
                    currentStream.close();
                } catch (Exception ignored) {
                }
                currentStream = null;
            }
            if (currentClient != null) {
                try {
                    currentClient.close();
                } catch (Exception ignored) {
                }
                currentClient = null;
            }
            currentRoot = null;
            currentRowIdx = 0;
            currentBatchRowCount = 0;
        }

        private RowData toRowData(VectorSchemaRoot root, int rowIdx) {
            GenericRowData row = new GenericRowData(rowType.getFieldCount());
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
                    // DuckDB may return HUGEINT as VarChar — fall through to string parse
                    return Long.parseLong(vector.getObject(rowIdx).toString());
                case FLOAT:
                    return ((Float4Vector) vector).get(rowIdx);
                case DOUBLE:
                    if (vector instanceof DecimalVector)
                        return ((DecimalVector) vector).getObject(rowIdx).doubleValue();
                    return ((Float8Vector) vector).get(rowIdx);
                case DECIMAL: {
                    BigDecimal bd = ((DecimalVector) vector).getObject(rowIdx);
                    DecimalType dt = (DecimalType) type;
                    return DecimalData.fromBigDecimal(bd, dt.getPrecision(), dt.getScale());
                }
                case CHAR:
                case VARCHAR:
                    return StringData.fromBytes(((VarCharVector) vector).get(rowIdx));
                case BINARY:
                case VARBINARY:
                    return ((VarBinaryVector) vector).get(rowIdx);
                case DATE:
                    // Arrow DateDay → days since epoch (int), which is what Flink DATE expects
                    return ((DateDayVector) vector).get(rowIdx);
                case TIME_WITHOUT_TIME_ZONE:
                    // Arrow TimeMilli → milliseconds of day (int)
                    return ((TimeMilliVector) vector).get(rowIdx);
                case TIMESTAMP_WITHOUT_TIME_ZONE: {
                    // Arrow TimeStampMicro (no tz) → microseconds since epoch
                    if (vector instanceof TimeStampMicroVector) {
                        long micros = ((TimeStampMicroVector) vector).get(rowIdx);
                        return TimestampData.fromEpochMillis(Math.floorDiv(micros, 1_000L), (int) Math.floorMod(micros, 1_000L) * 1_000);
                    }
                    // Fallback: TimeStampMilli
                    long millis = ((TimeStampMilliVector) vector).get(rowIdx);
                    return TimestampData.fromEpochMillis(millis);
                }
                case TIMESTAMP_WITH_LOCAL_TIME_ZONE: {
                    // Arrow TimeStampMicro (UTC tz) → microseconds since epoch
                    if (vector instanceof TimeStampMicroVector) {
                        long micros = ((TimeStampMicroVector) vector).get(rowIdx);
                        return TimestampData.fromEpochMillis(Math.floorDiv(micros, 1_000L), (int) Math.floorMod(micros, 1_000L) * 1_000);
                    }
                    long millis = ((TimeStampMilliVector) vector).get(rowIdx);
                    return TimestampData.fromEpochMillis(millis);
                }
                default:
                    Object obj = vector.getObject(rowIdx);
                    return obj == null ? null : obj;
            }
        }

        @Override
        public List<FlightSourceSplit> snapshotState(long checkpointId) {
            return new ArrayList<>(pendingSplits);
        }

        @Override
        public CompletableFuture<Void> isAvailable() {
            return availability;
        }

        @Override
        public void addSplits(List<FlightSourceSplit> splits) {
            pendingSplits.addAll(splits);
            splitRequested = false;
            availability.complete(null);
        }

        @Override
        public void notifyNoMoreSplits() {
            noMoreSplits = true;
            availability.complete(null);
        }

        @Override
        public void handleSourceEvents(SourceEvent sourceEvent) {
        }

        @Override
        public void close() throws Exception {
            closeCurrentSplit();
            if (allocator != null) {
                allocator.close();
                allocator = null;
            }
        }
    }
}
