//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.support;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Minimal Flight SQL server that runs inside the test JVM.
 *
 * <p>Serves a fixed table {@code (id INT, name VARCHAR)} with {@link #ROW_COUNT}
 * rows where {@code name = "name-<id>"}, regardless of the SQL it receives. The
 * rows are split across {@code numEndpoints} endpoints: endpoint {@code i} serves
 * the rows where {@code id % numEndpoints == i}. Endpoints advertise no location,
 * so clients read them from the same server.
 *
 * <p>Every SQL string received via {@code getFlightInfoStatement} is recorded and
 * available from {@link #receivedQueries()}.
 */
public final class InProcessFlightSqlServer extends NoOpFlightSqlProducer implements AutoCloseable {

    public static final int ROW_COUNT = 10;

    public static final Schema SCHEMA = new Schema(List.of(
            Field.nullable("id", new ArrowType.Int(32, true)),
            Field.nullable("name", ArrowType.Utf8.INSTANCE)));

    private final int numEndpoints;
    private final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
    private final FlightServer server;
    private final List<String> receivedQueries = new CopyOnWriteArrayList<>();
    private final List<List<Object>> receivedPutRows = new CopyOnWriteArrayList<>();
    private volatile boolean failPuts = false;

    public InProcessFlightSqlServer(int numEndpoints) throws Exception {
        this.numEndpoints = numEndpoints;
        this.server = FlightServer.builder(allocator, Location.forGrpcInsecure("localhost", 0), this)
                .build()
                .start();
    }

    /** gRPC URL for the {@code flight_server.grpc_url} option. */
    public String grpcUrl() {
        return "grpc://localhost:" + server.getPort();
    }

    public List<String> receivedQueries() {
        return receivedQueries;
    }

    /** Rows received through {@code DoPut}, each as a list of column values. */
    public List<List<Object>> receivedPutRows() {
        return receivedPutRows;
    }

    /** Make every subsequent {@code DoPut} fail with an INTERNAL error. */
    public void failPuts() {
        this.failPuts = true;
    }

    @Override
    public Runnable acceptPut(CallContext context, FlightStream flightStream,
                              StreamListener<PutResult> ackStream) {
        return () -> {
            if (failPuts) {
                ackStream.onError(CallStatus.INTERNAL.withDescription("put rejected by test server")
                        .toRuntimeException());
                return;
            }
            while (flightStream.next()) {
                VectorSchemaRoot root = flightStream.getRoot();
                for (int row = 0; row < root.getRowCount(); row++) {
                    List<Object> values = new ArrayList<>();
                    for (FieldVector vector : root.getFieldVectors()) {
                        values.add(vector.getObject(row));
                    }
                    receivedPutRows.add(values);
                }
            }
            ackStream.onCompleted();
        };
    }

    @Override
    public FlightInfo getFlightInfoStatement(CommandStatementQuery command, CallContext context,
                                             FlightDescriptor descriptor) {
        receivedQueries.add(command.getQuery());
        List<FlightEndpoint> endpoints = new ArrayList<>();
        for (int i = 0; i < numEndpoints; i++) {
            TicketStatementQuery ticket = TicketStatementQuery.newBuilder()
                    .setStatementHandle(ByteString.copyFromUtf8(Integer.toString(i)))
                    .build();
            endpoints.add(new FlightEndpoint(new Ticket(Any.pack(ticket).toByteArray())));
        }
        return new FlightInfo(SCHEMA, descriptor, endpoints, -1, ROW_COUNT);
    }

    @Override
    public void getStreamStatement(TicketStatementQuery ticket, CallContext context,
                                   ServerStreamListener listener) {
        int partition = Integer.parseInt(ticket.getStatementHandle().toStringUtf8());
        try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator)) {
            IntVector ids = (IntVector) root.getVector("id");
            VarCharVector names = (VarCharVector) root.getVector("name");
            root.allocateNew();
            int row = 0;
            for (int id = 0; id < ROW_COUNT; id++) {
                if (id % numEndpoints != partition) continue;
                ids.setSafe(row, id);
                names.setSafe(row, ("name-" + id).getBytes(StandardCharsets.UTF_8));
                row++;
            }
            root.setRowCount(row);
            listener.start(root);
            listener.putNext();
            listener.completed();
        }
    }

    @Override
    public void close() throws Exception {
        server.shutdown();
        server.awaitTermination();
        allocator.close();
    }
}
