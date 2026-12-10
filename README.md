# flink-flight

**Stream Arrow Flight data directly into Apache Flink** — no Kafka, no staging, no glue code.

`flink-flight` is an early-stage (0.1) Flink connector that turns any [Apache Arrow Flight](https://arrow.apache.org/docs/format/Flight.html) or [Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html) server into a first-class Flink source and sink. Wire up a `CREATE TABLE` with a gRPC URL and you're done. Every Flight endpoint becomes an independent Flink split, so N partitions fan out to N subtasks automatically — no manual parallelism tuning required.

**What you get:**

- **`FlightSource`** — FLIP-27 source for plain Flight, Flight SQL, and Substrait query plans; works in batch *and* streaming mode
- **`FlightSink`** — writes Arrow batches back to any Flight server using `startPut`
- **`flight_query` PTF** — DDL-free inline Flight SQL queries inside any `TABLE(...)` expression
- **mTLS** — mutual TLS from a single `grpc+tls://` URL change

---

## How it works

`FlightSource` calls `getFlightInfo` for a given descriptor and maps **each returned `FlightEndpoint` to an independent Flink source split**. The `FlightSplitEnumerator` preserves each endpoint's own `Location` (host/port) when provided, falling back to the connection URL otherwise. The result is true data-parallel ingestion: a server that returns N endpoints drives N Flink subtasks reading concurrently from distinct data ranges.

> **Note for server authors:** endpoints returned by `getFlightInfo` must represent **disjoint partitions** of the dataset. Returning the same ticket on multiple endpoints will produce duplicate rows.

The connector works in both **batch** (`BOUNDED`) and **streaming** (`CONTINUOUS_UNBOUNDED`) modes.

---

## Quick start

```sql
-- Read from a Flight server in three lines of SQL
CREATE TEMPORARY TABLE orders (
  o_custkey    BIGINT,
  o_totalprice DECIMAL(15, 2)
) WITH (
  'connector'               = 'flight-source',
  'flight_server.grpc_url'  = 'grpc://localhost:4010',
  'flight_descriptor.path'  = 'orders'
);

SELECT o_custkey, SUM(o_totalprice) AS total_spend
FROM orders
GROUP BY o_custkey;
```

That's it. The schema comes from your DDL; the data comes from Flight.

---

## FlightSource — plain Flight

Use `flight_descriptor.path` or `flight_descriptor.command_b64` to fetch a pre-defined dataset from the server.

### SQL API

```sql
CREATE TEMPORARY TABLE flight_in (
  o_custkey    BIGINT,
  o_totalprice DECIMAL(15, 2)
) WITH (
  'connector'               = 'flight-source',
  'flight_server.grpc_url'  = 'grpc://localhost:4010',
  'flight_descriptor.path'  = 'home'
);

SELECT o_custkey, SUM(o_totalprice) AS total_spend
FROM flight_in
GROUP BY o_custkey;
```

### Table API

```java
TableEnvironment tEnv = TableEnvironment.create(
    EnvironmentSettings.newInstance().inStreamingMode().build());

tEnv.createTemporaryTable("flight_in",
    TableDescriptor.forConnector(FlightSourceFactory.IDENTIFIER)
        .schema(Schema.newBuilder()
            .column("o_custkey",    DataTypes.BIGINT())
            .column("o_totalprice", DataTypes.DECIMAL(15, 2))
            .build())
        .option(FlightSourceFactory.SERVER_GRPC_URL.key(), "grpc://localhost:4010")
        .option(FlightSourceFactory.DESCRIPTOR_PATH.key(), "home")
        .build());

Table report = tEnv.from("flight_in")
    .groupBy(col("o_custkey"))
    .select(
        col("o_custkey"),
        call("sum", col("o_totalprice")).as("total_spend")
    );

try (CloseableIterator<Row> it = report.execute().collect()) {
    it.forEachRemaining(System.out::println);
}
```

---

## `flight_query` PTF — DDL-free inline queries

Don't want to write a `CREATE TABLE` just to run a quick query? Register `FlightQueryFunction` as a system function once, then call it inline inside any `TABLE(...)` expression.

### Registration

```java
tEnv.createTemporarySystemFunction("flight_query", FlightQueryFunction.class);
```

### SQL usage

```sql
-- Aggregate over a Flight SQL result without any intermediate DDL
SELECT f0 AS region, SUM(f2) AS total_revenue
FROM TABLE(
  flight_query(
    'grpc://localhost:4010',
    'SELECT region, product, revenue, qty FROM sales'
  )
)
GROUP BY f0
ORDER BY total_revenue DESC;
```

Columns are referenced by **position** (`f0`, `f1`, `f2`, …) because the schema is resolved at runtime from the server's Arrow response. Wrap with a renaming SELECT if you prefer named columns:

```sql
SELECT f0 AS region, f1 AS product, f2 AS revenue, f3 AS qty
FROM TABLE(
  flight_query('grpc://localhost:4010', 'SELECT region, product, revenue, qty FROM sales')
)
```

### TLS

Use the `grpc+tls://` prefix — the server certificate must be trusted by the JVM default trust-store:

```sql
SELECT COUNT(*)
FROM TABLE(
  flight_query('grpc+tls://secure.example.com:443', 'SELECT id FROM events')
)
```

---

## FlightSource — Flight SQL (`query.sql`)

When `query.sql` is set the connector switches to the [Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html) protocol. `FlightSplitEnumerator` calls `FlightSqlClient.execute(sql)` to obtain the `FlightInfo`, then reads each endpoint ticket with `do_get` — exactly as a standard Flight SQL client would. The `flight_descriptor.*` options are ignored when `query.sql` is set.

**Tip:** embed `WHERE` clauses directly in `query.sql` to push filtering to the server. Flink never receives the discarded rows.

### SQL API

```sql
-- 1. Run DDL/DML on the server (fire-and-forget; Flink reads the empty result set)
CREATE TEMPORARY TABLE setup_table (dummy INT)
WITH (
  'connector'              = 'flight-source',
  'flight_server.grpc_url' = 'grpc://localhost:4010',
  'query.sql'              = 'CREATE TABLE IF NOT EXISTS sales (region VARCHAR, product VARCHAR, revenue DOUBLE, qty INTEGER)',
  'source.boundedness'     = 'BOUNDED'
);
SELECT * FROM setup_table;

-- 2. Query the table
CREATE TEMPORARY TABLE sales (
  region  STRING,
  product STRING,
  revenue DOUBLE,
  qty     INT
) WITH (
  'connector'              = 'flight-source',
  'flight_server.grpc_url' = 'grpc://localhost:4010',
  'query.sql'              = 'SELECT region, product, revenue, qty FROM sales',
  'source.boundedness'     = 'BOUNDED'
);

-- 3. Aggregate on the Flink side
SELECT region, SUM(revenue) AS total_revenue
FROM sales
GROUP BY region
ORDER BY total_revenue DESC;
```

Push filters to the server to minimise wire traffic:

```sql
'query.sql' = 'SELECT region, revenue FROM sales WHERE product = ''Widget'' AND revenue > 10000'
```

### Table API

```java
TableEnvironment tEnv = TableEnvironment.create(
    EnvironmentSettings.newInstance().inBatchMode().build());

// 1. Seed data on the server via FlightSqlClient
try (BufferAllocator alloc = new RootAllocator(Long.MAX_VALUE);
     FlightClient fc = FlightClient.builder(alloc,
             Location.forGrpcInsecure("localhost", 4010)).build();
     FlightSqlClient sql = new FlightSqlClient(fc)) {

    drain(sql, sql.execute(
        "CREATE TABLE IF NOT EXISTS sales"
        + " (region VARCHAR, product VARCHAR, revenue DOUBLE, qty INTEGER)"));

    drain(sql, sql.execute(
        "INSERT INTO sales"
        + " SELECT * FROM ("
        + "   VALUES ('North','Widget',12500.0,100),('South','Widget',19999.99,160)"
        + " ) t(region,product,revenue,qty)"
        + " WHERE NOT EXISTS (SELECT 1 FROM sales)"));
}

// 2. Register the Flight SQL source table
tEnv.createTemporaryTable("sales",
    TableDescriptor.forConnector(FlightSourceFactory.IDENTIFIER)
        .schema(Schema.newBuilder()
            .column("region",  DataTypes.STRING())
            .column("product", DataTypes.STRING())
            .column("revenue", DataTypes.DOUBLE())
            .column("qty",     DataTypes.INT())
            .build())
        .option(FlightSourceFactory.SERVER_GRPC_URL.key(), "grpc://localhost:4010")
        .option(FlightSourceFactory.QUERY_SQL.key(),
                "SELECT region, product, revenue, qty FROM sales")
        .option(FlightSourceFactory.SOURCE_BOUNDEDNESS.key(), "BOUNDED")
        .build());

// 3. Query
Table result = tEnv.from("sales")
    .filter(col("product").isEqual(lit("Widget")))
    .groupBy(col("region"))
    .select(
        col("region"),
        col("revenue").sum().as("total_revenue")
    );

try (CloseableIterator<Row> it = result.execute().collect()) {
    it.forEachRemaining(row ->
        System.out.printf("%-8s  %.2f%n", row.getField(0), row.getField(1)));
}
```

The `drain` helper consumes and discards a `FlightInfo`'s result set (needed for DDL/DML that return no rows):

```java
private static void drain(FlightSqlClient sql, FlightInfo info) throws Exception {
    for (var ep : info.getEndpoints()) {
        try (FlightStream s = sql.getStream(ep.getTicket())) {
            while (s.next()) { /* consume */ }
        }
    }
}
```

---

## FlightSource — Substrait plans (`query.substrait.*`)

Already holding a query-plan object from a planner? Skip the SQL round-trip and hand the serialised [Substrait](https://substrait.io/) `Plan` protobuf directly to the connector. Two mutually exclusive formats are accepted:

| Option                 | Format                                         |
| ---------------------- | ---------------------------------------------- |
| `query.substrait.b64`  | Base64-encoded Substrait `Plan` protobuf bytes |
| `query.substrait.json` | Substrait `Plan` in Protobuf JSON format       |

Both are mutually exclusive with `query.sql` and `flight_descriptor.*`. Internally the connector wraps the plan bytes in a `FlightDescriptor.command(bytes)` and calls `getFlightInfo` — the same wire path as `query.sql`, just with plan bytes as the payload.

### SQL API — `query.substrait.b64`

```sql
CREATE TEMPORARY TABLE nation (
  n_nationkey INT,
  n_name      STRING,
  n_regionkey INT,
  n_comment   STRING
) WITH (
  'connector'               = 'flight-source',
  'flight_server.grpc_url'  = 'grpc://localhost:4010',
  'query.substrait.b64'     = '<base64-encoded-plan-bytes>',
  'source.boundedness'      = 'BOUNDED'
);

SELECT n_name FROM nation;
```

### SQL API — `query.substrait.json`

Protobuf JSON is easier to embed inline — no pre-encoding step required:

```sql
CREATE TEMPORARY TABLE nation (
  n_nationkey INT,
  n_name      STRING,
  n_regionkey INT,
  n_comment   STRING
) WITH (
  'connector'               = 'flight-source',
  'flight_server.grpc_url'  = 'grpc://localhost:4010',
  'query.substrait.json'    = '{"version":{"minorNumber":53,"producer":"flink-flight"},"relations":[{"root":{"input":{"read":{"baseSchema":{"names":["n_nationkey","n_name","n_regionkey","n_comment"],"struct":{"types":[{"i32":{}},{"string":{}},{"i32":{}},{"string":{}}]}}},"namedTable":{"names":["nation"]}}},"names":["n_nationkey","n_name","n_regionkey","n_comment"]}}]}',
  'source.boundedness'      = 'BOUNDED'
);

SELECT n_name FROM nation;
```

### Building a plan in Java

```java
Plan plan = Plan.newBuilder()
    .setVersion(Version.newBuilder().setMinorNumber(53).setProducer("flink-flight"))
    .addRelations(PlanRel.newBuilder().setRoot(
        RelRoot.newBuilder()
            .addAllNames(List.of("n_nationkey", "n_name", "n_regionkey", "n_comment"))
            .setInput(Rel.newBuilder().setRead(
                ReadRel.newBuilder()
                    .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("nation"))
                    .setBaseSchema(NamedStruct.newBuilder()
                        .addAllNames(List.of("n_nationkey", "n_name", "n_regionkey", "n_comment"))
                        .setStruct(Type.Struct.newBuilder()
                            .addTypes(Type.newBuilder().setI32(Type.I32.newBuilder()))
                            .addTypes(Type.newBuilder().setString(Type.String.newBuilder()))
                            .addTypes(Type.newBuilder().setI32(Type.I32.newBuilder()))
                            .addTypes(Type.newBuilder().setString(Type.String.newBuilder()))))))))
    .build();

// Option A — Base64
String b64 = Base64.getEncoder().encodeToString(plan.toByteArray());

// Option B — Protobuf JSON
String json = JsonFormat.printer().print(plan);
```

---

## TLS / mTLS

Switch `grpc://` to `grpc+tls://` and supply the certificate material as Base64-encoded PEM strings. The same options work on both source and sink.

```java
tEnv.executeSql(
    "CREATE TEMPORARY TABLE secure_in (" +
    "  id BIGINT," +
    "  val DOUBLE" +
    ") WITH (" +
    "  'connector'                              = 'flight-source'," +
    "  'flight_server.grpc_url'                 = 'grpc+tls://flight.example.com:443'," +
    "  'flight_server.tls_root_certs_b64'       = '<base64-pem>'," +
    "  'flight_descriptor.path'                 = 'my_dataset'" +
    ")"
);
```

For mutual TLS, also set `flight_server.cert_chain_b64` and `flight_server.private_key_b64`. See the [configuration reference](#configuration-options) for all TLS options.

---

## FlightSink

`FlightSink` writes Flink rows to an Arrow Flight server using `FlightClient.startPut`. Rows are buffered into Arrow `VectorSchemaRoot` batches and flushed via `putNext()` when the batch reaches `sink.batch_size` rows, or at end-of-input.

**Delivery guarantee:** at-least-once. Exactly-once requires server-side transaction support.

### How it works

1. `FlightSinkWriter` opens a connection and calls `client.startPut(descriptor, root, listener)` on construction — no lazy init.
2. Each `RowData` is written into Arrow vectors via `FlinkArrowSchemaConverter`, which derives the Arrow `Schema` from the Flink `RowType`.
3. When `pendingRows >= batchSize`, `putNext()` is called and the vectors are cleared.
4. On `flush(endOfInput=true)`, remaining rows are flushed and `completed()` + `getResult()` block until the server acknowledges the stream.
5. `close()` performs a best-effort drain, then releases the `VectorSchemaRoot`, `FlightClient`, and `BufferAllocator` in order.

### Sink configuration options

All `flight_server.*` and `flight_descriptor.*` source options are accepted. The sink adds one extra option:

| Option            | Required | Default | Description                                                           |
| ----------------- | -------- | ------- | --------------------------------------------------------------------- |
| `sink.batch_size` |          | `1000`  | Rows to buffer before issuing a `putNext()` call to the Flight server |

### SQL API

```sql
CREATE TEMPORARY TABLE flight_out (
  o_custkey    BIGINT,
  o_totalprice DECIMAL(15, 2)
) WITH (
  'connector'               = 'flight-sink',
  'flight_server.grpc_url'  = 'grpc://localhost:4010',
  'flight_descriptor.path'  = 'home',
  'sink.batch_size'         = '1000'
);

INSERT INTO flight_out
SELECT o_custkey, o_totalprice FROM flight_in;
```

### Table API

```java
TableEnvironment tEnv = TableEnvironment.create(
    EnvironmentSettings.newInstance().inBatchMode().build());

Table sourceData = tEnv.fromValues(
    DataTypes.ROW(
        DataTypes.FIELD("o_custkey",    DataTypes.BIGINT()),
        DataTypes.FIELD("o_totalprice", DataTypes.DECIMAL(15, 2))
    ),
    Expressions.row(1L, new java.math.BigDecimal("100.00")),
    Expressions.row(2L, new java.math.BigDecimal("250.50"))
);

tEnv.createTemporaryTable("flight_out",
    TableDescriptor.forConnector(FlightSinkFactory.IDENTIFIER)
        .schema(Schema.newBuilder()
            .column("o_custkey",    DataTypes.BIGINT())
            .column("o_totalprice", DataTypes.DECIMAL(15, 2))
            .build())
        .option(FlightSourceFactory.SERVER_GRPC_URL.key(), "grpc://localhost:4010")
        .option(FlightSourceFactory.DESCRIPTOR_PATH.key(), "home")
        .option(FlightSinkFactory.SINK_BATCH_SIZE.key(), "1000")
        .build());

sourceData.executeInsert("flight_out").await();
```

### TLS example

```java
tEnv.executeSql(
    "CREATE TEMPORARY TABLE secure_out (" +
    "  id  BIGINT," +
    "  val DOUBLE" +
    ") WITH (" +
    "  'connector'                        = 'flight-sink'," +
    "  'flight_server.grpc_url'           = 'grpc+tls://flight.example.com:443'," +
    "  'flight_server.tls_root_certs_b64' = '<base64-pem>'," +
    "  'flight_descriptor.path'           = 'my_dataset'," +
    "  'sink.batch_size'                  = '500'" +
    ")"
);
```

---

## End-to-end example — filter orders by spend limit

Read orders from one Flight endpoint, keep only high-spending customers, and write results to another — all in SQL.

### Batch mode

```sql
-- 1. Source: bounded snapshot
CREATE TEMPORARY TABLE orders_in (
  o_custkey    BIGINT,
  o_totalprice DECIMAL(15, 2)
) WITH (
  'connector'              = 'flight-source',
  'flight_server.grpc_url' = 'grpc://localhost:4010',
  'flight_descriptor.path' = 'orders'
  -- source.boundedness defaults to BOUNDED
);

-- 2. Sink: different descriptor on the same (or another) server
CREATE TEMPORARY TABLE high_spenders_out (
  o_custkey   BIGINT,
  total_spend DECIMAL(15, 2)
) WITH (
  'connector'              = 'flight-sink',
  'flight_server.grpc_url' = 'grpc://localhost:4010',
  'flight_descriptor.path' = 'high_spenders',
  'sink.batch_size'        = '500'
);

-- 3. Aggregate and filter
INSERT INTO high_spenders_out
SELECT
  o_custkey,
  SUM(o_totalprice) AS total_spend
FROM orders_in
GROUP BY o_custkey
HAVING SUM(o_totalprice) > 10000.00;
```

### Streaming mode

On an unbounded stream, plain `GROUP BY … HAVING` emits retractions on every update — the append-only `FlightSink` cannot accept those. The idiomatic fix is a **tumbling-window aggregate**: each window is a bounded sub-problem, produces a single final result per key, and never retracts.

```sql
-- 1. Continuous unbounded source with event time
CREATE TEMPORARY TABLE orders_stream (
  o_custkey    BIGINT,
  o_totalprice DECIMAL(15, 2),
  order_time   TIMESTAMP(3),
  WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH (
  'connector'              = 'flight-source',
  'flight_server.grpc_url' = 'grpc://localhost:4010',
  'flight_descriptor.path' = 'orders',
  'source.boundedness'     = 'CONTINUOUS_UNBOUNDED'
);

-- 2. Sink: one row per (customer, window)
CREATE TEMPORARY TABLE high_spenders_out (
  window_start TIMESTAMP(3),
  window_end   TIMESTAMP(3),
  o_custkey    BIGINT,
  total_spend  DECIMAL(15, 2)
) WITH (
  'connector'              = 'flight-sink',
  'flight_server.grpc_url' = 'grpc://localhost:4010',
  'flight_descriptor.path' = 'high_spenders',
  'sink.batch_size'        = '500'
);

-- 3. Tumbling-window aggregate — emits once per window, no retractions
INSERT INTO high_spenders_out
SELECT
  TUMBLE_START(order_time, INTERVAL '1' MINUTE) AS window_start,
  TUMBLE_END  (order_time, INTERVAL '1' MINUTE) AS window_end,
  o_custkey,
  SUM(o_totalprice)                              AS total_spend
FROM orders_stream
GROUP BY
  TUMBLE(order_time, INTERVAL '1' MINUTE),
  o_custkey
HAVING SUM(o_totalprice) > 10000.00;
```

**Batch vs. streaming at a glance:**

|                      | Batch                 | Streaming                                   |
| -------------------- | --------------------- | ------------------------------------------- |
| `source.boundedness` | `BOUNDED` (default)   | `CONTINUOUS_UNBOUNDED`                      |
| Schema               | no time column needed | requires an event-time column + `WATERMARK` |
| Aggregation          | plain `GROUP BY`      | `TUMBLE(...)` window                        |
| Output               | one row per customer  | one row per customer **per window**         |
| Sink compatibility   | ✅ append-only        | ✅ append-only (windows never retract)      |

> **Latency:** results for a window are emitted only after the watermark passes `window_end`. Tune the watermark lag and window size to balance completeness against latency.

---

## Configuration options

### Source & sink (shared)

| Option                                      | Required | Default         | Description                                                                                                                  |
| ------------------------------------------- | -------- | --------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `flight_server.grpc_url`                    | ✅       | —               | gRPC URL of the Flight server, e.g. `grpc://localhost:4010` or `grpc+tls://host:443`                                         |
| `flight_server.tls_root_certs_b64`          |          | —               | Base64-encoded PEM root CA certificate(s)                                                                                    |
| `flight_server.cert_chain_b64`              |          | —               | Base64-encoded PEM client certificate chain (mTLS)                                                                           |
| `flight_server.private_key_b64`             |          | —               | Base64-encoded PEM client private key (mTLS)                                                                                 |
| `flight_server.override_hostname`           |          | —               | Override TLS SNI hostname                                                                                                    |
| `flight_server.disable_server_verification` |          | `false`         | Disable TLS server certificate verification                                                                                  |
| `flight_descriptor.path`                    |          | —               | Path-based flight descriptor, e.g. `'home'` or `'a;b;c'` (semicolon-separated)                                               |
| `flight_descriptor.command_b64`             |          | —               | Base64-encoded command bytes for a command descriptor                                                                        |
| `flight_descriptor.is_command`              |          | `false`         | Set to `true` when using `flight_descriptor.command_b64`                                                                     |
| `query.sql`                                 |          | —               | SQL query via Flight SQL (`FlightSqlClient.execute`). Mutually exclusive with `query.substrait.*` and `flight_descriptor.*`. |
| `query.substrait.b64`                       |          | —               | Base64-encoded Substrait `Plan` protobuf bytes. Mutually exclusive with `query.sql` and `query.substrait.json`.              |
| `query.substrait.json`                      |          | —               | Substrait `Plan` in Protobuf JSON format. Mutually exclusive with `query.sql` and `query.substrait.b64`.                     |
| `source.boundedness`                        |          | `BOUNDED`       | `BOUNDED` (batch) or `CONTINUOUS_UNBOUNDED` (streaming)                                                                      |

### Sink-only

| Option            | Required | Default | Description                                                           |
| ----------------- | -------- | ------- | --------------------------------------------------------------------- |
| `sink.batch_size` |          | `1000`  | Rows to buffer before issuing a `putNext()` call to the Flight server |

---

## Building and running tests

### Prerequisites

| Tool                                  | Version                                 |
| ------------------------------------- | --------------------------------------- |
| Java                                  | 21+                                     |
| Gradle (wrapper included)             | —                                       |
| [just](https://github.com/casey/just) | any recent                              |
| Arrow Flight server                   | listening on `localhost:4010` (default) |

### Build

```bash
./gradlew build
# or
just build
```

### Run the tests

Start your Flight server first (default: `localhost:4010`), then:

```bash
just test
```

Unit tests (no server required) always run. Integration tests skip gracefully when the server is unreachable.

```bash
# Unit tests only — no server needed
just test-unit

# Integration tests against the default endpoint (localhost:4010)
just test-local

# Integration tests against a custom endpoint
just test-remote myhost 8815
```

### Connecting to a different server

Server coordinates are resolved in priority order:

1. JVM system property: `-Dflight.test.host=myhost -Dflight.test.port=8815`
2. Environment variable: `FLIGHT_TEST_HOST=myhost FLIGHT_TEST_PORT=8815`
3. `src/test/resources/flight-test.properties` (defaults to `localhost:4010`)

A named profile overlays the base file:

```bash
# Activate with:
./gradlew test -Dflight.test.profile=prod
# (reads flight-test-prod.properties)
```

### Available `just` recipes

```
just --list

build       Compile main and test sources
jar         Build the JAR
test        Run all tests (skips server-dependent tests if no server is reachable)
test-unit   Run only unit tests (no server required)
test-local  Run all integration + system tests against localhost:4010 (DuckDB Flight SQL)
test-remote Run integration + system tests against a custom endpoint
check       Run Gradle check (compile + test)
clean       Clean build outputs
config      Show resolved Flight test config for the default profile
```

---

## Test layout

```
src/test/java/com/ibm/flexdata/flinkflight/
├── fv/                          # Functional verification (server required)
│   ├── FlightSourceConnectorTest   TPC-H table reachability, SQL aggregations, filter pushdown
│   ├── FlightSubstraitSourceTest   Substrait plan options (b64 + JSON) against DuckDB
│   ├── FlightPtfTest               flight_query PTF: aggregation, filtering, error propagation
│   ├── InProcessFlightSinkTest     FlightSink against an in-process server (no external server)
│   └── FlightSinkTest              FlightSink write via Table API and SQL
├── unit/                        # Pure unit tests (no server required)
│   ├── FlightQueryFunctionTest     Arrow→Flink schema conversion, URL parsing
│   └── SubstraitOptionTest         query.substrait.b64 / .json round-trips, mutual-exclusion validation
└── support/                     # Shared test infrastructure
    ├── FlightTestConfig            Endpoint resolution (sys-prop → env → properties file)
    ├── FlinkTestBase               Shared TableEnvironment setup
    └── RequiresFlightServer        JUnit 5 extension: skip when server unreachable
```

Integration tests are annotated with `@RequiresFlightServer` and skip automatically when the endpoint is unreachable. Each test class runs in its own forked JVM to prevent Arrow allocator state from leaking between classes.

### `fv/FlightSourceConnectorTest`

- **`testTableReachability`** — all 8 TPC-H tables return rows via `COUNT(*)`.
- **`testTpchAnalyticalQueries`** (parameterised, 10 queries) — aggregations and joins pushed down as `query.sql`.
- **`testServerSideFilterPushdown`** — `WHERE` clause in `query.sql` reduces row count before transmission.

### `fv/FlightSubstraitSourceTest`

- **`testSubstraitB64`** — Base64-encoded `Plan` bytes; reads `nation` table (25 rows), asserts row count.
- **`testSubstraitJson`** — Protobuf JSON `Plan`; reads same table, asserts identical results.

### `fv/FlightPtfTest`

- **`testPtfRowCount`** — PTF `COUNT(*)` returns expected row count.
- **`testPtfWithFlinkAggregation`** — PTF + Flink `GROUP BY` aggregation; asserts per-region revenue totals.
- **`testPtfWithServerSideFilter`** — `WHERE` in SQL arg; Flink sees only matching rows.
- **`testPtfInvalidQueryRaisesError`** — bad SQL argument surfaces as a runtime exception.

### `fv/FlightSinkTest`

- **`testFlightSink`** — Table API: writes rows to the sink via `TableDescriptor` + `executeInsert`.
- **`testFlightSinkSql`** — same sink write driven entirely through SQL DDL + `INSERT INTO … VALUES`.

### `unit/FlightQueryFunctionTest`

- **`testArrowSchemaToRowType_basicTypes`** — Arrow `Int32/Utf8/Float64/Bool` → Flink `INTEGER/VARCHAR/DOUBLE/BOOLEAN`.
- **`testConnectionParams_grpcUrl`** — URL parsing for `grpc://` scheme.
- **`testConnectionParams_grpcTlsUrl`** — URL parsing for `grpc+tls://` scheme sets `useTls=true`.
- **`testConnectionParams_defaultPort`** — missing port defaults to `8815`.

### `unit/SubstraitOptionTest`

- **`testSubstraitB64RoundTrip`** — builds a minimal `Plan` protobuf, encodes to Base64, decodes back; bytes identical.
- **`testSubstraitJsonRoundTrip`** — same plan via Protobuf JSON; serialised bytes identical to B64 path.
- **`testMutualExclusion`** — setting more than one query mode (`query.sql` + `query.substrait.b64`) throws `ValidationException`.
- **`testInvalidBase64Rejected`** — non-Base64 input throws `ValidationException`.
- **`testMalformedJsonRejected`** — malformed JSON throws `ValidationException`.

---

## Contributing

If you have any questions or issues, create a new [issue](https://github.com/IBM-Labs/flink-flight/issues/new).

Pull requests are very welcome. Make sure your patches are well tested. Ideally, create a topic branch for every separate change you make. For example:

1. Fork the repo
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Commit your changes (`git commit -s -am 'Added some feature'`)
4. Push to the branch (`git push origin my-new-feature`)
5. Create new Pull Request

This repository uses the [DCO bot](https://github.com/probot/dco). Sign off every commit (`git commit -s`). See [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`MAINTAINERS.md`](MAINTAINERS.md) for details.

## License

This project is licensed under the Apache License 2.0. See [`LICENSE`](LICENSE) for the full text.

All source files must include a copyright and license header. The SPDX header is preferred because it can be easily scanned. Use the comment syntax of the file type:

```text
#
# Copyright IBM Corp. {Year project was created} - {Current Year}
# SPDX-License-Identifier: Apache-2.0
#
```

Java, Rust and Gradle files use `//` instead of `#`. When the creation year and current year are the same, use a single year (for example `Copyright IBM Corp. 2026`).
