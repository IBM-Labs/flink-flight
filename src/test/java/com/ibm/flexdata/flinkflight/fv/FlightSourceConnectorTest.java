//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight.fv;

import com.ibm.flexdata.flinkflight.support.FlightTestConfig;
import com.ibm.flexdata.flinkflight.support.FlinkTestBase;
import com.ibm.flexdata.flinkflight.support.RequiresFlightServer;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FV tests for the {@code flight-source} Flink connector.
 *
 * <p>Uses DDL ({@code CREATE TABLE ... WITH ('connector'='flight-source', ...)}) to
 * declare tables backed by the DuckDB TPC-H Flight SQL server, then queries them
 * through Flink SQL. Covers:
 * <ul>
 *   <li>Table reachability — all 8 TPC-H tables return rows via {@code COUNT(*)}.</li>
 *   <li>Aggregations and joins — parameterised suite of 10 TPC-H analytical queries
 *       pushed down as {@code query.sql}.</li>
 *   <li>Server-side filter pushdown — WHERE clause in {@code query.sql} reduces row
 *       count before transmission to Flink.</li>
 * </ul>
 *
 * <p>All tests are skipped gracefully when the server is unreachable.
 */
@RequiresFlightServer
public class FlightSourceConnectorTest extends FlinkTestBase {

    private static final String GRPC_URL = FlightTestConfig.grpcUrl();

    private static final String LINEITEM_DDL =
            "l_orderkey BIGINT, l_partkey BIGINT, l_suppkey BIGINT,"
            + " l_linenumber INT, l_quantity DOUBLE, l_extendedprice DOUBLE,"
            + " l_discount DOUBLE, l_tax DOUBLE, l_returnflag VARCHAR,"
            + " l_linestatus VARCHAR, l_shipdate DATE, l_commitdate DATE,"
            + " l_receiptdate DATE, l_shipinstruct VARCHAR, l_shipmode VARCHAR,"
            + " l_comment VARCHAR";

    // -------------------------------------------------------------------------
    // Smoke test — all 8 TPC-H tables reachable via flight-source COUNT(*)
    // -------------------------------------------------------------------------

    @Test
    public void testAllTablesReachable() throws Exception {
        record TableDef(String table, String ddl) {}
        List<TableDef> tables = List.of(
                new TableDef("lineitem", LINEITEM_DDL),
                new TableDef("orders",
                        "o_orderkey BIGINT, o_custkey BIGINT, o_orderstatus VARCHAR,"
                        + " o_totalprice DOUBLE, o_orderdate DATE, o_orderpriority VARCHAR,"
                        + " o_clerk VARCHAR, o_shippriority INT, o_comment VARCHAR"),
                new TableDef("customer",
                        "c_custkey BIGINT, c_name VARCHAR, c_address VARCHAR,"
                        + " c_nationkey INT, c_phone VARCHAR, c_acctbal DOUBLE,"
                        + " c_mktsegment VARCHAR, c_comment VARCHAR"),
                new TableDef("part",
                        "p_partkey BIGINT, p_name VARCHAR, p_mfgr VARCHAR,"
                        + " p_brand VARCHAR, p_type VARCHAR, p_size INT,"
                        + " p_container VARCHAR, p_retailprice DOUBLE, p_comment VARCHAR"),
                new TableDef("supplier",
                        "s_suppkey BIGINT, s_name VARCHAR, s_address VARCHAR,"
                        + " s_nationkey INT, s_phone VARCHAR, s_acctbal DOUBLE,"
                        + " s_comment VARCHAR"),
                new TableDef("partsupp",
                        "ps_partkey BIGINT, ps_suppkey BIGINT, ps_availqty INT,"
                        + " ps_supplycost DOUBLE, ps_comment VARCHAR"),
                new TableDef("nation",
                        "n_nationkey INT, n_name VARCHAR, n_regionkey INT, n_comment VARCHAR"),
                new TableDef("region",
                        "r_regionkey INT, r_name VARCHAR, r_comment VARCHAR")
        );

        // Single TableEnvironment to avoid spawning 8 mini-clusters
        TableEnvironment tEnv = buildBatchEnv();

        for (TableDef td : tables) {
            // Push COUNT(*) to the server so no row data is transmitted
            tEnv.executeSql(
                    "CREATE TEMPORARY TABLE tpch_cnt_" + td.table() + " ("
                    + "  cnt BIGINT"
                    + ") WITH ("
                    + "  'connector'              = 'flight-source',"
                    + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                    + "  'query.sql'              = 'SELECT COUNT(*) AS cnt FROM " + td.table() + "',"
                    + "  'source.boundedness'     = 'BOUNDED'"
                    + ")"
            );

            List<Row> rows = collectAll(tEnv.executeSql("SELECT cnt FROM tpch_cnt_" + td.table()));
            assertFalse(rows.isEmpty(), td.table() + ": COUNT(*) returned no rows");
            long count = ((Number) rows.get(0).getField(0)).longValue();
            System.out.printf("  %-12s %d rows%n", td.table() + ":", count);
            assertFalse(count == 0, td.table() + ": table is empty — TPC-H data not loaded");
        }
    }

    // -------------------------------------------------------------------------
    // Parameterised TPC-H analytical queries
    // -------------------------------------------------------------------------

    /**
     * For each TPC-H query, registers a {@code flight-source} table with the SQL
     * pushed down as {@code query.sql}, runs {@code SELECT COUNT(*)}, and asserts
     * at least one result row is returned.
     */
    @ParameterizedTest(name = "[{index}] {0} — {1}")
    @MethodSource("tpchQueries")
    public void testTpchQuery(String id, String name, String ddlColumns, String tpchSql)
            throws Exception {

        System.out.println("Running " + id + ": " + name);

        TableEnvironment tEnv = buildBatchEnv();

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE tpch_result ("
                + ddlColumns
                + ") WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                + "  'query.sql'              = '" + tpchSql.replace("'", "''") + "',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")"
        );

        TableResult result = tEnv.executeSql("SELECT COUNT(*) AS cnt FROM tpch_result");
        List<Row> rows = collectAll(result);

        assertFalse(rows.isEmpty(), id + ": COUNT(*) returned no rows");
        long count = ((Number) rows.get(0).getField(0)).longValue();
        System.out.printf("  %s: %d rows%n", id, count);
        assertFalse(count == 0, id + ": expected at least one result row from DuckDB TPC-H data");
    }

    // -------------------------------------------------------------------------
    // Server-side filter pushdown
    // -------------------------------------------------------------------------

    /**
     * WHERE clause in {@code query.sql} is executed server-side: filtered
     * {@code lineitem} row count must be strictly less than the full table count.
     *
     * <p>COUNT(*) is pushed into {@code query.sql} so only a single scalar row
     * is transmitted per query, keeping the test fast and memory-safe.
     */
    @Test
    public void testServerSideFilterReducesRowCount() throws Exception {
        TableEnvironment tEnv = buildBatchEnv();

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE lineitem_mail_cnt (cnt BIGINT) WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                + "  'query.sql'              = 'SELECT COUNT(*) AS cnt FROM lineitem WHERE l_shipmode = ''MAIL''',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")"
        );

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE lineitem_all_cnt (cnt BIGINT) WITH ("
                + "  'connector'              = 'flight-source',"
                + "  'flight_server.grpc_url' = '" + GRPC_URL + "',"
                + "  'query.sql'              = 'SELECT COUNT(*) AS cnt FROM lineitem',"
                + "  'source.boundedness'     = 'BOUNDED'"
                + ")"
        );

        long mailCount = scalarLong(tEnv, "lineitem_mail_cnt");
        long allCount  = scalarLong(tEnv, "lineitem_all_cnt");

        System.out.printf("lineitem MAIL rows: %d  /  all rows: %d%n", mailCount, allCount);

        assertTrue(mailCount > 0,  "Expected MAIL rows from lineitem");
        assertTrue(allCount  > 0,  "Expected rows from full lineitem");
        assertTrue(mailCount < allCount,
                "Filtered count (" + mailCount + ") should be less than full count (" + allCount + ")");
    }

    // -------------------------------------------------------------------------
    // Query catalogue
    // -------------------------------------------------------------------------

    static Stream<Arguments> tpchQueries() {
        return Stream.of(

            Arguments.of(
                "tpch-duck-q01",
                "DuckDB Q1 - Lineitem Volume by Ship Mode",
                "l_shipmode VARCHAR, line_count BIGINT, gross_revenue DOUBLE,"
                + " total_discount DOUBLE, net_revenue DOUBLE",
                "SELECT l.l_shipmode, COUNT(*) AS line_count,"
                + " SUM(l.l_extendedprice) AS gross_revenue,"
                + " SUM(l.l_extendedprice * l.l_discount) AS total_discount,"
                + " SUM(l.l_extendedprice * (1 - l.l_discount)) AS net_revenue"
                + " FROM lineitem AS l"
                + " GROUP BY l.l_shipmode ORDER BY net_revenue DESC"
            ),

            Arguments.of(
                "tpch-duck-q02",
                "DuckDB Q2 - Order Totals by Year and Status",
                "order_year BIGINT, o_orderstatus VARCHAR, order_count BIGINT,"
                + " total_price DOUBLE, avg_price DOUBLE",
                "SELECT EXTRACT(YEAR FROM o_orderdate) AS order_year, o_orderstatus,"
                + " COUNT(*) AS order_count, SUM(o_totalprice) AS total_price,"
                + " AVG(o_totalprice) AS avg_price"
                + " FROM orders"
                + " GROUP BY EXTRACT(YEAR FROM o_orderdate), o_orderstatus"
                + " ORDER BY order_year, o_orderstatus"
            ),

            Arguments.of(
                "tpch-duck-q03",
                "DuckDB Q3 - Top 10 Customers by Spend",
                "c_custkey BIGINT, c_name VARCHAR, c_nationkey INT,"
                + " order_count BIGINT, total_spend DOUBLE, avg_order_value DOUBLE",
                "SELECT c.c_custkey, c.c_name, c.c_nationkey,"
                + " COUNT(o.o_orderkey) AS order_count,"
                + " SUM(o.o_totalprice) AS total_spend,"
                + " AVG(o.o_totalprice) AS avg_order_value"
                + " FROM customer AS c JOIN orders AS o ON c.c_custkey = o.o_custkey"
                + " GROUP BY c.c_custkey, c.c_name, c.c_nationkey"
                + " ORDER BY total_spend DESC"
            ),

            Arguments.of(
                "tpch-duck-q04",
                "DuckDB Q4 - Revenue by Nation and Year",
                "nation VARCHAR, order_year BIGINT, revenue DOUBLE",
                "SELECT n.n_name AS nation,"
                + " EXTRACT(YEAR FROM o.o_orderdate) AS order_year,"
                + " SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue"
                + " FROM customer AS c"
                + " JOIN orders AS o ON c.c_custkey = o.o_custkey"
                + " JOIN lineitem AS l ON o.o_orderkey = l.l_orderkey"
                + " JOIN nation AS n ON c.c_nationkey = n.n_nationkey"
                + " GROUP BY n.n_name, EXTRACT(YEAR FROM o.o_orderdate)"
                + " ORDER BY nation, order_year"
            ),

            Arguments.of(
                "tpch-duck-q05",
                "DuckDB Q5 - Part Revenue by Brand and Size Bucket",
                "p_brand VARCHAR, size_bucket VARCHAR, line_count BIGINT,"
                + " total_qty DOUBLE, net_revenue DOUBLE",
                "SELECT p.p_brand,"
                + " CASE WHEN p.p_size <= 5 THEN 'small'"
                + "      WHEN p.p_size <= 15 THEN 'medium'"
                + "      ELSE 'large' END AS size_bucket,"
                + " COUNT(*) AS line_count,"
                + " SUM(l.l_quantity) AS total_qty,"
                + " SUM(l.l_extendedprice * (1 - l.l_discount)) AS net_revenue"
                + " FROM lineitem AS l JOIN part AS p ON l.l_partkey = p.p_partkey"
                + " GROUP BY p.p_brand,"
                + "   CASE WHEN p.p_size <= 5 THEN 'small'"
                + "        WHEN p.p_size <= 15 THEN 'medium'"
                + "        ELSE 'large' END"
                + " ORDER BY net_revenue DESC"
            ),

            Arguments.of(
                "tpch-duck-q06",
                "DuckDB Q6 - Supplier Inventory Value by Nation and Region",
                "supplier_nation VARCHAR, region VARCHAR, supplier_count BIGINT,"
                + " total_avail_qty BIGINT, total_inventory_value DOUBLE",
                "SELECT n.n_name AS supplier_nation, r.r_name AS region,"
                + " COUNT(DISTINCT s.s_suppkey) AS supplier_count,"
                + " SUM(ps.ps_availqty) AS total_avail_qty,"
                + " SUM(ps.ps_supplycost * ps.ps_availqty) AS total_inventory_value"
                + " FROM supplier AS s"
                + " JOIN nation AS n ON s.s_nationkey = n.n_nationkey"
                + " JOIN region AS r ON n.n_regionkey = r.r_regionkey"
                + " JOIN partsupp AS ps ON s.s_suppkey = ps.ps_suppkey"
                + " GROUP BY n.n_name, r.r_name"
                + " ORDER BY total_inventory_value DESC"
            ),

            Arguments.of(
                "tpch-duck-q07",
                "DuckDB Q7 - CTE: Monthly Revenue by Ship Mode",
                "ship_year BIGINT, ship_month BIGINT, l_shipmode VARCHAR,"
                + " net_revenue DOUBLE, line_count BIGINT",
                "WITH monthly AS ("
                + "  SELECT EXTRACT(YEAR FROM l.l_shipdate) AS ship_year,"
                + "         EXTRACT(MONTH FROM l.l_shipdate) AS ship_month,"
                + "         l.l_shipmode,"
                + "         SUM(l.l_extendedprice * (1 - l.l_discount)) AS net_revenue,"
                + "         COUNT(*) AS line_count"
                + "  FROM lineitem AS l"
                + "  GROUP BY EXTRACT(YEAR FROM l.l_shipdate),"
                + "           EXTRACT(MONTH FROM l.l_shipdate), l.l_shipmode"
                + ")"
                + " SELECT ship_year, ship_month, l_shipmode, net_revenue, line_count"
                + " FROM monthly"
                + " ORDER BY l_shipmode, ship_year, ship_month"
            ),

            Arguments.of(
                "tpch-duck-q08",
                "DuckDB Q8 - Top 50 Customers by Spend per Nation",
                "nation VARCHAR, c_custkey BIGINT, c_name VARCHAR, total_spend DOUBLE",
                "WITH customer_spend AS ("
                + "  SELECT c.c_custkey, c.c_name, n.n_name AS nation,"
                + "         SUM(o.o_totalprice) AS total_spend"
                + "  FROM customer AS c"
                + "  JOIN orders AS o ON c.c_custkey = o.o_custkey"
                + "  JOIN nation AS n ON c.c_nationkey = n.n_nationkey"
                + "  GROUP BY c.c_custkey, c.c_name, n.n_name"
                + ")"
                + " SELECT nation, c_custkey, c_name, total_spend"
                + " FROM customer_spend"
                + " WHERE total_spend > 0"
                + " ORDER BY nation, total_spend DESC"
            ),

            Arguments.of(
                "tpch-duck-q09",
                "DuckDB Q9 - CTE Chain: Supplier Revenue Share within Region",
                "region VARCHAR, nation VARCHAR, supplier VARCHAR,"
                + " revenue DOUBLE, region_share_pct DOUBLE",
                "WITH supplier_rev AS ("
                + "  SELECT l.l_suppkey,"
                + "         SUM(l.l_extendedprice * (1 - l.l_discount)) AS revenue"
                + "  FROM lineitem AS l GROUP BY l.l_suppkey"
                + "),"
                + " region_rev AS ("
                + "  SELECT n.n_regionkey, SUM(sr.revenue) AS region_total"
                + "  FROM supplier_rev AS sr"
                + "  JOIN supplier AS s ON sr.l_suppkey = s.s_suppkey"
                + "  JOIN nation AS n ON s.s_nationkey = n.n_nationkey"
                + "  GROUP BY n.n_regionkey"
                + ")"
                + " SELECT r.r_name AS region, n.n_name AS nation, s.s_name AS supplier,"
                + "        sr.revenue,"
                + "        ROUND(100.0 * sr.revenue / rr.region_total, 4) AS region_share_pct"
                + " FROM supplier_rev AS sr"
                + " JOIN supplier AS s ON sr.l_suppkey = s.s_suppkey"
                + " JOIN nation AS n ON s.s_nationkey = n.n_nationkey"
                + " JOIN region AS r ON n.n_regionkey = r.r_regionkey"
                + " JOIN region_rev AS rr ON n.n_regionkey = rr.n_regionkey"
                + " ORDER BY r.r_name, region_share_pct DESC"
            ),

            Arguments.of(
                "tpch-duck-q10",
                "DuckDB Q10 - Complex: Late vs On-Time Delivery Revenue by Nation",
                "nation VARCHAR, region VARCHAR, delivery_flag VARCHAR,"
                + " lines BIGINT, revenue DOUBLE",
                "WITH delivery_status AS ("
                + "  SELECT l.l_orderkey, l.l_suppkey,"
                + "         l.l_extendedprice * (1 - l.l_discount) AS net_revenue,"
                + "         CASE WHEN l.l_receiptdate > l.l_commitdate THEN 'late'"
                + "              ELSE 'on_time' END AS delivery_flag"
                + "  FROM lineitem AS l"
                + "),"
                + " order_summary AS ("
                + "  SELECT ds.l_suppkey, ds.delivery_flag,"
                + "         COUNT(*) AS line_count,"
                + "         SUM(ds.net_revenue) AS total_revenue"
                + "  FROM delivery_status AS ds"
                + "  JOIN orders AS o ON ds.l_orderkey = o.o_orderkey"
                + "  GROUP BY ds.l_suppkey, ds.delivery_flag"
                + ")"
                + " SELECT n.n_name AS nation, r.r_name AS region, os.delivery_flag,"
                + "        SUM(os.line_count) AS lines, SUM(os.total_revenue) AS revenue"
                + " FROM order_summary AS os"
                + " JOIN supplier AS s ON os.l_suppkey = s.s_suppkey"
                + " JOIN nation AS n ON s.s_nationkey = n.n_nationkey"
                + " JOIN region AS r ON n.n_regionkey = r.r_regionkey"
                + " GROUP BY n.n_name, r.r_name, os.delivery_flag"
                + " ORDER BY r.r_name, n.n_name, os.delivery_flag"
            )
        );
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /** Reads the first field of the first row of {@code table} as a long. */
    private static long scalarLong(TableEnvironment tEnv, String table) throws Exception {
        List<Row> rows = collectAll(tEnv.executeSql("SELECT * FROM " + table));
        assertFalse(rows.isEmpty());
        return ((Number) rows.get(0).getField(0)).longValue();
    }
}
