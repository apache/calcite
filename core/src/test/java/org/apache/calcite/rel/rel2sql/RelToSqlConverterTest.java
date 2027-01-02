/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.calcite.rel.rel2sql;

import org.apache.calcite.DataContext;
import org.apache.calcite.config.Lex;
import org.apache.calcite.config.NullCollation;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelTraitDef;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelCollations;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelFieldCollation.Direction;
import org.apache.calcite.rel.RelFieldCollation.NullDirection;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.hint.HintPredicates;
import org.apache.calcite.rel.hint.HintStrategyTable;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalSort;
import org.apache.calcite.rel.rules.AggregateGroupingSetsToUnionRule;
import org.apache.calcite.rel.rules.AggregateJoinTransposeRule;
import org.apache.calcite.rel.rules.AggregateProjectMergeRule;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.rules.FilterCorrelateRule;
import org.apache.calcite.rel.rules.FilterJoinRule;
import org.apache.calcite.rel.rules.FullToLeftAndRightJoinRule;
import org.apache.calcite.rel.rules.JoinToCorrelateRule;
import org.apache.calcite.rel.rules.ProjectOverSumToSum0Rule;
import org.apache.calcite.rel.rules.ProjectToWindowRule;
import org.apache.calcite.rel.rules.PruneEmptyRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.runtime.FlatLists;
import org.apache.calcite.runtime.Hook;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlDialect.DatabaseProduct;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.SqlWriterConfig;
import org.apache.calcite.sql.dialect.AnsiSqlDialect;
import org.apache.calcite.sql.dialect.BigQuerySqlDialect;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.apache.calcite.sql.dialect.ClickHouseSqlDialect;
import org.apache.calcite.sql.dialect.DuckDBSqlDialect;
import org.apache.calcite.sql.dialect.HiveSqlDialect;
import org.apache.calcite.sql.dialect.JethroDataSqlDialect;
import org.apache.calcite.sql.dialect.MssqlSqlDialect;
import org.apache.calcite.sql.dialect.MysqlSqlDialect;
import org.apache.calcite.sql.dialect.OracleSqlDialect;
import org.apache.calcite.sql.dialect.PhoenixSqlDialect;
import org.apache.calcite.sql.dialect.PostgresqlSqlDialect;
import org.apache.calcite.sql.dialect.PrestoSqlDialect;
import org.apache.calcite.sql.dialect.SparkSqlDialect;
import org.apache.calcite.sql.dialect.SqliteSqlDialect;
import org.apache.calcite.sql.dialect.StarRocksSqlDialect;
import org.apache.calcite.sql.fun.SqlBetweenOperator;
import org.apache.calcite.sql.fun.SqlLibrary;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlConformance;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql2rel.SqlRexConvertlet;
import org.apache.calcite.sql2rel.SqlRexConvertletTable;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;
import org.apache.calcite.test.CalciteAssert;
import org.apache.calcite.test.JdbcTest;
import org.apache.calcite.test.MockSqlOperatorTable;
import org.apache.calcite.test.RelBuilderTest;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.Programs;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RuleSet;
import org.apache.calcite.tools.RuleSets;
import org.apache.calcite.util.ConversionUtil;
import org.apache.calcite.util.Holder;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.TestUtil;
import org.apache.calcite.util.Util;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.opentest4j.TestAbortedException;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.apache.calcite.test.Matchers.isLinux;

import static org.hamcrest.CoreMatchers.hasItem;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.hasToString;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.util.Objects.requireNonNull;

/**
 * Tests for {@link RelToSqlConverter}.
 */
class RelToSqlConverterTest {

  Sql fixture() {
    return new Sql(CalciteAssert.SchemaSpec.JDBC_FOODMART, "?",
        CalciteSqlDialect.DEFAULT, SqlParser.Config.DEFAULT, ImmutableSet.of(),
        UnaryOperator.identity(), null, ImmutableList.of(), StandardConvertletTable.INSTANCE);
  }

  /** Initiates a test case with a given SQL query. */
  private Sql sql(String sql) {
    return fixture().withSql(sql);
  }

  private void assertPostgresqlSqlValid(String sql) {
    try {
      final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
      final SchemaPlus defaultSchema =
          CalciteAssert.addSchema(rootSchema, CalciteAssert.SchemaSpec.JDBC_FOODMART);
      final Planner planner =
          getPlanner(null,
              PostgresqlSqlDialect.DEFAULT.configureParser(SqlParser.config()),
              defaultSchema,
              SqlToRelConverter.config().withTrimUnusedFields(false),
              ImmutableSet.of(),
              DatabaseProduct.POSTGRESQL.getDialect().getTypeSystem(),
              StandardConvertletTable.INSTANCE);
      final SqlNode parsed = planner.parse(sql);
      planner.validate(parsed);
    } catch (Exception e) {
      throw TestUtil.rethrow(e);
    }
  }

  private static RuleSet semiJoinRules() {
    return RuleSets.ofList(CoreRules.PROJECT_SUB_QUERY_TO_MARK_CORRELATE,
        CoreRules.FILTER_SUB_QUERY_TO_MARK_CORRELATE,
        CoreRules.MARK_TO_SEMI_OR_ANTI_JOIN_RULE,
        CoreRules.PROJECT_TO_SEMI_JOIN);
  }

  private String postgresqlDistinctJoinSql(String select, String joinType,
      String condition) {
    final String query = "WITH product_keys AS (\n"
        + "  SELECT p.\"product_id\",\n"
        + "         (SELECT MAX(p3.\"product_id\")\n"
        + "          FROM \"foodmart\".\"product\" p3\n"
        + "          WHERE p3.\"product_id\" = p.\"product_id\") AS \"mx\"\n"
        + "  FROM \"foodmart\".\"product\" p\n"
        + ")\n"
        + "SELECT DISTINCT " + select + "\n"
        + "FROM product_keys pk\n"
        + joinType + " JOIN \"foodmart\".\"product\" p2 " + condition + "\n"
        + "WHERE pk.\"product_id\" IN (\n"
        + "  SELECT p4.\"product_id\"\n"
        + "  FROM \"foodmart\".\"product\" p4\n"
        + ")";
    return sql(query).withPostgresql().optimize(semiJoinRules(), null).exec();
  }

  /** Initiates a test case with a given {@link RelNode} supplier. */
  private Sql relFn(Function<RelBuilder, RelNode> relFn) {
    return fixture()
        .schema(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL)
        .relFn(relFn);
  }

  private static Planner getPlanner(List<RelTraitDef> traitDefs,
      SqlParser.Config parserConfig, SchemaPlus schema,
      SqlToRelConverter.Config sqlToRelConf, Collection<SqlLibrary> librarySet,
      RelDataTypeSystem typeSystem, SqlRexConvertletTable convertletTable, Program... programs) {
    final FrameworkConfig config = Frameworks.newConfigBuilder()
        .parserConfig(parserConfig)
        .defaultSchema(schema)
        .traitDefs(traitDefs)
        .sqlToRelConverterConfig(sqlToRelConf)
        .convertletTable(convertletTable)
        .programs(programs)
        .operatorTable(MockSqlOperatorTable.standard()
            .plus(librarySet)
            .extend())
        .typeSystem(typeSystem)
        .build();
    return Frameworks.getPlanner(config);
  }

  private static JethroDataSqlDialect jethroDataSqlDialect() {
    SqlDialect.Context dummyContext = SqlDialect.EMPTY_CONTEXT
        .withDatabaseProduct(DatabaseProduct.JETHRO)
        .withDatabaseMajorVersion(1)
        .withDatabaseMinorVersion(0)
        .withDatabaseVersion("1.0")
        .withIdentifierQuoteString("\"")
        .withNullCollation(NullCollation.HIGH)
        .withJethroInfo(JethroDataSqlDialect.JethroInfo.EMPTY);
    return new JethroDataSqlDialect(dummyContext);
  }

  private static MysqlSqlDialect mySqlDialect(NullCollation nullCollation) {
    return new MysqlSqlDialect(MysqlSqlDialect.DEFAULT_CONTEXT
        .withNullCollation(nullCollation));
  }

  /** Returns a collection of common dialects, and the database products they
   * represent. */
  private static Map<SqlDialect, DatabaseProduct> dialects() {
    return ImmutableMap.<SqlDialect, DatabaseProduct>builder()
        .put(DatabaseProduct.BIG_QUERY.getDialect(), DatabaseProduct.BIG_QUERY)
        .put(DatabaseProduct.CALCITE.getDialect(), DatabaseProduct.CALCITE)
        .put(DatabaseProduct.DB2.getDialect(), DatabaseProduct.DB2)
        .put(DatabaseProduct.DORIS.getDialect(), DatabaseProduct.DORIS)
        .put(DatabaseProduct.EXASOL.getDialect(), DatabaseProduct.EXASOL)
        .put(DatabaseProduct.HIVE.getDialect(), DatabaseProduct.HIVE)
        .put(jethroDataSqlDialect(), DatabaseProduct.JETHRO)
        .put(DatabaseProduct.MSSQL.getDialect(), DatabaseProduct.MSSQL)
        .put(DatabaseProduct.MYSQL.getDialect(), DatabaseProduct.MYSQL)
        .put(mySqlDialect(NullCollation.HIGH), DatabaseProduct.MYSQL)
        .put(DatabaseProduct.ORACLE.getDialect(), DatabaseProduct.ORACLE)
        .put(DatabaseProduct.POSTGRESQL.getDialect(), DatabaseProduct.POSTGRESQL)
        .put(DatabaseProduct.PRESTO.getDialect(), DatabaseProduct.PRESTO)
        .put(DatabaseProduct.STARROCKS.getDialect(), DatabaseProduct.STARROCKS)
        .put(DatabaseProduct.TRINO.getDialect(), DatabaseProduct.TRINO)
        .build();
  }

  /** Creates a RelBuilder. */
  private static RelBuilder relBuilder() {
    return RelBuilder.create(RelBuilderTest.config().build());
  }

  /** Converts a relational expression to SQL. */
  private String toSql(RelNode root) {
    return toSql(root, DatabaseProduct.CALCITE.getDialect());
  }

  /** Converts a relational expression to SQL in a given dialect. */
  private static String toSql(RelNode root, SqlDialect dialect) {
    return toSql(root, dialect, c ->
        c.withAlwaysUseParentheses(false)
            .withSelectListItemsOnSeparateLines(false)
            .withUpdateSetListNewline(false)
            .withIndentation(0));
  }

  /** Converts a relational expression to SQL in a given dialect
   * and with a particular writer configuration. */
  private static String toSql(RelNode root, SqlDialect dialect,
      UnaryOperator<SqlWriterConfig> transform) {
    final RelToSqlConverter converter = new RelToSqlConverter(dialect);
    final SqlNode sqlNode = converter.visitRoot(root).asStatement();
    return sqlNode.toSqlString(c -> transform.apply(c.withDialect(dialect)))
        .getSql();
  }

  /** Converts a relational expression to SQL in a given dialect, wrapping
   * literals whose type is not implied by their SQL text in CASTs. */
  private static String toSqlPreservingLiteralTypes(RelNode root, SqlDialect dialect) {
    final RelToSqlConverter converter = new RelToSqlConverter(dialect, true);
    final SqlNode sqlNode = converter.visitRoot(root).asStatement();
    return sqlNode.toSqlString(c ->
        c.withDialect(dialect)
            .withAlwaysUseParentheses(false)
            .withSelectListItemsOnSeparateLines(false)
            .withUpdateSetListNewline(false)
            .withIndentation(0)).getSql();
  }

  /**
   * Test for <a href="https://issues.apache.org/jira/browse/CALCITE-5988">[CALCITE-5988]</a>
   * SqlImplementor.toSql cannot emit VARBINARY literals.
   */
  @Test void testBinaryLiteral() {
    String query = "SELECT x'ABCD'";
    String expected = "SELECT X'ABCD'";
    // We use Mysql here because using the default Calcite dialect
    // the expected string is a bit too verbose:
    // "SELECT *\nFROM (VALUES (X'ABCD')) AS \"t\" (\"EXPR$0\")"
    sql(query).withMysql().ok(expected);
    sql("SELECT cast(null as binary)").withMysql().ok("SELECT NULL");
  }

  @Test void testFloatingPointLiteral() {
    String query = "SELECT CAST(0.1E0 AS DOUBLE), CAST(0.1E0 AS REAL), CAST(0.1E0 AS DOUBLE)";
    String expected = "SELECT 1E-1, 1E-1, 1E-1";
    sql(query).withMysql().ok(expected);
  }

  /** Creates a relational expression that projects literals of many types. */
  private static RelNode projectOfLiterals() {
    final RelBuilder b = relBuilder();
    final RelDataTypeFactory typeFactory = b.getTypeFactory();
    final RexBuilder rexBuilder = b.getRexBuilder();
    return b
        .scan("EMP")
        .project(
            rexBuilder.makeLiteral(1,
                typeFactory.createSqlType(SqlTypeName.TINYINT)),
            rexBuilder.makeLiteral(1,
                typeFactory.createSqlType(SqlTypeName.SMALLINT)),
            rexBuilder.makeLiteral(1,
                typeFactory.createSqlType(SqlTypeName.INTEGER)),
            rexBuilder.makeLiteral(1,
                typeFactory.createSqlType(SqlTypeName.BIGINT)),
            rexBuilder.makeLiteral(new BigDecimal("1.50"),
                typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2)),
            rexBuilder.makeLiteral(0.5,
                typeFactory.createSqlType(SqlTypeName.REAL)),
            rexBuilder.makeLiteral(0.5,
                typeFactory.createSqlType(SqlTypeName.DOUBLE)),
            // makeCast folds the cast into a literal with type VARCHAR(10)
            rexBuilder.makeCast(
                typeFactory.createSqlType(SqlTypeName.VARCHAR, 10),
                rexBuilder.makeLiteral("abc")),
            rexBuilder.makeLiteral("abc",
                typeFactory.createSqlType(SqlTypeName.CHAR, 3)),
            rexBuilder.makeNullLiteral(
                typeFactory.createSqlType(SqlTypeName.INTEGER)),
            b.literal(true))
        .build();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5987">[CALCITE-5987]
   * SqlImplementor loses type information for literals</a>.  */
  @Test void testPreserveLiteralTypes() {
    final RelNode root = projectOfLiterals();
    final SqlDialect dialect = DatabaseProduct.CALCITE.getDialect();
    // Without the option, every literal except the NULL loses its type;
    // visit(Project) casts NULL literals regardless of the option
    final String expected = "SELECT 1 AS \"$f0\", 1 AS \"$f1\", 1 AS \"$f2\","
        + " 1 AS \"$f3\", 1.50 AS \"$f4\", 5E-1 AS \"$f5\", 5E-1 AS \"$f6\","
        + " 'abc' AS \"$f7\", 'abc' AS \"$f8\", CAST(NULL AS INTEGER) AS \"$f9\","
        + " TRUE AS \"$f10\"\n"
        + "FROM \"scott\".\"EMP\"";
    assertThat(toSql(root, dialect), isLinux(expected));
    // With the option, literals whose SQL text parses to a different type
    // use a cast
    final String expectedPreserved = "SELECT"
        + " CAST(1 AS TINYINT) AS \"$f0\","
        + " CAST(1 AS SMALLINT) AS \"$f1\","
        + " 1 AS \"$f2\","
        + " CAST(1 AS BIGINT) AS \"$f3\","
        + " CAST(1.50 AS DECIMAL(10, 2)) AS \"$f4\","
        + " CAST(5E-1 AS REAL) AS \"$f5\","
        + " 5E-1 AS \"$f6\","
        + " CAST('abc' AS VARCHAR(10) CHARACTER SET \"ISO-8859-1\") AS \"$f7\","
        + " 'abc' AS \"$f8\","
        + " CAST(NULL AS INTEGER) AS \"$f9\","
        + " TRUE AS \"$f10\"\n"
        + "FROM \"scott\".\"EMP\"";
    assertThat(toSqlPreservingLiteralTypes(root, dialect),
        isLinux(expectedPreserved));
  }

  /** As {@link #testPreserveLiteralTypes()}, but for literals in a VALUES
   * clause. */
  @Test void testPreserveLiteralTypesValues() {
    final RelBuilder b = relBuilder();
    final RelDataTypeFactory typeFactory = b.getTypeFactory();
    final RexBuilder rexBuilder = b.getRexBuilder();
    final RelDataType tinyint = typeFactory.createSqlType(SqlTypeName.TINYINT);
    final RelDataType varchar5 =
        typeFactory.createSqlType(SqlTypeName.VARCHAR, 5);
    final RelDataType rowType = typeFactory.builder()
        .add("a", tinyint)
        .add("b", varchar5)
        .build();
    final RelNode root = b
        .values(
            ImmutableList.of(
                ImmutableList.of(rexBuilder.makeLiteral(1, tinyint),
                    (RexLiteral) rexBuilder.makeCast(varchar5,
                        rexBuilder.makeLiteral("x"))),
                ImmutableList.of(rexBuilder.makeLiteral(2, tinyint),
                    (RexLiteral) rexBuilder.makeCast(varchar5,
                        rexBuilder.makeLiteral("y")))),
            rowType)
        .build();
    final SqlDialect dialect = DatabaseProduct.CALCITE.getDialect();
    final String expectedPreserved = "SELECT *\n"
        + "FROM (VALUES"
        + " (CAST(1 AS TINYINT),"
        + " CAST('x' AS VARCHAR(5) CHARACTER SET \"ISO-8859-1\")),\n"
        + "(CAST(2 AS TINYINT),"
        + " CAST('y' AS VARCHAR(5) CHARACTER SET \"ISO-8859-1\")))"
        + " AS \"t\" (\"a\", \"b\")";
    assertThat(toSqlPreservingLiteralTypes(root, dialect),
        isLinux(expectedPreserved));
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7731">[CALCITE-7731]
   * Bound plain-notation expansion of DECIMAL literals to prevent parse-time
   * OutOfMemoryError</a>. A DECIMAL literal whose plain-notation expansion would
   * exceed the configured bound must not be converted to SQL text. */
  @Test void testDecimalLiteralPlainNotationBoundInRelToSql() {
    final RelBuilder b = relBuilder();
    final RexBuilder rexBuilder = b.getRexBuilder();
    // A literal with 20,000 digits comfortably exceeds the default 10,000
    // digit bound, without requiring a multi-gigabyte allocation to build.
    final BigDecimal outOfBound = new BigDecimal(BigInteger.TEN.pow(20_000));
    final RelNode root = b
        .scan("EMP")
        .project(rexBuilder.makeExactLiteral(outOfBound))
        .build();
    final SqlDialect dialect = DatabaseProduct.CALCITE.getDialect();
    final IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> toSql(root, dialect));
    assertThat(e.getMessage(),
        containsString("exceeds the configured plain-notation bound"));
  }

  /** Parses a SQL query and converts it to a relational expression. */
  private static RelNode sqlToRel(String sql, SchemaPlus defaultSchema,
      SqlParser.Config parserConfig, Set<SqlLibrary> librarySet,
      SqlToRelConverter.Config config, SqlDialect dialect,
      SqlRexConvertletTable convertletTable) throws Exception {
    final Planner planner =
        getPlanner(null, parserConfig, defaultSchema, config, librarySet,
            dialect.getTypeSystem(), convertletTable);
    final SqlNode parse = planner.parse(sql);
    final SqlNode validate = planner.validate(parse);
    return planner.rel(validate).project();
  }

  /** As {@link #testPreserveLiteralTypes()}, but the type of a FETCH or
   * OFFSET literal carries no information, so those literals are never
   * cast, whatever their type. */
  @Test void testPreserveLiteralTypesFetchOffset() {
    final RelBuilder b = relBuilder();
    final RelDataTypeFactory typeFactory = b.getTypeFactory();
    final RexBuilder rexBuilder = b.getRexBuilder();
    final RelDataType bigint = typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RelNode root =
        LogicalSort.create(b.scan("EMP").build(), RelCollations.EMPTY,
            rexBuilder.makeLiteral(2, bigint),
            rexBuilder.makeLiteral(3, bigint));
    final SqlDialect dialect = DatabaseProduct.CALCITE.getDialect();
    final String expectedPreserved = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "OFFSET 2 ROWS\n"
        + "FETCH NEXT 3 ROWS ONLY";
    assertThat(toSqlPreservingLiteralTypes(root, dialect),
        isLinux(expectedPreserved));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2152">[CALCITE-2152]
   * SQL parser unable to parse SQL with nested joins produced by RelToSqlConverter</a>. */
  @Test public void testNestedJoin() {
    final String query = "select *\n"
        + "from \"sales_fact_1997\"\n"
        + "inner join (select * from \"customer\"\n"
        + "inner join \"employee\" on (\"customer\".\"city\" = \"employee\".\"store_id\") ) AS \"customer_employee\"\n"
        + "on (\"sales_fact_1997\".\"store_id\" = \"customer_employee\".\"city\")";
    String expected = "SELECT \"sales_fact_1997\".\"product_id\", \"sales_fact_1997\".\"time_id\","
        + " \"sales_fact_1997\".\"customer_id\", \"sales_fact_1997\".\"promotion_id\","
        + " \"sales_fact_1997\".\"store_id\", \"sales_fact_1997\".\"store_sales\","
        + " \"sales_fact_1997\".\"store_cost\", \"sales_fact_1997\".\"unit_sales\","
        + " \"t0\".\"customer_id\" AS \"customer_id0\", \"t0\".\"account_num\", \"t0\".\"lname\","
        + " \"t0\".\"fname\", \"t0\".\"mi\", \"t0\".\"address1\", \"t0\".\"address2\","
        + " \"t0\".\"address3\", \"t0\".\"address4\", \"t0\".\"city\", \"t0\".\"state_province\","
        + " \"t0\".\"postal_code\", \"t0\".\"country\", \"t0\".\"customer_region_id\","
        + " \"t0\".\"phone1\", \"t0\".\"phone2\", \"t0\".\"birthdate\", \"t0\".\"marital_status\","
        + " \"t0\".\"yearly_income\", \"t0\".\"gender\", \"t0\".\"total_children\","
        + " \"t0\".\"num_children_at_home\", \"t0\".\"education\", \"t0\".\"date_accnt_opened\","
        + " \"t0\".\"member_card\", \"t0\".\"occupation\", \"t0\".\"houseowner\","
        + " \"t0\".\"num_cars_owned\", \"t0\".\"fullname\", \"t0\".\"employee_id\","
        + " \"t0\".\"full_name\", \"t0\".\"first_name\", \"t0\".\"last_name\","
        + " \"t0\".\"position_id\", \"t0\".\"position_title\", \"t0\".\"store_id\" AS \"store_id0\","
        + " \"t0\".\"department_id\", \"t0\".\"birth_date\", \"t0\".\"hire_date\","
        + " \"t0\".\"end_date\", \"t0\".\"salary\", \"t0\".\"supervisor_id\","
        + " \"t0\".\"education_level\", \"t0\".\"marital_status0\", \"t0\".\"gender0\","
        + " \"t0\".\"management_role\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "INNER JOIN (SELECT \"t\".\"customer_id\", \"t\".\"account_num\", \"t\".\"lname\","
        + " \"t\".\"fname\", \"t\".\"mi\", \"t\".\"address1\", \"t\".\"address2\","
        + " \"t\".\"address3\", \"t\".\"address4\", \"t\".\"city\", \"t\".\"state_province\","
        + " \"t\".\"postal_code\", \"t\".\"country\", \"t\".\"customer_region_id\","
        + " \"t\".\"phone1\", \"t\".\"phone2\", \"t\".\"birthdate\", \"t\".\"marital_status\","
        + " \"t\".\"yearly_income\", \"t\".\"gender\", \"t\".\"total_children\","
        + " \"t\".\"num_children_at_home\", \"t\".\"education\", \"t\".\"date_accnt_opened\","
        + " \"t\".\"member_card\", \"t\".\"occupation\", \"t\".\"houseowner\","
        + " \"t\".\"num_cars_owned\", \"t\".\"fullname\", \"employee\".\"employee_id\","
        + " \"employee\".\"full_name\", \"employee\".\"first_name\", \"employee\".\"last_name\","
        + " \"employee\".\"position_id\", \"employee\".\"position_title\", \"employee\".\"store_id\","
        + " \"employee\".\"department_id\", \"employee\".\"birth_date\", \"employee\".\"hire_date\","
        + " \"employee\".\"end_date\", \"employee\".\"salary\", \"employee\".\"supervisor_id\","
        + " \"employee\".\"education_level\", \"employee\".\"marital_status\" AS \"marital_status0\","
        + " \"employee\".\"gender\" AS \"gender0\", \"employee\".\"management_role\","
        + " CAST(\"t\".\"city\" AS INTEGER) AS \"city0\"\n"
        + "FROM (SELECT \"customer_id\","
        + " \"account_num\", \"lname\", \"fname\", \"mi\", \"address1\", \"address2\","
        + " \"address3\", \"address4\", \"city\", \"state_province\", \"postal_code\","
        + " \"country\", \"customer_region_id\", \"phone1\", \"phone2\", \"birthdate\","
        + " \"marital_status\", \"yearly_income\", \"gender\", \"total_children\","
        + " \"num_children_at_home\", \"education\", \"date_accnt_opened\", \"member_card\","
        + " \"occupation\", \"houseowner\", \"num_cars_owned\", \"fullname\","
        + " CAST(\"city\" AS INTEGER) AS \"city0\"\n"
        + "FROM \"foodmart\".\"customer\") AS \"t\"\n"
        + "INNER JOIN \"foodmart\".\"employee\" ON \"t\".\"city0\" = \"employee\".\"store_id\") AS \"t0\""
        + " ON \"sales_fact_1997\".\"store_id\" = \"t0\".\"city0\"";
    sql(query).ok(expected);
  }

  /**
   * Test for <a href="https://issues.apache.org/jira/browse/CALCITE-4723">[CALCITE-4723]</a>
   * Check whether JDBC adapter generates "GROUP BY ()" against Oracle, DB2, MSSQL.
   */
  @Test void testGroupByNothing() {
    String query = "select avg(\"salary\") from \"employee\" group by ()";
    final String expected = "SELECT AVG(\"salary\")\n"
        + "FROM \"foodmart\".\"employee\"";
    final String expectedDb2 = "SELECT AVG(employee.salary)\n"
        + "FROM foodmart.employee AS employee";
    final String expectedOracle = "SELECT AVG(\"salary\")\n"
        + "FROM \"foodmart\".\"employee\"";
    final String expectedMssql = "SELECT AVG([salary])\n"
        + "FROM [foodmart].[employee]";
    sql(query)
        .ok(expected)
        .withDb2().ok(expectedDb2)
        .withOracle().ok(expectedOracle)
        .withMssql().ok(expectedMssql);
  }

  @Test void testAggregateWithoutGroupBy() {
    String query = "select avg(\"salary\") from \"employee\"";
    final String expected = "SELECT AVG(\"salary\")\n"
        + "FROM \"foodmart\".\"employee\"";
    final String expectedDb2 = "SELECT AVG(employee.salary)\n"
        + "FROM foodmart.employee AS employee";
    final String expectedOracle = "SELECT AVG(\"salary\")\n"
        + "FROM \"foodmart\".\"employee\"";
    final String expectedMssql = "SELECT AVG([salary])\n"
        + "FROM [foodmart].[employee]";
    sql(query)
        .ok(expected)
        .withDb2().ok(expectedDb2)
        .withOracle().ok(expectedOracle)
        .withMssql().ok(expectedMssql);
  }

  @Test void testGroupByBooleanLiteral() {
    String query = "select avg(\"salary\") from \"employee\" group by true";
    String expectedRedshift = "SELECT AVG(\"employee\".\"salary\")\n"
        + "FROM \"foodmart\".\"employee\",\n"
        + "(SELECT TRUE AS \"$f0\") AS \"t\"\nGROUP BY \"t\".\"$f0\"";
    String expectedInformix = "SELECT AVG(employee.salary)\nFROM foodmart.employee,"
        + "\n(SELECT TRUE AS $f0) AS t\nGROUP BY t.$f0";
    String expectedMssql = "SELECT AVG([employee].[salary])\n"
        + "FROM [foodmart].[employee],\n"
        + "(VALUES (1)) AS [t] ([$f0])\nGROUP BY [t].[$f0]";
    sql(query)
        .withRedshift().ok(expectedRedshift)
        .withInformix().ok(expectedInformix)
        .withMssql().ok(expectedMssql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7679">[CALCITE-7679]
   * RelToSqlConverter generates GROUP BY literals for dialects that do not
   * support them when the constant is hidden by nested Projects</a>. */
  @Test void testGroupByLiteralWithNestedProjects() {
    final String query = "SELECT \"id\"\n"
        + "FROM (\n"
        + "  SELECT \"id\"\n"
        + "  FROM (\n"
        + "    SELECT NULL AS \"id\"\n"
        + "    FROM \"employee\"\n"
        + "  ) AS \"t1\"\n"
        + ") AS \"t2\"\n"
        + "GROUP BY \"id\"";
    final String expectedPostgresql = "SELECT \"id\"\n"
        + "FROM (SELECT NULL AS \"id\"\n"
        + "FROM \"foodmart\".\"employee\") AS \"t0\"\n"
        + "GROUP BY \"id\"";
    sql(query)
        // Disable RelBuilder's eager Project merging to retain the nested
        // Projects that reproduce the constant GROUP BY conversion issue.
        .withConfig(c -> c.withRelBuilderConfigTransform(b -> b.withBloat(-1)))
        .withPostgresql().ok(expectedPostgresql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7679">[CALCITE-7679]
   * RelToSqlConverter generates GROUP BY literals for dialects that do not
   * support them when the constant is hidden by nested Projects</a>. */
  @Test void testGroupByLiteralWithReorderedNestedProjects() {
    final String query = "SELECT \"id\", \"employee_id\"\n"
        + "FROM (\n"
        + "  SELECT \"id\", \"employee_id\"\n"
        + "  FROM (\n"
        + "    SELECT \"employee_id\", NULL AS \"id\"\n"
        + "    FROM \"employee\"\n"
        + "  ) AS \"t1\"\n"
        + ") AS \"t2\"\n"
        + "GROUP BY \"id\", \"employee_id\"";
    final String expectedPostgresql = "SELECT \"id\", \"employee_id\"\n"
        + "FROM (SELECT NULL AS \"id\", \"employee_id\"\n"
        + "FROM \"foodmart\".\"employee\") AS \"t0\"\n"
        + "GROUP BY \"id\", \"employee_id\"";
    sql(query)
        // Disable RelBuilder's eager Project merging to retain the nested
        // Projects that reproduce the constant GROUP BY conversion issue.
        .withConfig(c -> c.withRelBuilderConfigTransform(b -> b.withBloat(-1)))
        .withPostgresql().ok(expectedPostgresql);
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-6910">[CALCITE-6910]
   * RelToSql does not handle ASOF joins</a>. */
  @Test void testAsofJoin() {
    final String sql = "select \"employee\".\"full_name\" from \"employee\" asof join \"product\"\n"
        + "match_condition \"employee\".\"department_id\" <= \"product\".\"product_id\"\n"
        + "on \"employee\".\"salary\" = \"product\".\"gross_weight\"";
    final String expected = "SELECT \"t\".\"full_name\"\nFROM "
        + "(SELECT \"employee_id\", \"full_name\", \"first_name\", \"last_name\", \"position_id\", "
        + "\"position_title\", \"store_id\", \"department_id\", \"birth_date\", \"hire_date\", "
        + "\"end_date\", \"salary\", \"supervisor_id\", \"education_level\", \"marital_status\", "
        + "\"gender\", \"management_role\", CAST(\"salary\" AS DOUBLE) AS \"salary0\"\n"
        + "FROM \"foodmart\".\"employee\") AS \"t\"\nASOF JOIN \"foodmart\".\"product\" "
        + "MATCH_CONDITION \"t\".\"department_id\" <= \"product\".\"product_id\" ON "
        + "\"t\".\"salary0\" = \"product\".\"gross_weight\"";
    sql(sql).ok(expected);
  }

  @Test void testGroupByDateLiteral() {
    String query = "select avg(\"salary\") from \"employee\" group by DATE '2022-01-01'";
    String expectedRedshift = "SELECT AVG(\"employee\".\"salary\")\n"
        + "FROM \"foodmart\".\"employee\",\n"
        + "(SELECT DATE '2022-01-01' AS \"$f0\") AS \"t\"\nGROUP BY \"t\".\"$f0\"";
    String expectedInformix = "SELECT AVG(employee.salary)\nFROM foodmart.employee,"
        + "\n(SELECT DATE '2022-01-01' AS $f0) AS t\nGROUP BY t.$f0";
    String expectedMssql = "SELECT AVG([employee].[salary])\n"
        + "FROM [foodmart].[employee],\n"
        + "(VALUES ('2022-01-01')) AS [t] ([$f0])\nGROUP BY [t].[$f0]";
    sql(query)
        .withRedshift().ok(expectedRedshift)
        .withInformix().ok(expectedInformix)
        .withMssql().ok(expectedMssql);
  }

  @Test void testSimpleSelectStarFromProductTable() {
    String query = "select * from \"product\"";
    String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4901">[CALCITE-4901]
   * JDBC adapter incorrectly adds ORDER BY columns to the SELECT list</a>. */
  @Test void testOrderByNotInSelectList() {
    // Before 4901 was fixed, the generated query would have "product_id" in its
    // SELECT clause.
    String query = "select count(1) as c\n"
        + "from \"foodmart\".\"product\"\n"
        + "group by \"product_id\"\n"
        + "order by \"product_id\" desc";
    final String expected = "SELECT COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_id\"\n"
        + "ORDER BY \"product_id\" DESC";
    sql(query).ok(expected);
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-6006">[CALCITE-6006]</a>
   * RelToSqlConverter loses charset information. */
  @Test void testCharset() {
    sql("select _UTF8'\u4F60\u597D'")
        .withMysql() // produces a simpler output query
        .ok("SELECT _UTF-8'\u4F60\u597D'");
    sql("select _UTF16'" + ConversionUtil.TEST_UNICODE_STRING + "'")
        .withMysql()
        .ok("SELECT _UTF-16LE'" + ConversionUtil.TEST_UNICODE_STRING + "'");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4321">[CALCITE-4321]
   * JDBC adapter omits FILTER (WHERE ...) expressions when generating SQL</a>
   * and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5270">[CALCITE-5270]
   * JDBC adapter should not generate FILTER (WHERE) in Firebolt dialect</a>
   * and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6306">[CALCITE-6306]
   * JDBC adapter should not generate FILTER (WHERE) in MySQL and StarRocks dialect</a>. */
  @Test void testAggregateFilterWhere() {
    String query = "select\n"
        + "  sum(\"shelf_width\") filter (where \"net_weight\" > 0),\n"
        + "  sum(\"shelf_width\")\n"
        + "from \"foodmart\".\"product\"\n"
        + "where \"product_id\" > 0\n"
        + "group by \"product_id\"";
    final String expectedDefault = "SELECT"
        + " SUM(\"shelf_width\") FILTER (WHERE \"net_weight\" > 0E0 IS TRUE),"
        + " SUM(\"shelf_width\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" > 0\n"
        + "GROUP BY \"product_id\"";
    final String expectedBigQuery = "SELECT"
        + " SUM(CASE WHEN net_weight > 0E0 IS TRUE"
        + " THEN shelf_width ELSE NULL END), "
        + "SUM(shelf_width)\n"
        + "FROM foodmart.product\n"
        + "WHERE product_id > 0\n"
        + "GROUP BY product_id";
    final String expectedFirebolt = expectedBigQuery;
    final String expectedMysql = "SELECT"
        + " SUM(CASE WHEN `net_weight` > 0E0 IS TRUE"
        + " THEN `shelf_width` ELSE NULL END), SUM(`shelf_width`)\n"
        + "FROM `foodmart`.`product`\n"
        + "WHERE `product_id` > 0\n"
        + "GROUP BY `product_id`";
    final String expectedStarRocks = "SELECT"
        + " SUM(CASE WHEN `net_weight` > 0E0 IS NOT NULL AND `net_weight` > 0E0"
        + " THEN `shelf_width` ELSE NULL END), SUM(`shelf_width`)\n"
        + "FROM `foodmart`.`product`\n"
        + "WHERE `product_id` > 0\n"
        + "GROUP BY `product_id`";
    sql(query).ok(expectedDefault)
        .withBigQuery().ok(expectedBigQuery)
        .withDoris().ok(expectedStarRocks)
        .withFirebolt().ok(expectedFirebolt)
        .withMysql().ok(expectedMysql)
        .withStarRocks().ok(expectedStarRocks);
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-6566">[CALCITE-6566]</a>
   * JDBC adapter should generate PI function with parentheses in most dialects. */
  @Test void testPiFunction() {
    String query = "select PI()";
    final String expected = "SELECT PI()\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedHive = "SELECT PI()";
    final String expectedSpark = "SELECT PI()\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    final String expectedMssql = "SELECT PI()\n"
        + "FROM (VALUES (0)) AS [t] ([ZERO])";
    final String expectedMysql = "SELECT PI()";
    final String expectedClickHouse = "SELECT PI()";
    final String expectedPresto = "SELECT PI()\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectTrino = expectedPresto;
    final String expectedOracle = "SELECT PI\n"
        + "FROM \"DUAL\"";
    sql(query)
        .ok(expected)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedSpark)
        .withMssql().ok(expectedMssql)
        .withMysql().ok(expectedMysql)
        .withClickHouse().ok(expectedClickHouse)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedPresto)
        .withOracle().ok(expectedOracle);
  }

  @Test void testPiFunctionWithoutParentheses() {
    String query = "select PI";
    final String expected = "SELECT PI() AS \"PI\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedHive = "SELECT PI() `PI`";
    final String expectedSpark = "SELECT PI() `PI`\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    final String expectedMssql = "SELECT PI() AS [PI]\n"
        + "FROM (VALUES (0)) AS [t] ([ZERO])";
    final String expectedMysql = "SELECT PI() AS `PI`";
    final String expectedClickHouse = "SELECT PI() AS `PI`";
    final String expectedPresto = "SELECT PI() AS \"PI\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedTrino = expectedPresto;
    final String expectedOracle = "SELECT PI \"PI\"\n"
        + "FROM \"DUAL\"";
    sql(query)
        .ok(expected)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedSpark)
        .withMssql().ok(expectedMssql)
        .withMysql().ok(expectedMysql)
        .withClickHouse().ok(expectedClickHouse)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withOracle().ok(expectedOracle);
  }

  @Test void testNiladicCurrentDateFunction() {
    String query = "select CURRENT_DATE";
    final String expected = "SELECT CURRENT_DATE AS \"CURRENT_DATE\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedPostgresql = "SELECT CURRENT_DATE AS \"CURRENT_DATE\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedSpark = "SELECT CURRENT_DATE `CURRENT_DATE`\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    final String expectedMysql = "SELECT CURRENT_DATE AS `CURRENT_DATE`";
    final String expectedOracle = "SELECT CURRENT_DATE \"CURRENT_DATE\"\n"
        + "FROM \"DUAL\"";
    sql(query)
        .ok(expected)
        .withPostgresql().ok(expectedPostgresql)
        .withSpark().ok(expectedSpark)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle);
  }

  @Test void testDatetimeSubtractionWithCompoundInterval() {
    final String query = "select CURRENT_DATE"
        + " - (INTERVAL '3' YEAR + INTERVAL '3' YEAR) as d";
    final String expected = "SELECT (CURRENT_DATE"
        + " - (INTERVAL '3' YEAR + INTERVAL '3' YEAR)) AS \"D\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedSpark = "SELECT (CURRENT_DATE"
        + " - (INTERVAL '3' YEAR + INTERVAL '3' YEAR)) `D`\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query)
        .ok(expected)
        .withSpark().ok(expectedSpark);
  }

  @Test void testPivotToSqlFromProductTable() {
    String query = "select * from (\n"
        + "  select \"shelf_width\", \"net_weight\", \"product_id\"\n"
        + "  from \"foodmart\".\"product\")\n"
        + "  pivot (sum(\"shelf_width\") as w, count(*) as c\n"
        + "    for (\"product_id\") in (10, 20))";
    final String expected = "SELECT \"net_weight\","
        + " SUM(\"shelf_width\") FILTER (WHERE \"product_id\" = 10) AS \"10_W\","
        + " COUNT(*) FILTER (WHERE \"product_id\" = 10) AS \"10_C\","
        + " SUM(\"shelf_width\") FILTER (WHERE \"product_id\" = 20) AS \"20_W\","
        + " COUNT(*) FILTER (WHERE \"product_id\" = 20) AS \"20_C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"net_weight\"";
    // BigQuery does not support FILTER, so we generate CASE around the
    // arguments to the aggregate functions.
    final String expectedBigQuery = "SELECT net_weight,"
        + " SUM(CASE WHEN product_id = 10 "
        + "THEN shelf_width ELSE NULL END) AS `10_W`,"
        + " COUNT(CASE WHEN product_id = 10 THEN 1 ELSE NULL END) AS `10_C`,"
        + " SUM(CASE WHEN product_id = 20 "
        + "THEN shelf_width ELSE NULL END) AS `20_W`,"
        + " COUNT(CASE WHEN product_id = 20 THEN 1 ELSE NULL END) AS `20_C`\n"
        + "FROM foodmart.product\n"
        + "GROUP BY net_weight";
    sql(query).ok(expected)
        .withBigQuery().ok(expectedBigQuery);
  }

  @Test void testSimpleSelectQueryFromProductTable() {
    String query = "select \"product_id\", \"product_class_id\" from \"product\"";
    final String expected = "SELECT \"product_id\", \"product_class_id\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithWhereClauseOfLessThan() {
    String query = "select \"product_id\", \"shelf_width\"\n"
        + "from \"product\" where \"product_id\" < 10";
    final String expected = "SELECT \"product_id\", \"shelf_width\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" < 10";
    sql(query).ok(expected);
  }

  @Test void testSelectWhereNotEqualsOrNull() {
    String query = "select \"product_id\", \"shelf_width\"\n"
        + "from \"product\"\n"
        + "where \"net_weight\" <> 10 or \"net_weight\" is null";
    final String expected = "SELECT \"product_id\", \"shelf_width\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"net_weight\" <> CAST(10 AS DOUBLE) OR \"net_weight\" IS NULL";
    sql(query).ok(expected);
  }

  /**
   * Tests that an identity project is pruned over scan during SQL conversion,
   * and that the correct table alias is propagated to the final projection.
   */
  @Test void testPruneIdentityProjectOverScan() {
    final RelBuilder relBuilder =
        RelBuilder.create(
        // Disable merge-project optimization by RelBuilder to generate a plan
        // containing multiple LogicalProject nodes like:
        // LogicalProject(product_id=[$0])
        //  LogicalProject(product_id=[$0], product_name=[$2])
        RelBuilderTest.config().context(
            Contexts.of(RelBuilder.Config.DEFAULT.withBloat(-1)))
        .build());
    final RelNode root = relBuilder
        .scan("EMP")
        // This identity project (which would be aliased 't') should not be used in SQL
        .project(relBuilder.fields(),
            ImmutableList.of(), true)
        // This identity project (which would be aliased 't0') should not be used in SQL
        .project(relBuilder.fields(),
            ImmutableList.of(), true)
        // this project should use `EMP` as table alias for fields instead of `t` or `t0`
        .project(ImmutableList.of(relBuilder.field("EMPNO")),
            ImmutableList.of(), true)
        .build();
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"scott\".\"EMP\" AS \"EMP\"";
    final SqlDialect sqlDialect = new CalciteSqlDialect(CalciteSqlDialect.DEFAULT_CONTEXT) {
      // Force use of explicit table aliases everywhere
      @Override public boolean hasImplicitTableAlias() {
        return false;
      }
    };
    relFn(b -> root).dialect(sqlDialect).ok(expected);
  }

  /**
   * Tests that an identity projection over a join is pruned during SQL conversion,
   * and that the correct table alias is propagated to the final projection.
   */
  @Test void testPruneIdentityProjectOverJoin() {
    final RelBuilder relBuilder =
        RelBuilder.create(
        // Disable merge-project optimization by RelBuilder to generate a plan
        // containing multiple LogicalProject nodes like:
        // LogicalProject(product_id=[$0])
        //  LogicalProject(product_id=[$0], product_name=[$2])
        RelBuilderTest.config().context(
            Contexts.of(RelBuilder.Config.DEFAULT.withBloat(-1)))
        .build());
    final RelNode root = relBuilder
        .scan("EMP")
        .project(relBuilder.field("EMPNO"), relBuilder.field("DEPTNO"))
        .scan("DEPT")
        .project(relBuilder.field("DEPTNO"))
        // join alias is `t`
        .join(JoinRelType.INNER, relBuilder.literal(false))
        // This identity project (which would be aliased 't1') should not be used in SQL
        .project(relBuilder.fields(), ImmutableList.of(), true)
        // The final SQL must use the join's alias ('t') because the
        // project above is not used in SQL.
        .project(ImmutableList.of(relBuilder.field("EMPNO")),
            ImmutableList.of(), true)
        .build();
    final String expected = "SELECT \"t\".\"EMPNO\"\n"
        + "FROM (SELECT \"EMP\".\"EMPNO\", \"EMP\".\"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\" AS \"EMP\") AS \"t\"\n"
        + "INNER JOIN (SELECT \"DEPT\".\"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\" AS \"DEPT\") AS \"t0\" ON FALSE";
    final SqlDialect sqlDialect = new CalciteSqlDialect(CalciteSqlDialect.DEFAULT_CONTEXT) {
      // Force use of explicit table aliases everywhere
      @Override public boolean hasImplicitTableAlias() {
        return false;
      }
    };
    relFn(b -> root).dialect(sqlDialect).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5906">[CALCITE-5906]
   * JDBC adapter should generate TABLESAMPLE</a>. */
  @Test void testTableSampleBernoulli() {
    String query = "select * from \"product\" tablesample bernoulli(11)";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\" TABLESAMPLE BERNOULLI(11.00)";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5906">[CALCITE-5906]
   * JDBC adapter should generate TABLESAMPLE</a>. */
  @Test void testTableSampleBernoulliRepeatable() {
    String query = "select * from \"product\" tablesample bernoulli(15) repeatable(10)";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\" TABLESAMPLE BERNOULLI(15.00) REPEATABLE(10)";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5906">[CALCITE-5906]
   * JDBC adapter should generate TABLESAMPLE</a>. */
  @Test void testTableSampleSystem() {
    String query = "select * from \"product\" tablesample system(11)";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\" TABLESAMPLE SYSTEM(11.00)";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5906">[CALCITE-5906]
   * JDBC adapter should generate TABLESAMPLE</a>. */
  @Test void testTableSampleSystemRepeatable() {
    String query = "select * from \"product\" TABLESAMPLE system(11) repeatable(10)";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\" TABLESAMPLE SYSTEM(11.00) REPEATABLE(10)";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4449">[CALCITE-4449]
   * Calcite generates incorrect SQL for Sarg 'x IS NULL OR x NOT IN
   * (1, 2)'</a>. */
  @Test void testSelectWhereNotIn() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(b.isNull(b.field("COMM")),
                b.not(b.in(b.field("COMM"), b.literal(1), b.literal(2)))))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IS NULL OR \"COMM\" NOT IN (1, 2)";
    relFn(relFn).ok(expected);
  }

  @Test void testSelectWhereNotEquals() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(b.isNull(b.field("COMM")),
                b.not(b.in(b.field("COMM"), b.literal(1)))))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IS NULL OR \"COMM\" <> 1";
    relFn(relFn).ok(expected);
  }

  @Test void testSelectWhereIn() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("COMM"), b.literal(1), b.literal(2)))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IN (1, 2)";
    relFn(relFn).ok(expected);
  }

  @Test void testSelectWhereIn2() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("COMM"), b.cast(b.literal(1.1), SqlTypeName.INTEGER), b.literal(2)))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IN (1, 2)";
    relFn(relFn).ok(expected);
  }

  @Test void testSelectWhereIn3() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("COMM"), b.cast(b.literal(1.1), SqlTypeName.INTEGER), b.literal(2)))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IN (1, 2)";
    relFn(relFn).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6068">[CALCITE-6068]
   * Whitespaces are removed from filter values</a>. */
  @Test void testSelectWhereInTrailingWhitespace() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("ENAME"), b.literal("value 1 "), b.literal("value 2 ")))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"ENAME\" IN ('value 1 ', 'value 2 ')";
    relFn(relFn).ok(expected);
  }

  /** Values of different lengths in the IN list, each with trailing
   * whitespace, must be preserved as-is. */
  @Test void testSelectWhereInTrailingWhitespace2() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("ENAME"), b.literal("value 1 "), b.literal("value 2  ")))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"ENAME\" IN ('value 1 ', 'value 2  ')";
    relFn(relFn).ok(expected);
  }

  /** End-to-end: IN values with trailing whitespace survive the
   * SQL → RelNode → SQL round trip. */
  @Test void testSelectWhereInTrailingWhitespace3() {
    sql("select \"product_id\"\n"
        + "from \"product\"\n"
        + "where \"brand_name\" in ('value 1 ', 'value 2 ')")
        .ok("SELECT \"product_id\"\n"
            + "FROM \"foodmart\".\"product\"\n"
            + "WHERE \"brand_name\" = 'value 1 ' OR \"brand_name\" = 'value 2 '");
  }

  /** The OR form of the same filter (which RelBuilder simplifies to SEARCH)
   * must also preserve trailing whitespace; this is the workaround mentioned
   * in CALCITE-6068 that used to be trimmed as well. */
  @Test void testSelectWhereInTrailingWhitespace4() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(b.equals(b.field("ENAME"), b.literal("value 1 ")),
                b.equals(b.field("ENAME"), b.literal("value 2 "))))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"ENAME\" IN ('value 1 ', 'value 2 ')";
    relFn(relFn).ok(expected);
  }

  @Test void testUsesSubqueryWhenSortingByIdThenOrdinal() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey("JOB"),
            b.aggregateCall(SqlStdOperatorTable.COUNT, b.field("ENAME")))
        .sort(b.field(0), b.field(1))
        .project(b.field(0))
        .build();
    final String expected = "SELECT \"JOB\"\n"
        + "FROM (SELECT \"JOB\", COUNT(\"ENAME\") AS \"$f1\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"JOB\"\n"
        + "ORDER BY \"JOB\", 2) AS \"t0\"";

    relFn(relFn).ok(expected);
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7147">[CALCITE-7147]
   * Comparison of INTEGER and BOOLEAN produces strange results</a>. */
  @Test void testIntBool() {
    String query = "select FALSE = 256";
    String expected = "SELECT *\nFROM (VALUES (FALSE)) AS \"t\" (\"EXPR$0\")";
    sql(query).ok(expected);

    query = "select FALSE = 0.0001e0";
    expected = "SELECT *\nFROM (VALUES (FALSE)) AS \"t\" (\"EXPR$0\")";
    sql(query).ok(expected);

    query = "select FALSE = 0.0e0";
    expected = "SELECT *\nFROM (VALUES (TRUE)) AS \"t\" (\"EXPR$0\")";
    sql(query).ok(expected);

    query = "select cast(\"product_id\" as BOOLEAN) from \"product\"";
    expected = "SELECT \"product_id\" <> 0\nFROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithWhereClauseOfBasicOperators() {
    String query = "select * from \"product\" "
        + "where (\"product_id\" = 10 OR \"product_id\" <= 5) "
        + "AND (80 >= \"shelf_width\" OR \"shelf_width\" > 30)";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE (\"product_id\" = 10 OR \"product_id\" <= 5) "
        + "AND (CAST(80 AS DOUBLE) >= \"shelf_width\" OR \"shelf_width\" > CAST(30 AS DOUBLE))";
    sql(query).ok(expected);
  }


  @Test void testSelectQueryWithGroupBy() {
    String query = "select count(*) from \"product\" group by \"product_class_id\", \"product_id\"";
    final String expected = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\", \"product_id\"";
    sql(query).ok(expected);
  }

  @Test void testUnparseUnsigned() {
    String query = "select CAST(1 AS UNSIGNED)";
    String expected = "SELECT CAST(1 AS INTEGER UNSIGNED)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithHiveCube() {
    String query = "select \"product_class_id\", \"product_id\", count(*) "
            + "from \"product\" group by cube(\"product_class_id\", \"product_id\")";
    String expected = "SELECT `product_class_id`, `product_id`, COUNT(*)\n"
            + "FROM `foodmart`.`product`\n"
            + "GROUP BY `product_class_id`, `product_id` WITH CUBE";
    sql(query).withHive().ok(expected);
    SqlDialect sqlDialect = sql(query).withHive().dialect;
    assertTrue(sqlDialect.supportsGroupByWithCube());
  }

  @Test void testSelectQueryWithHiveRollup() {
    String query = "select \"product_class_id\", \"product_id\", count(*) "
            + "from \"product\" group by rollup(\"product_class_id\", \"product_id\")";
    String expected = "SELECT `product_class_id`, `product_id`, COUNT(*)\n"
            + "FROM `foodmart`.`product`\n"
            + "GROUP BY `product_class_id`, `product_id` WITH ROLLUP";
    sql(query).withHive().ok(expected);
    SqlDialect sqlDialect = sql(query).withHive().dialect;
    assertTrue(sqlDialect.supportsGroupByWithRollup());
  }

  @Test void testSelectQueryWithGroupByEmpty() {
    final String sql0 = "select count(*) from \"product\" group by ()";
    final String sql1 = "select count(*) from \"product\"";
    final String expected = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedMysql = "SELECT COUNT(*)\n"
        + "FROM `foodmart`.`product`";
    final String expectedPresto = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedTrino = expectedPresto;
    final String expectedStarRocks = "SELECT COUNT(*)\n"
        + "FROM `foodmart`.`product`";
    sql(sql0)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
    sql(sql1)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testSelectQueryWithGroupByEmpty2() {
    final String query = "select 42 as c from \"product\" group by ()";
    final String expected = "SELECT *\n"
        + "FROM (VALUES (42)) AS \"t\" (\"C\")";
    final String expectedMysql = "SELECT 42 AS `C`";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expected);
  }

  /** When ceiling/flooring an integer, BigQuery returns a double while Calcite and other dialects
   * return an integer. Therefore, casts to integer types should be preserved for BigQuery. */
  @Test void testBigQueryCeilPreservesCast() {
    final String query = "SELECT TIMESTAMP_SECONDS(CAST(CEIL(CAST(3 AS BIGINT)) AS BIGINT)) "
        + "as created_thing\n FROM `foodmart`.`product`";
    final SqlParser.Config parserConfig =
        BigQuerySqlDialect.DEFAULT.configureParser(SqlParser.config());
    final Sql sql = fixture()
        .withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).parserConfig(parserConfig);
    sql.withSql(query).ok("SELECT TIMESTAMP_SECONDS(CAST(CEIL(3) AS INT64)) AS "
        + "created_thing\nFROM foodmart.product");
  }

  @Test void testBigQueryFloorPreservesCast() {
    final String query = "SELECT TIMESTAMP_SECONDS(CAST(FLOOR(CAST(3 AS BIGINT)) AS BIGINT)) "
        + "as created_thing\n FROM `foodmart`.`product`";
    final SqlParser.Config parserConfig =
        BigQuerySqlDialect.DEFAULT.configureParser(SqlParser.config());
    final Sql sql = fixture()
        .withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).parserConfig(parserConfig);
    sql.withSql(query).ok("SELECT TIMESTAMP_SECONDS(CAST(FLOOR(3) AS INT64)) AS "
        + "created_thing\nFROM foodmart.product");
  }

    /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6290">[CALCITE-6290]
   * Incorrect return type for BigQuery TRUNC</a>. */
  @Test void testBigQueryTruncPreservesCast() {
    final String query = "SELECT CAST(TRUNC(3) AS BIGINT) as created_thing\n"
        + " FROM `foodmart`.`product`";
    final SqlParser.Config parserConfig =
        BigQuerySqlDialect.DEFAULT.configureParser(SqlParser.config());
    final Sql sql = fixture()
        .withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).parserConfig(parserConfig);
    sql.withSql(query).ok("SELECT CAST(TRUNC(3) AS INT64) AS created_thing\n"
        + "FROM foodmart.product");
  }

  @Test void testSelectLiteralAgg() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(b.groupKey("DEPTNO"),
            b.literalAgg(2).as("two"))
        .build();
    final String expected = "SELECT \"DEPTNO\", 2 AS \"two\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\"";
    final String expectedMysql = "SELECT `DEPTNO`, 2 AS `two`\n"
        + "FROM `scott`.`EMP`\n"
        + "GROUP BY `DEPTNO`";
    relFn(relFn)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expected)
        .withTrino().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3097">[CALCITE-3097]
   * GROUPING SETS breaks on sets of size &gt; 1 due to precedence issues</a>,
   * in particular, that we maintain proper precedence around nested lists. */
  @Test void testGroupByGroupingSets() {
    final String query = "select \"product_class_id\", \"brand_name\"\n"
        + "from \"product\"\n"
        + "group by GROUPING SETS ((\"product_class_id\", \"brand_name\"),"
        + " (\"product_class_id\"))\n"
        + "order by 2, 1";
    final String expected = "SELECT \"product_class_id\", \"brand_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY GROUPING SETS((\"product_class_id\", \"brand_name\"),"
        + " \"product_class_id\")\n"
        + "ORDER BY \"brand_name\", \"product_class_id\"";
    sql(query)
        .withPostgresql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4665">[CALCITE-4665]
   * Allow Aggregate.groupSet to contain columns not in any of the
   * groupSets</a>. Generate a redundant grouping set and a HAVING clause to
   * filter it out. */
  @Test void testGroupSuperset() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey(ImmutableBitSet.of(0, 1, 2),
                ImmutableList.of(ImmutableBitSet.of(0, 1), ImmutableBitSet.of(0))),
            b.count(false, "C"),
            b.sum(false, "S", b.field("SAL")))
        .filter(b.equals(b.field("JOB"), b.literal("DEVELOP")))
        .project(b.field("JOB"))
        .build();
    final String expectedSql = "SELECT \"JOB\"\n"
        + "FROM (SELECT \"EMPNO\", \"ENAME\", \"JOB\", COUNT(*) AS \"C\","
        + " SUM(\"SAL\") AS \"S\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY GROUPING SETS((\"EMPNO\", \"ENAME\", \"JOB\"),"
        + " (\"EMPNO\", \"ENAME\"), \"EMPNO\")\n"
        + "HAVING GROUPING(\"EMPNO\", \"ENAME\", \"JOB\") <> 0"
        + " AND \"JOB\" = 'DEVELOP') AS \"t\"";
    relFn(relFn).ok(expectedSql);
  }

  /** As {@link #testGroupSuperset()},
   * but HAVING has one standalone condition. */
  @Test void testGroupSuperset2() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey(ImmutableBitSet.of(0, 1, 2),
                ImmutableList.of(ImmutableBitSet.of(0, 1), ImmutableBitSet.of(0))),
            b.count(false, "C"),
            b.sum(false, "S", b.field("SAL")))
        .filter(
            b.call(SqlStdOperatorTable.GREATER_THAN, b.field("C"),
                b.literal(10)))
        .filter(b.equals(b.field("JOB"), b.literal("DEVELOP")))
        .project(b.field("JOB"))
        .build();
    final String expectedSql = "SELECT \"JOB\"\n"
        + "FROM (SELECT *\n"
        + "FROM (SELECT \"EMPNO\", \"ENAME\", \"JOB\", COUNT(*) AS \"C\","
        + " SUM(\"SAL\") AS \"S\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY GROUPING SETS((\"EMPNO\", \"ENAME\", \"JOB\"),"
        + " (\"EMPNO\", \"ENAME\"), \"EMPNO\")\n"
        + "HAVING GROUPING(\"EMPNO\", \"ENAME\", \"JOB\") <> 0"
        + " AND \"C\" > 10) AS \"t\") "
        + "AS \"t0\"\n"
        + "WHERE \"JOB\" = 'DEVELOP'";
    relFn(relFn).ok(expectedSql);
  }

  /** As {@link #testGroupSuperset()},
   * but HAVING has one OR condition and the result can add appropriate
   * parentheses. Also there is an empty grouping set. */
  @Test void testGroupSuperset3() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey(ImmutableBitSet.of(0, 1, 2),
                ImmutableList.of(ImmutableBitSet.of(0, 1),
                    ImmutableBitSet.of(0),
                    ImmutableBitSet.of())),
            b.count(false, "C"),
            b.sum(false, "S", b.field("SAL")))
        .filter(
            b.or(
                b.greaterThan(b.field("C"), b.literal(10)),
                b.lessThan(b.field("S"), b.literal(3000))))
        .filter(b.equals(b.field("JOB"), b.literal("DEVELOP")))
        .project(b.field("JOB"))
        .build();
    final String expectedSql = "SELECT \"JOB\"\n"
        + "FROM (SELECT *\n"
        + "FROM (SELECT \"EMPNO\", \"ENAME\", \"JOB\", COUNT(*) AS \"C\","
        + " SUM(\"SAL\") AS \"S\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY GROUPING SETS((\"EMPNO\", \"ENAME\", \"JOB\"),"
        + " (\"EMPNO\", \"ENAME\"), \"EMPNO\", ())\n"
        + "HAVING GROUPING(\"EMPNO\", \"ENAME\", \"JOB\") <> 0"
        + " AND (\"C\" > 10 OR \"S\" < 3000)) AS \"t\") "
        + "AS \"t0\"\n"
        + "WHERE \"JOB\" = 'DEVELOP'";
    relFn(relFn).ok(expectedSql);
  }

  /** As {@link #testGroupSuperset()}, but with no Filter between the Aggregate
   * and the Project. */
  @Test void testGroupSuperset4() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey(ImmutableBitSet.of(0, 1, 2),
                ImmutableList.of(ImmutableBitSet.of(0, 1), ImmutableBitSet.of(0))),
            b.count(false, "C"),
            b.sum(false, "S", b.field("SAL")))
        .project(b.field("JOB"))
        .build();
    final String expectedSql = "SELECT \"JOB\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY GROUPING SETS((\"EMPNO\", \"ENAME\", \"JOB\"),"
        + " (\"EMPNO\", \"ENAME\"), \"EMPNO\")\n"
        + "HAVING GROUPING(\"EMPNO\", \"ENAME\", \"JOB\") <> 0";
    relFn(relFn).ok(expectedSql);
  }

  /** As {@link #testGroupSuperset()}, but with no Filter between the Aggregate
   * and the Sort. */
  @Test void testGroupSuperset5() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey(ImmutableBitSet.of(0, 1, 2),
                ImmutableList.of(ImmutableBitSet.of(0, 1), ImmutableBitSet.of(0))),
            b.count(false, "C"),
            b.sum(false, "S", b.field("SAL")))
        .sort(b.field("C"))
        .build();
    final String expectedSql = "SELECT \"EMPNO\", \"ENAME\", \"JOB\","
        + " COUNT(*) AS \"C\", SUM(\"SAL\") AS \"S\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY GROUPING SETS((\"EMPNO\", \"ENAME\", \"JOB\"),"
        + " (\"EMPNO\", \"ENAME\"), \"EMPNO\")\n"
        + "HAVING GROUPING(\"EMPNO\", \"ENAME\", \"JOB\") <> 0\n"
        + "ORDER BY 4";
    relFn(relFn).ok(expectedSql);
  }

  /** As {@link #testGroupSuperset()}, but with Filter condition and Where condition. */
  @Test void testGroupSuperset6() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(
            b.groupKey(ImmutableBitSet.of(0, 1, 2),
                ImmutableList.of(ImmutableBitSet.of(0, 1),
                    ImmutableBitSet.of(0),
                    ImmutableBitSet.of())),
            b.count(false, "C"),
            b.sum(false, "S", b.field("SAL")))
        .filter(
            b.lessThan(
                b.call(SqlStdOperatorTable.GROUP_ID, b.field("EMPNO")),
                b.literal(1)))
        .filter(b.equals(b.field("JOB"), b.literal("DEVELOP")))
        .project(b.field("JOB"))
        .build();
    final String expectedSql = "SELECT \"JOB\"\n"
        + "FROM (SELECT *\n"
        + "FROM (SELECT \"EMPNO\", \"ENAME\", \"JOB\", COUNT(*) AS \"C\", SUM(\"SAL\") AS \"S\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY GROUPING SETS((\"EMPNO\", \"ENAME\", \"JOB\"),"
        + " (\"EMPNO\", \"ENAME\"), \"EMPNO\", ())\n"
        + "HAVING GROUPING(\"EMPNO\", \"ENAME\", \"JOB\") <> 0"
        + " AND GROUP_ID(\"EMPNO\") < 1) AS \"t\") "
        + "AS \"t0\"\n"
        + "WHERE \"JOB\" = 'DEVELOP'";
    relFn(relFn).ok(expectedSql);
  }


  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5506">[CALCITE-5506]
   * RelToSqlConverter should retain the aggregation logic</a>. */
  @Test public void testTrimmedAggregateUnderProject() {
    final Function<RelBuilder, RelNode> fn = b -> b
        .values(new String[]{"K", "V"}, 1, 2)
        .scan("EMP")
        .aggregate(b.groupKey(),
            b.aggregateCall(SqlStdOperatorTable.COUNT, b.field(1))
                .as("DUMMY"))
        .project(b.alias(b.literal(1), "K"))
        .join(JoinRelType.INNER,
            b.call(SqlStdOperatorTable.EQUALS,
                b.field(2, 0, "K"),
                b.field(2, 1, "K")))
        .project(b.alias(b.field(1), "l_v"))
        .build();
    // RelFieldTrimmer maybe build the RelNode.
    relFn(fn).ok("SELECT \"t\".\"V\" AS \"l_v\"\n"
        + "FROM (VALUES (1, 2)) AS \"t\" (\"K\", \"V\")\n"
        + "INNER JOIN "
        + "(VALUES (1)) AS \"t0\" (\"K\") ON \"t\".\"K\" = \"t0\".\"K\"");
  }

  /** As {@link #testTrimmedAggregateUnderProject()}
   * but the "COUNT(*) AS DUMMY" field is used. */
  @Test public void testTrimmedAggregateUnderProject2() {
    final Function<RelBuilder, RelNode> fn = b -> b
        .values(new String[]{"K", "V"}, 1, 2)
        .scan("EMP")
        .aggregate(b.groupKey(),
            b.aggregateCall(SqlStdOperatorTable.COUNT, b.field(1))
                .as("DUMMY"))
        .project(b.alias(b.field("DUMMY"), "K"))
        .join(JoinRelType.INNER,
            b.call(SqlStdOperatorTable.EQUALS,
                b.field(2, 0, "K"),
                b.field(2, 1, "K")))
        .project(b.alias(b.field(1), "l_v"))
        .build();
    // RelFieldTrimmer maybe build the RelNode.
    relFn(fn).ok("SELECT \"t\".\"V\" AS \"l_v\"\n"
        + "FROM (VALUES (1, 2)) AS \"t\" (\"K\", \"V\")\n"
        + "INNER JOIN (SELECT COUNT(\"ENAME\") AS \"DUMMY\"\n"
        + "FROM \"scott\".\"EMP\") AS \"t0\" ON \"t\".\"K\" = \"t0\".\"DUMMY\"");
  }

  /** Tests GROUP BY ROLLUP of two columns. The SQL for MySQL has
   * "GROUP BY ... ROLLUP" but no "ORDER BY". */
  @Test void testSelectQueryWithGroupByRollup() {
    final String query = "select \"product_class_id\", \"brand_name\"\n"
        + "from \"product\"\n"
        + "group by rollup(\"product_class_id\", \"brand_name\")\n"
        + "order by 1, 2";
    final String expected = "SELECT \"product_class_id\", \"brand_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\", \"brand_name\")\n"
        + "ORDER BY \"product_class_id\", \"brand_name\"";
    final String expectedMysql = "SELECT `product_class_id`, `brand_name`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id`, `brand_name` WITH ROLLUP";
    final String expectedMysql8 = "SELECT `product_class_id`, `brand_name`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`, `brand_name`)\n"
        + "ORDER BY `product_class_id` NULLS LAST, `brand_name` NULLS LAST";
    final String expectedStarRocks = "SELECT `product_class_id`, `brand_name`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`, `brand_name`)\n"
        + "ORDER BY `product_class_id` IS NULL, `product_class_id`, `brand_name` IS NULL, "
        + "`brand_name`";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withMysql8().ok(expectedMysql8)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** As {@link #testSelectQueryWithGroupByRollup()},
   * but ORDER BY columns reversed. */
  @Test void testSelectQueryWithGroupByRollup2() {
    final String query = "select \"product_class_id\", \"brand_name\"\n"
        + "from \"product\"\n"
        + "group by rollup(\"product_class_id\", \"brand_name\")\n"
        + "order by 2, 1";
    final String expected = "SELECT \"product_class_id\", \"brand_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\", \"brand_name\")\n"
        + "ORDER BY \"brand_name\", \"product_class_id\"";
    final String expectedMysql = "SELECT *\n"
        + "FROM (SELECT `product_class_id`, `brand_name`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id`, `brand_name` WITH ROLLUP) AS `t0`\n"
        + "ORDER BY `brand_name`, `product_class_id`";
    final String expectedStarRocks = "SELECT `product_class_id`, `brand_name`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`, `brand_name`)\n"
        + "ORDER BY `brand_name` IS NULL, `brand_name`, `product_class_id` IS NULL, "
        + "`product_class_id`";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5518">[CALCITE-5518]
   * RelToSql converter generates invalid order of ROLLUP fields</a>.
   */
  @Test void testGroupingSetsRollupNonNaturalOrder() {
    final String query1 = "select \"product_class_id\", \"brand_name\"\n"
        + "from \"product\"\n"
        + "group by GROUPING SETS ((\"product_class_id\", \"brand_name\"),"
        + " (\"brand_name\"), ())\n";
    final String expected1 = "SELECT \"product_class_id\", \"brand_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"brand_name\", \"product_class_id\")";
    sql(query1)
        .withPostgresql().ok(expected1);

    final String query2 = "select \"product_class_id\", \"brand_name\", \"product_id\"\n"
        + "from \"product\"\n"
        + "group by GROUPING SETS ("
        + " (\"product_class_id\", \"brand_name\", \"product_id\"),"
        + " (\"product_class_id\", \"brand_name\"),"
        + " (\"brand_name\"), ())\n";
    final String expected2 = "SELECT \"product_class_id\", \"brand_name\", \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"brand_name\", \"product_class_id\", \"product_id\")";
    sql(query2)
        .withPostgresql().ok(expected2);
  }

  /** Tests a query with GROUP BY and a sub-query which is also with GROUP BY.
   * If we flatten sub-queries, the number of rows going into AVG becomes
   * incorrect. */
  @Test void testSelectQueryWithGroupBySubQuery1() {
    final String query = "select \"product_class_id\", avg(\"product_id\")\n"
        + "from (select \"product_class_id\", \"product_id\", avg(\"product_class_id\")\n"
        + "from \"product\"\n"
        + "group by \"product_class_id\", \"product_id\") as t\n"
        + "group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", AVG(\"product_id\")\n"
        + "FROM (SELECT \"product_class_id\", \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\", \"product_id\") AS \"t1\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  /** Tests query without GROUP BY but an aggregate function
   * and a sub-query which is with GROUP BY. */
  @Test void testSelectQueryWithGroupBySubQuery2() {
    final String query = "select sum(\"product_id\")\n"
        + "from (select \"product_class_id\", \"product_id\"\n"
        + "from \"product\"\n"
        + "group by \"product_class_id\", \"product_id\") as t";
    final String expected = "SELECT SUM(\"product_id\")\n"
        + "FROM (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\", \"product_id\") AS \"t1\"";
    final String expectedMysql = "SELECT SUM(`product_id`)\n"
        + "FROM (SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id`, `product_id`) AS `t1`";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql);

    // Equivalent sub-query that uses SELECT DISTINCT
    final String query2 = "select sum(\"product_id\")\n"
        + "from (select distinct \"product_class_id\", \"product_id\"\n"
        + "    from \"product\") as t";
    sql(query2)
        .ok(expected)
        .withMysql().ok(expectedMysql);
  }

  /** CUBE of one column is equivalent to ROLLUP, and Calcite recognizes
   * this. */
  @Test void testSelectQueryWithSingletonCube() {
    final String query = "select \"product_class_id\", count(*) as c\n"
        + "from \"product\"\n"
        + "group by cube(\"product_class_id\")\n"
        + "order by 1, 2";
    final String expected = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")\n"
        + "ORDER BY \"product_class_id\", 2";
    final String expectedMysql = "SELECT `product_class_id`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id` WITH ROLLUP\n"
        + "ORDER BY `product_class_id` IS NULL, `product_class_id`,"
        + " COUNT(*) IS NULL, 2";
    final String expectedPresto = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")\n"
        + "ORDER BY \"product_class_id\", 2";
    final String expectdTrino = expectedPresto;
    final String expectedStarRocks = "SELECT `product_class_id`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`)\n"
        + "ORDER BY `product_class_id` IS NULL, `product_class_id`, COUNT(*) IS NULL, 2";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectdTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** As {@link #testSelectQueryWithSingletonCube()}, but no ORDER BY
   * clause. */
  @Test void testSelectQueryWithSingletonCubeNoOrderBy() {
    final String query = "select \"product_class_id\", count(*) as c\n"
        + "from \"product\"\n"
        + "group by cube(\"product_class_id\")";
    final String expected = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")";
    final String expectedMysql = "SELECT `product_class_id`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id` WITH ROLLUP";
    final String expectedPresto = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")";
    final String expectedTrino = expectedPresto;
    final String expectedStarRocks = "SELECT `product_class_id`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`)";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Cannot rewrite if ORDER BY contains a column not in GROUP BY (in this
   * case COUNT(*)). */
  @Test void testSelectQueryWithRollupOrderByCount() {
    final String query = "select \"product_class_id\", \"brand_name\",\n"
        + " count(*) as c\n"
        + "from \"product\"\n"
        + "group by rollup(\"product_class_id\", \"brand_name\")\n"
        + "order by 1, 2, 3";
    final String expected = "SELECT \"product_class_id\", \"brand_name\","
        + " COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\", \"brand_name\")\n"
        + "ORDER BY \"product_class_id\", \"brand_name\", 3";
    final String expectedMysql = "SELECT `product_class_id`, `brand_name`,"
        + " COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id`, `brand_name` WITH ROLLUP\n"
        + "ORDER BY `product_class_id` IS NULL, `product_class_id`,"
        + " `brand_name` IS NULL, `brand_name`,"
        + " COUNT(*) IS NULL, 3";
    final String expectedStarRocks = "SELECT `product_class_id`, `brand_name`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`, `brand_name`)\n"
        + "ORDER BY `product_class_id` IS NULL, `product_class_id`, `brand_name` IS NULL, "
        + "`brand_name`, COUNT(*) IS NULL, 3";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** As {@link #testSelectQueryWithSingletonCube()}, but with LIMIT. */
  @Test void testSelectQueryWithCubeLimit() {
    final String query = "select \"product_class_id\", count(*) as c\n"
        + "from \"product\"\n"
        + "group by cube(\"product_class_id\")\n"
        + "limit 5";
    final String expected = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")\n"
        + "FETCH NEXT 5 ROWS ONLY";
    // If a MySQL 5 query has GROUP BY ... ROLLUP, you cannot add ORDER BY,
    // but you can add LIMIT.
    final String expectedMysql = "SELECT `product_class_id`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id` WITH ROLLUP\n"
        + "LIMIT 5";
    final String expectedPresto = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")\n"
        + "LIMIT 5";
    final String expectedTrino = "SELECT \"product_class_id\", COUNT(*) AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_class_id\")\n"
        + "FETCH NEXT 5 ROWS ONLY";
    final String expectedStarRocks = "SELECT `product_class_id`, COUNT(*) AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`)\n"
        + "LIMIT 5";
    sql(query)
        .ok(expected)
        .withMysql().ok(expectedMysql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5530">[CALCITE-5530]
   * RelToSqlConverter[ORDER BY] generates an incorrect field alias
   * when 2 projection fields have the same name</a>.
   */
  @Test void testOrderByFieldNotInTheProjectionWithASameAliasAsThatInTheProjection() {
    final RelBuilder builder = relBuilder();
    final RelNode base = builder
        .scan("EMP")
        .project(
            builder.alias(
                builder.call(SqlStdOperatorTable.UPPER, builder.field("ENAME")), "EMPNO"),
            builder.field("EMPNO")
        )
        .sort(1)
        .project(builder.field(0))
        .build();

    // The expected string should deliberately have a subquery to handle a scenario in which
    // the projection field has an alias with the same name as that of the field used in the
    // ORDER BY
    String expectedSql1 = ""
        + "SELECT \"EMPNO\"\n"
        + "FROM (SELECT UPPER(\"ENAME\") AS \"EMPNO\", \"EMPNO\" AS \"EMPNO0\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "ORDER BY 2) AS \"t0\"";
    String actualSql1 = toSql(base);
    assertThat(actualSql1, isLinux(expectedSql1));

    String actualSql2 = toSql(base, nonOrdinalDialect());
    String expectedSql2 = "SELECT UPPER(ENAME) AS EMPNO\n"
        + "FROM scott.EMP\n"
        + "ORDER BY EMPNO";
    assertThat(actualSql2, isLinux(expectedSql2));
  }

  @Test void testOrderByExpressionNotInTheProjectionThatRefersToUnderlyingFieldWithSameAlias() {
    final RelBuilder builder = relBuilder();
    final RelNode base = builder
        .scan("EMP")
        .project(
            builder.alias(
                builder.call(SqlStdOperatorTable.UPPER, builder.field("ENAME")), "EMPNO"),
            builder.call(
                SqlStdOperatorTable.PLUS, builder.field("EMPNO"),
                builder.literal(1)
            )
        )
        .sort(1)
        .project(builder.field(0))
        .build();

    // An output such as
    // "SELECT UPPER(\"ENAME\") AS \"EMPNO\"\nFROM \"scott\".\"EMP\"\nORDER BY \"EMPNO\" + 1"
    // would be incorrect since the rel is sorting by the field \"EMPNO\" + 1 in which EMPNO
    // refers to the physical column EMPNO and not the alias
    String actualSql1 = toSql(base);
    String expectedSql1 = ""
        + "SELECT \"EMPNO\"\n"
        + "FROM (SELECT UPPER(\"ENAME\") AS \"EMPNO\", \"EMPNO\" + 1 AS \"$f1\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "ORDER BY 2) AS \"t0\"";
    assertThat(actualSql1, isLinux(expectedSql1));

    String actualSql2 = toSql(base, nonOrdinalDialect());
    String expectedSql2 = "SELECT UPPER(ENAME) AS EMPNO\n"
        + "FROM scott.EMP\n"
        + "ORDER BY EMPNO + 1";
    assertThat(actualSql2, isLinux(expectedSql2));
  }

  @Test void testSelectQueryWithMinAggregateFunction() {
    String query = "select min(\"net_weight\") from \"product\" group by \"product_class_id\" ";
    final String expected = "SELECT MIN(\"net_weight\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithMinAggregateFunction1() {
    String query = "select \"product_class_id\", min(\"net_weight\") from"
        + " \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", MIN(\"net_weight\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithSumAggregateFunction() {
    String query =
        "select sum(\"net_weight\") from \"product\" group by \"product_class_id\" ";
    final String expected = "SELECT SUM(\"net_weight\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithMultipleAggregateFunction() {
    String query = "select sum(\"net_weight\"), min(\"low_fat\"), count(*)"
        + " from \"product\" group by \"product_class_id\" ";
    final String expected = "SELECT SUM(\"net_weight\"), MIN(\"low_fat\"),"
        + " COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithMultipleAggregateFunction1() {
    String query = "select \"product_class_id\","
        + " sum(\"net_weight\"), min(\"low_fat\"), count(*)"
        + " from \"product\" group by \"product_class_id\" ";
    final String expected = "SELECT \"product_class_id\","
        + " SUM(\"net_weight\"), MIN(\"low_fat\"), COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithGroupByAndProjectList() {
    String query = "select \"product_class_id\", \"product_id\", count(*) "
        + "from \"product\" group by \"product_class_id\", \"product_id\"  ";
    final String expected = "SELECT \"product_class_id\", \"product_id\","
        + " COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\", \"product_id\"";
    sql(query).ok(expected);
  }

  @Test void testCastDecimal1() {
    final String query = "select -0.0000000123\n"
        + " from \"expense_fact\"";
    final String expected = "SELECT -0.0000000123\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7652">[CALCITE-7652]
   * MssqlSqlDialect unparses CAST to TIMESTAMP as "TIMESTAMP", which is invalid
   * in SQL Server (should be DATETIME2)</a>. */
  @Test void testCastToTimestampMssql() {
    final String query = "select cast(\"hire_date\" as timestamp(3))\n"
        + "from \"employee\"";
    final String expectedMssql = "SELECT CAST([hire_date] AS DATETIME2(3))\n"
        + "FROM [foodmart].[employee]";
    sql(query).withMssql().ok(expectedMssql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7652">[CALCITE-7652]
   * MssqlSqlDialect unparses CAST to TIMESTAMP as "TIMESTAMP", which is invalid
   * in SQL Server (should be DATETIME2)</a>. TIMESTAMP WITH LOCAL TIME ZONE maps
   * to DATETIMEOFFSET. */
  @Test void testCastToTimestampWithLocalTimeZoneMssql() {
    final String query = "select cast(\"hire_date\" as timestamp(3) with local time zone)\n"
        + "from \"employee\"";
    final String expectedMssql = "SELECT CAST([hire_date] AS DATETIMEOFFSET(3))\n"
        + "FROM [foodmart].[employee]";
    sql(query).withMssql().ok(expectedMssql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7652">[CALCITE-7652]
   * MssqlSqlDialect unparses CAST to TIMESTAMP as "TIMESTAMP", which is invalid
   * in SQL Server (should be DATETIME2)</a>. SQL Server's DATETIME2 and
   * DATETIMEOFFSET support a fractional-seconds precision of at most 7, so a
   * higher precision (only reachable through a custom type system, since
   * Calcite's default caps TIMESTAMP precision at 3) is clamped to 7. */
  @Test void testCastToTimestampMssqlClampsPrecision() {
    final RelDataTypeSystem typeSystem = new RelDataTypeSystemImpl() {
      @Override public int getMaxPrecision(SqlTypeName typeName) {
        switch (typeName) {
        case TIMESTAMP:
        case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
          return 9;
        default:
          return super.getMaxPrecision(typeName);
        }
      }
    };
    final SqlTypeFactoryImpl typeFactory = new SqlTypeFactoryImpl(typeSystem);
    final RelDataType timestamp9 =
        typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 9);
    final SqlNode timestampCast = MssqlSqlDialect.DEFAULT.getCastSpec(timestamp9);
    assertThat(timestampCast, notNullValue());
    assertThat(timestampCast.toSqlString(MssqlSqlDialect.DEFAULT).getSql(),
        is("DATETIME2(7)"));

    final RelDataType timestampTz9 =
        typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 9);
    final SqlNode timestampTzCast =
        MssqlSqlDialect.DEFAULT.getCastSpec(timestampTz9);
    assertThat(timestampTzCast, notNullValue());
    assertThat(timestampTzCast.toSqlString(MssqlSqlDialect.DEFAULT).getSql(),
        is("DATETIMEOFFSET(7)"));
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7756">[CALCITE-7756]
   * Invalid unparse for VARCHAR without precision in MssqlSqlDialect</a>.
   */
  @Test void testCastToVarcharNoPrecisionMssql() {
    final String query = "select cast(\"full_name\" as varchar)\n"
        + "from \"employee\"";
    final String expected = "SELECT CAST([full_name] AS VARCHAR(MAX))\n"
        + "FROM [foodmart].[employee]";
    sql(query).withMssql().ok(expected);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7756">[CALCITE-7756]
   * Invalid unparse for VARCHAR without precision in MssqlSqlDialect</a>.
   */
  @Test void testCastToVarcharWithPrecisionMssql() {
    final String query = "select cast(\"full_name\" as varchar(100))\n"
        + "from \"employee\"";
    final String expected = "SELECT CAST([full_name] AS VARCHAR(100))\n"
        + "FROM [foodmart].[employee]";
    sql(query).withMssql().ok(expected);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4706">[CALCITE-4706]
   * JDBC adapter generates casts exceeding Redshift's data types bounds</a>.
   */
  @Test void testCastDecimalBigPrecision() {
    final String query = "select cast(\"product_id\" as decimal(60,2)) "
        + "from \"product\" ";
    final String expectedRedshift = "SELECT CAST(\"product_id\" AS DECIMAL(38, 2))\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedClickHouse = "SELECT CAST(`product_id` AS DECIMAL(60, 2))\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withRedshift()
        .ok(expectedRedshift)
        .withClickHouse()
        .ok(expectedClickHouse);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4706">[CALCITE-4706]
   * JDBC adapter generates casts exceeding Redshift's data types bounds</a>.
   */
  @Test void testCastDecimalBigScale() {
    final String query = "select cast(\"product_id\" as decimal(2,90)) "
        + "from \"product\" ";
    final String expectedRedshift = "SELECT CAST(\"product_id\" AS DECIMAL(2, 37))\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
        .withRedshift()
        .ok(expectedRedshift);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4706">[CALCITE-4706]
   * JDBC adapter generates casts exceeding Redshift's data types bounds</a>.
   */
  @Test void testCastLongChar() {
    final String query = "select cast(\"product_id\" as char(9999999)) "
        + "from \"product\" ";
    final String expectedRedshift = "SELECT CAST(\"product_id\" AS CHAR(4096))\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
        .withRedshift()
        .ok(expectedRedshift);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2713">[CALCITE-2713]
   * JDBC adapter may generate casts on PostgreSQL for VARCHAR type exceeding
   * max length</a>. */
  @Test void testCastLongVarchar1() {
    final String query = "select cast(\"store_id\" as VARCHAR(10485761))\n"
        + " from \"expense_fact\"";
    final String expectedPostgresql = "SELECT CAST(\"store_id\" AS VARCHAR(256))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    final String expectedOracle = "SELECT CAST(\"store_id\" AS VARCHAR(512))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    final String expectedRedshift = "SELECT CAST(\"store_id\" AS VARCHAR(65535))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    sql(query)
        .withPostgresqlModifiedTypeSystem()
        .ok(expectedPostgresql)
        .withOracleModifiedTypeSystem()
        .ok(expectedOracle)
        .withRedshift()
        .ok(expectedRedshift);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2713">[CALCITE-2713]
   * JDBC adapter may generate casts on PostgreSQL for VARCHAR type exceeding
   * max length</a>. */
  @Test void testCastLongVarchar2() {
    final String query = "select cast(\"store_id\" as VARCHAR(175))\n"
        + " from \"expense_fact\"";
    final String expectedPostgresql = "SELECT CAST(\"store_id\" AS VARCHAR(175))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    sql(query)
        .withPostgresqlModifiedTypeSystem()
        .ok(expectedPostgresql);

    final String expectedOracle = "SELECT CAST(\"store_id\" AS VARCHAR(175))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    sql(query)
        .withOracleModifiedTypeSystem()
        .ok(expectedOracle);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7563">[CALCITE-7563]
   * Oracle dialect generates invalid CAST to VARCHAR without precision</a>. */
  @Test void testCastVarcharWithoutPrecisionOracle() {
    final String query = "select cast(\"store_id\" as VARCHAR)\n"
        + " from \"expense_fact\"";
    final String expected = "SELECT CAST(\"store_id\" AS VARCHAR(4000))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    final String expectedModifiedTypeSystem = "SELECT CAST(\"store_id\" AS VARCHAR(512))\n"
        + "FROM \"foodmart\".\"expense_fact\"";
    sql(query)
        .withOracle().ok(expected)
        .withOracleModifiedTypeSystem().ok(expectedModifiedTypeSystem);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1174">[CALCITE-1174]
   * When generating SQL, translate SUM0(x) to COALESCE(SUM(x), 0)</a>. */
  @Test void testSum0BecomesCoalesce() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(b.groupKey(),
            b.aggregateCall(SqlStdOperatorTable.SUM0, b.field(3))
                .as("s"))
        .build();
    final String expectedMysql = "SELECT COALESCE(SUM(`MGR`), 0) AS `s`\n"
        + "FROM `scott`.`EMP`";
    final String expectedPostgresql = "SELECT COALESCE(SUM(\"MGR\"), 0) AS \"s\"\n"
        + "FROM \"scott\".\"EMP\"";
    relFn(relFn)
        .withPostgresql().ok(expectedPostgresql)
        .withMysql().ok(expectedMysql);
  }

  /** As {@link #testSum0BecomesCoalesce()} but for windowed aggregates. */
  @Test void testWindowedSum0BecomesCoalesce() {
    final String query = "select\n"
        + "  AVG(\"net_weight\") OVER (order by \"product_id\" rows 3 preceding)\n"
        + "from \"foodmart\".\"product\"";
    final String expectedPostgresql = "SELECT CASE WHEN (COUNT(\"net_weight\")"
        + " OVER (ORDER BY \"product_id\" ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)) > 0 "
        + "THEN COALESCE(SUM(\"net_weight\")"
        + " OVER (ORDER BY \"product_id\" ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 0)"
        + " ELSE NULL END / (COUNT(\"net_weight\")"
        + " OVER (ORDER BY \"product_id\" ROWS BETWEEN 3 PRECEDING AND CURRENT ROW))\n"
        + "FROM \"foodmart\".\"product\"";

    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(ProjectOverSumToSum0Rule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules =
        RuleSets.ofList(CoreRules.PROJECT_OVER_SUM_TO_SUM0_RULE);

    sql(query).withPostgresql().optimize(rules, hepPlanner).ok(expectedPostgresql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8082">[CALCITE-8082]
   * ProjectOverSumToSum0Rule incorrectly converts nullable windowed SUM
   * calls to SUM0</a>.
   *
   * <p>Only the last SUM is guaranteed to see a non-null value.
   * The first may see a null, and the second has an empty frame. */
  @Test void testNullableWindowedSum() {
    final Function<RelBuilder, RelNode> relFn = b -> {
      b.values(new String[]{"x"}, null, 5);
      final RelBuilder.OverCall sumOne =
          b.sum(b.literal(1)).over().rowsBetween(b.currentRow(), b.currentRow());
      return b.project(
          b.sum(b.field("x")).over().rowsBetween(b.currentRow(), b.currentRow()).as("s"),
          sumOne.exclude(RexWindowExclusion.EXCLUDE_CURRENT_ROW).as("e"),
          sumOne.as("n")).build();
    };
    final String expected =
        "SELECT SUM(\"x\") OVER (ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS \"s\", "
        + "SUM(1) OVER (ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW) AS \"e\", "
        + "COALESCE(SUM(1) OVER (ROWS BETWEEN CURRENT ROW AND CURRENT ROW), 0) AS \"n\"\n"
        + "FROM (VALUES (NULL),\n(5)) AS \"t\" (\"x\")";
    relFn(relFn).withPostgresql()
        .optimize(RuleSets.ofList(CoreRules.PROJECT_OVER_SUM_TO_SUM0_RULE), null)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6436">[CALCITE-6436]
   * JDBC adapter generates SQL missing parentheses when comparing 3 values with
   * the same precedence like (a=b)=c</a>. */
  @Test void testMissingParenthesesWithCondition1() {
    final String query = "select \"product_id\" from \"foodmart\".\"product\" where "
        + "(\"product_id\" = 0) = (\"product_class_id\" = 0)";
    final String expectedQuery = "SELECT \"product_id\"\nFROM \"foodmart\".\"product\"\nWHERE "
        + "(\"product_id\" = 0) = (\"product_class_id\" = 0)";
    sql(query)
        .ok(expectedQuery);
  }

  @Test void testMissingParenthesesWithCondition2() {
    final String query = "select \"product_id\" from \"foodmart\".\"product\" where"
        + " (\"product_id\" = 0) in (select \"product_id\" = 0 from \"foodmart\".\"product\")";
    final String expectedQuery = "SELECT \"product_id\"\nFROM \"foodmart\".\"product\"\n"
        + "WHERE (\"product_id\" = 0) IN "
        + "(SELECT \"product_id\" = 0\nFROM \"foodmart\".\"product\")";
    sql(query)
        .ok(expectedQuery);
  }

  @Test void testMissingParenthesesWithProject() {
    final String query = "select (\"product_id\" = 0) = (\"product_class_id\" = 0) "
        + "from \"foodmart\".\"product\"";
    final String expectedQuery = "SELECT (\"product_id\" = 0) = (\"product_class_id\" = 0)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
        .ok(expectedQuery);
  }

  @Test void testMissingParenthesesWithSubquery1() {
    final String query = "select (\"product_id\" in "
        + "(select \"product_class_id\" from \"foodmart\".\"product\")) in\n"
        + "       (select \"product_class_id\" = 0 from \"foodmart\".\"product\")\n"
        + "from \"foodmart\".\"product\"";
    final String expectedQuery = "SELECT (\"product_id\" IN "
        + "(SELECT \"product_class_id\"\nFROM \"foodmart\".\"product\")) "
        + "IN (SELECT \"product_class_id\" = 0\nFROM \"foodmart\".\"product\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
        .withConfig(c -> c.withExpand(false))
        .ok(expectedQuery);
  }

  @Test void testMissingParenthesesWithSubquery2() {
    final String query = "select (\"product_id\" not in "
        + "(select \"product_class_id\" from \"foodmart\".\"product\")) in\n"
        + "       (select \"product_class_id\" = 0 from \"foodmart\".\"product\")\n"
        + "from \"foodmart\".\"product\"";
    final String expectedQuery = "SELECT (\"product_id\" NOT IN "
        + "(SELECT \"product_class_id\"\nFROM \"foodmart\".\"product\")) "
        + "IN (SELECT \"product_class_id\" = 0\nFROM \"foodmart\".\"product\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
        .withConfig(c -> c.withExpand(false))
        .ok(expectedQuery);
  }

  @Test void testMissingParenthesesWithSubquery3() {
    final String query = "select \"product_id\"\n"
        + "from \"foodmart\".\"product\"\n"
        + "where (\"product_id\" not in\n"
        + "       (select \"product_class_id\" from \"foodmart\".\"product\"))\n"
        + "          in (select \"product_class_id\" = 0 from \"foodmart\".\"product\")";
    final String expectedQuery = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE (\"product_id\" NOT IN "
        + "(SELECT \"product_class_id\"\nFROM \"foodmart\".\"product\")) "
        + "IN (SELECT \"product_class_id\" = 0\nFROM \"foodmart\".\"product\")";
    sql(query)
        .withConfig(c -> c.withExpand(false))
        .ok(expectedQuery);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5955">[CALCITE-5955]
   * BigQuery PERCENTILE functions are unparsed incorrectly</a>. */
  @Test void testPercentileContWindow() {
    final String partitionQuery = "select percentile_cont(\"product_id\", 0.5)\n"
        + "over(partition by \"product_id\")\n"
        + "from \"foodmart\".\"product\"";
    final String expectedPartition = "SELECT PERCENTILE_CONT(product_id, 0.5) "
        + "OVER (PARTITION BY product_id)\n"
        + "FROM foodmart.product";
    final String query = "select percentile_cont(\"product_id\", 0.5) over()\n"
        + "from \"foodmart\".\"product\"";
    final String expectedQuery = "SELECT PERCENTILE_CONT(product_id, 0.5) OVER ()\n"
        + "FROM foodmart.product";
    sql(partitionQuery).withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).ok(expectedPartition);
    sql(query).withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).ok(expectedQuery);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5955">[CALCITE-5955]
   * BigQuery PERCENTILE functions are unparsed incorrectly</a>. */
  @Test void testPercentileDiscWindowFrameClause() {
    final String partitionQuery = "select percentile_disc(\"product_id\", 0.5)\n"
        + "over(partition by \"product_id\")\n"
        + "from \"foodmart\".\"product\"";
    final String expectedPartition = "SELECT PERCENTILE_DISC(product_id, 0.5) "
        + "OVER (PARTITION BY product_id)\n"
        + "FROM foodmart.product";
    final String query = "select percentile_disc(\"product_id\", 0.5) over()\n"
        + "from \"foodmart\".\"product\"";
    final String expectedQuery = "SELECT PERCENTILE_DISC(product_id, 0.5) OVER ()\n"
        + "FROM foodmart.product";
    sql(partitionQuery).withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).ok(expectedPartition);
    sql(query).withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).ok(expectedQuery);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2722">[CALCITE-2722]
   * SqlImplementor createLeftCall method throws StackOverflowError</a>. */
  @Test void testStack() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(
                IntStream.range(1, 10000)
                    .mapToObj(i -> b.equals(b.field("EMPNO"), b.literal(i)))
                    .collect(Collectors.toList())))
        .build();
    final SqlDialect dialect = DatabaseProduct.CALCITE.getDialect();
    final RelNode root = relFn.apply(relBuilder());
    final RelToSqlConverter converter = new RelToSqlConverter(dialect);
    final SqlNode sqlNode = converter.visitRoot(root).asStatement();
    final String sqlString = sqlNode.accept(new SqlShuttle())
        .toSqlString(dialect).getSql();
    assertThat(sqlString, notNullValue());
  }

  @Test void testAntiJoin() {
    final RelBuilder builder = relBuilder();
    final RelNode root = builder
        .scan("DEPT")
        .scan("EMP")
        .join(
            JoinRelType.ANTI, builder.equals(
              builder.field(2, 1, "DEPTNO"),
              builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE NOT EXISTS (SELECT 1\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\")";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4491">[CALCITE-4491]
   * Aggregation of window function produces invalid SQL for PostgreSQL</a>. */
  @Test void testAggregatedWindowFunction() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(b.field("SAL"))
        .project(
            b.aggregateCall(SqlStdOperatorTable.RANK)
                .over()
                .orderBy(b.field("SAL"))
                .rowsUnbounded()
                .allowPartial(true)
                .nullWhenCountZero(false)
                .as("rank"))
        .as("t")
        .aggregate(b.groupKey(),
            b.count(b.field("t", "rank")).distinct().as("c"))
        .filter(
            b.call(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL,
                b.field("c"), b.literal(10)))
        .build();

    // PostgreSQL does not not support nested aggregations
    final String expectedPostgresql =
        "SELECT COUNT(DISTINCT \"rank\") AS \"c\"\n"
        + "FROM (SELECT RANK() OVER (ORDER BY \"SAL\") AS \"rank\"\n"
        + "FROM \"scott\".\"EMP\") AS \"t\"\n"
        + "HAVING COUNT(DISTINCT \"rank\") >= 10";
    relFn(relFn).withPostgresql().ok(expectedPostgresql);

    // Oracle does support nested aggregations
    final String expectedOracle =
        "SELECT COUNT(DISTINCT RANK() OVER (ORDER BY \"SAL\")) \"c\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "HAVING COUNT(DISTINCT RANK() OVER (ORDER BY \"SAL\")) >= 10";
    relFn(relFn).withOracle().ok(expectedOracle);
  }

  /** Tests that RelToSqlConverter keeps a sub-query when the FILTER or the
   * WITHIN GROUP sort key of an aggregate call is a column that contains a
   * windowed aggregate. If the converter writes the expression of that column
   * in place of the column, the generated query has a window function in the
   * FILTER or in the sort key, which is not valid. */
  @Test void testAggregateFilterAndSortOnWindowFunction() {
    // Equivalent SQL:
    //   SELECT COUNT(*) FILTER (WHERE f) AS c
    //   FROM (SELECT ROW_NUMBER() OVER (ORDER BY sal) > 1 AS f
    //     FROM emp) AS t
    final Function<RelBuilder, RelNode> filterFn = b -> b
        .scan("EMP")
        .project(
            b.alias(
                b.greaterThan(
                    b.aggregateCall(SqlStdOperatorTable.ROW_NUMBER)
                        .over()
                        .orderBy(b.field("SAL"))
                        .toRex(),
                    b.literal(1)),
                "F"))
        .aggregate(b.groupKey(), b.count().filter(b.field("F")).as("C"))
        .build();
    // PostgreSQL does not allow a window function in FILTER.
    // The expected query was run on PostgreSQL 14, with "scott"."EMP"
    // changed to a table emp, and gives 13.
    final String expectedPostgresql = "SELECT COUNT(*) FILTER (WHERE \"F\") AS \"C\"\n"
        + "FROM (SELECT (ROW_NUMBER() OVER (ORDER BY \"SAL\")) > 1 AS \"F\"\n"
        + "FROM \"scott\".\"EMP\") AS \"t\"";
    relFn(filterFn).withPostgresql().ok(expectedPostgresql);

    // Equivalent SQL:
    //   SELECT LISTAGG(ename) WITHIN GROUP (ORDER BY r DESC) AS l
    //   FROM (SELECT ename, ROW_NUMBER() OVER (ORDER BY sal) AS r
    //     FROM emp) AS t
    final Function<RelBuilder, RelNode> sortFn = b -> b
        .scan("EMP")
        .project(b.field("ENAME"),
            b.alias(
                b.aggregateCall(SqlStdOperatorTable.ROW_NUMBER)
                    .over()
                    .orderBy(b.field("SAL"))
                    .toRex(),
                "R"))
        .aggregate(b.groupKey(),
            b.aggregateCall(SqlStdOperatorTable.LISTAGG, b.field("ENAME"))
                .sort(b.desc(b.field("R")))
                .as("L"))
        .build();
    // MySQL does not allow a window function in an aggregate function.
    final String expectedMysql = "SELECT GROUP_CONCAT(`ENAME` "
        + "ORDER BY `R` IS NULL DESC, `R` DESC) AS `L`\n"
        + "FROM (SELECT `ENAME`, "
        + "ROW_NUMBER() OVER (ORDER BY `SAL` IS NULL, `SAL`) AS `R`\n"
        + "FROM `scott`.`EMP`) AS `t`";
    relFn(sortFn).withMysql().ok(expectedMysql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7655">[CALCITE-7655]
   * RelToSqlConverter incorrectly removes a subquery when grouping by a window function
   * result</a>. */
  @Test void testGroupByWindowFunction() {
    final String query = "SELECT \"EMPNO\", \"row_number\", COUNT(*) AS \"c\"\n"
        + "FROM (\n"
        + "  SELECT \"EMPNO\",\n"
        + "    ROW_NUMBER() OVER (ORDER BY \"EMPNO\" NULLS FIRST) AS \"row_number\"\n"
        + "  FROM \"EMP\") AS \"t\"\n"
        + "GROUP BY \"EMPNO\", \"row_number\"";

    final String expectedMysql = "SELECT `EMPNO`, `row_number`, COUNT(*) AS `c`\n"
        + "FROM (SELECT `EMPNO`, ROW_NUMBER() OVER (ORDER BY `EMPNO`) AS `row_number`\n"
        + "FROM `SCOTT`.`EMP`) AS `t`\n"
        + "GROUP BY `EMPNO`, `row_number`";
    final String expectedOracle = "SELECT \"EMPNO\", \"row_number\", COUNT(*) \"c\"\n"
        + "FROM (SELECT \"EMPNO\", ROW_NUMBER() OVER (ORDER BY \"EMPNO\" NULLS FIRST)"
        + " \"row_number\"\n"
        + "FROM \"SCOTT\".\"EMP\") \"t\"\n"
        + "GROUP BY \"EMPNO\", \"row_number\"";
    final String expectedPostgresql =
        "SELECT \"EMPNO\", \"row_number\", COUNT(*) AS \"c\"\n"
        + "FROM (SELECT \"EMPNO\", ROW_NUMBER() OVER (ORDER BY \"EMPNO\" NULLS FIRST)"
        + " AS \"row_number\"\n"
        + "FROM \"SCOTT\".\"EMP\") AS \"t\"\n"
        + "GROUP BY \"EMPNO\", \"row_number\"";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql);
  }

  @Test void testSemiJoin() {
    final RelBuilder builder = relBuilder();
    final RelNode root = builder
        .scan("DEPT")
        .scan("EMP")
        .join(
            JoinRelType.SEMI, builder.equals(
              builder.field(2, 1, "DEPTNO"),
              builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\")";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  @Test void testSemiJoinFilter() {
    final RelBuilder builder = relBuilder();
    final RelNode root = builder
        .scan("DEPT")
        .scan("EMP")
        .filter(
            builder.call(SqlStdOperatorTable.GREATER_THAN,
              builder.field("EMPNO"),
              builder.literal((short) 10)))
        .join(
            JoinRelType.SEMI, builder.equals(
            builder.field(2, 1, "DEPTNO"),
            builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"EMPNO\" > 10) AS \"t\"\n"
        + "WHERE \"DEPT\".\"DEPTNO\" = \"t\".\"DEPTNO\")";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  @Test void testSemiJoinProject() {
    final RelBuilder builder = relBuilder();
    final RelNode root = builder
        .scan("DEPT")
        .scan("EMP")
        .project(
            builder.field(builder.peek().getRowType().getField("EMPNO", false, false).getIndex()),
            builder.field(builder.peek().getRowType().getField("DEPTNO", false, false).getIndex()))
        .join(
            JoinRelType.SEMI, builder.equals(
              builder.field(2, 1, "DEPTNO"),
              builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (SELECT \"EMPNO\", \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\") AS \"t\"\n"
        + "WHERE \"DEPT\".\"DEPTNO\" = \"t\".\"DEPTNO\")";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6785">[CALCITE-6785]
   * RelToSqlConverter generate wrong sql when UNNEST has a correlate variable</a>. */
  @Test void testUnnestWithCorrelate() {
    final String sql = "SELECT\n"
        + "    \"department_id\",\n"
        + "    SPLIT (\"department_description\", ','),\n"
        + "    UNNESTVALUES AS UNNESTALIAS\n"
        + "FROM\n"
        + "    \"foodmart\".\"department\",\n"
        + "    UNNEST(SPLIT (\"department_description\", ',')) AS UNNESTVALUES";

    final String expected = "SELECT \"$cor1\".\"department_id\", "
        + "SPLIT(\"$cor1\".\"department_description\", ','), \"t10\".\"$f2\" AS \"UNNESTALIAS\"\n"
        + "FROM (SELECT \"department_id\", \"department_description\", "
        + "SPLIT(\"department_description\", ',') AS \"$f2\"\n"
        + "FROM \"foodmart\".\"department\") AS \"$cor1\",\n"
        + "LATERAL UNNEST((SELECT \"$cor1\".\"$f2\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\"))) AS \"t10\" (\"$f2\")";
    sql(sql).withLibrary(SqlLibrary.BIG_QUERY).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6833">[CALCITE-6833]
   * JDBC adapter generates invalid table alias for semi-join in UNION</a>. */
  @Test void testUnionUnderSemiJoinNode() {
    final RelBuilder builder = relBuilder();
    final RelNode base = builder
        .scan("EMP")
        .scan("EMP")
        .union(true)
        .build();
    final RelNode root = builder
        .push(base)
        .scan("DEPT")
        .join(
            JoinRelType.SEMI, builder.equals(
                builder.field(2, 1, "DEPTNO"),
                builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPTNO\"\n"
        + "FROM (SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "UNION ALL\n"
        + "SELECT *\n"
        + "FROM \"scott\".\"EMP\") AS \"t\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE \"t\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\")";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  @Test void testSemiNestedJoin() {
    final RelBuilder builder = relBuilder();
    final RelNode base = builder
        .scan("EMP")
        .scan("EMP")
        .join(
            JoinRelType.INNER, builder.equals(
              builder.field(2, 0, "EMPNO"),
              builder.field(2, 1, "EMPNO")))
        .build();
    final RelNode root = builder
        .scan("DEPT")
        .push(base)
        .join(
            JoinRelType.SEMI, builder.equals(
              builder.field(2, 1, "DEPTNO"),
              builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"EMP\" AS \"EMP0\" ON \"EMP\".\"EMPNO\" = \"EMP0\".\"EMPNO\"\n"
        + "WHERE \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\")";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5394">[CALCITE-5394]
   * RelToSql converter fails when semi-join is under a join node</a>. */
  @Test void testSemiJoinUnderJoin() {
    final RelBuilder builder = relBuilder();
    final RelNode base = builder
        .scan("EMP")
        .scan("EMP")
        .join(
            JoinRelType.SEMI, builder.equals(
                builder.field(2, 0, "EMPNO"),
                builder.field(2, 1, "EMPNO")))
        .build();
    final RelNode root = builder
        .scan("DEPT")
        .push(base)
        .join(
            JoinRelType.INNER, builder.equals(
                builder.field(2, 1, "DEPTNO"),
                builder.field(2, 0, "DEPTNO")))
        .project(builder.field("DEPTNO"))
        .build();
    final String expectedSql = "SELECT \"DEPT\".\"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "INNER JOIN (SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM \"scott\".\"EMP\" AS \"EMP0\"\n"
        + "WHERE \"EMP\".\"EMPNO\" = \"EMP0\".\"EMPNO\")) AS \"t\" ON \"DEPT\".\"DEPTNO\" = \"t\""
        + ".\"DEPTNO\"";
    assertThat(toSql(root), isLinux(expectedSql));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7207">[CALCITE-7207]
   * Semi Join RelNode cannot be translated into correct MySQL SQL</a>. */
  @Test void testSemiJoinMysqlNoExtraAlias() {
    final RelBuilder builder = relBuilder();
    // Create the left side
    RelNode leftSubBase = builder
        .scan("EMP")
        .project(builder.field("EMPNO"))
        .build();
    RelNode leftJoin = builder
        .push(leftSubBase)
        .scan("EMP")
        .join(
            JoinRelType.INNER, builder.equals(
            builder.field(2, 0, "EMPNO"),
            builder.field(2, 1, "EMPNO")))
        .project(builder.field(0), builder.field(1))
        .build();

    // Create the right side
    RelNode rightSubBase = builder
        .scan("EMP")
        .project(builder.field("EMPNO"))
        .build();
    RelNode rightJoin = builder
        .push(rightSubBase)
        .scan("EMP")
        .join(
            JoinRelType.INNER, builder.equals(
            builder.field(2, 0, "EMPNO"),
            builder.field(2, 1, "EMPNO")))
        .project(builder.field(0), builder.field(1))
        .build();

    // Top-level SEMI join
    final RelNode root = builder
        .push(leftJoin)
        .push(rightJoin)
        .join(
            JoinRelType.SEMI,
            builder.and(
                builder.equals(builder.field(2, 1, "EMPNO"), builder.field(2, 0, "EMPNO")),
                builder.call(SqlStdOperatorTable.LESS_THAN,
                    builder.field(2, 1, "EMPNO"), builder.field(2, 0, "EMPNO"))))
        .project(builder.field(0), builder.field(1))
        .build();

    final String expected = "SELECT \"t\".\"EMPNO\", \"EMP0\".\"EMPNO\" AS \"EMPNO0\"\n"
        + "FROM (SELECT \"EMPNO\"\n"
        + "FROM \"scott\".\"EMP\") AS \"t\"\n"
        + "INNER JOIN \"scott\".\"EMP\" AS \"EMP0\" ON \"t\".\"EMPNO\" = \"EMP0\".\"EMPNO\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (SELECT \"t1\".\"EMPNO\", \"EMP2\".\"EMPNO\" AS \"EMPNO0\"\n"
        + "FROM (SELECT \"EMPNO\"\nFROM \"scott\".\"EMP\") AS \"t1\"\n"
        + "INNER JOIN \"scott\".\"EMP\" AS \"EMP2\""
        + " ON \"t1\".\"EMPNO\" = \"EMP2\".\"EMPNO\") AS \"t2\"\n"
        + "WHERE \"t\".\"EMPNO\" = \"t2\".\"EMPNO\" AND \"t\".\"EMPNO\" > \"t2\".\"EMPNO\")";
    assertThat(toSql(root), isLinux(expected));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2792">[CALCITE-2792]
   * StackOverflowError while evaluating filter with large number of OR
   * conditions</a>. */
  @Test void testBalancedBinaryCall() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.and(
                b.or(IntStream.range(0, 4)
                    .mapToObj(i -> b.equals(b.field("EMPNO"), b.literal(i)))
                    .collect(Collectors.toList())),
                b.or(IntStream.range(5, 8)
                    .mapToObj(i -> b.equals(b.field("DEPTNO"), b.literal(i)))
                    .collect(Collectors.toList()))))
        .build();
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"EMPNO\" IN (0, 1, 2, 3) AND \"DEPTNO\" IN (5, 6, 7)";
    relFn(relFn).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4716">[CALCITE-4716]
   * ClassCastException converting SARG in RelNode to SQL</a>. */
  @Test void testSargConversion() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(
              b.and(b.greaterThanOrEqual(b.field("EMPNO"), b.literal(10)),
                b.lessThan(b.field("EMPNO"), b.literal(12))),
              b.and(b.greaterThanOrEqual(b.field("EMPNO"), b.literal(6)),
                b.lessThan(b.field("EMPNO"), b.literal(8)))))
        .build();
    final RuleSet rules = RuleSets.ofList(CoreRules.FILTER_TO_CALC);
    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"EMPNO\" >= 6 AND \"EMPNO\" < 8 OR \"EMPNO\" >= 10 AND \"EMPNO\" < 12";
    relFn(relFn).optimize(rules, null).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4632">[CALCITE-4632]
   * Find the least restrictive datatype for SARG</a>. */
  @Test void testLeastRestrictiveTypeForSargMakeIn() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(b.isNull(b.field("COMM")),
                  b.in(
                  b.field("COMM"),
                  b.literal(new BigDecimal("1.0")), b.literal(new BigDecimal("20000.0")))))
        .build();

    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IS NULL OR \"COMM\" IN (1.0, 20000.0)";
    relFn(relFn).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4632">[CALCITE-4632]
   * Find the least restrictive datatype for SARG</a>. */
  @Test void testLeastRestrictiveTypeForSargMakeBetween() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.or(b.isNull(b.field("COMM")),
                b.between(
                    b.field("COMM"),
                    b.literal(
                        new BigDecimal("1.0")), b.literal(new BigDecimal("20000.0")))))
        .build();

    final String expected = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"COMM\" IS NULL OR \"COMM\" >= 1.0 AND \"COMM\" <= 20000.0";

    relFn(relFn).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1946">[CALCITE-1946]
   * JDBC adapter should generate sub-SELECT if dialect does not support nested
   * aggregate functions</a>. */
  @Test void testNestedAggregates() {
    // PostgreSQL, MySQL, Vertica do not support nested aggregate functions, so
    // for these, the JDBC adapter generates a SELECT in the FROM clause.
    // Oracle can do it in a single SELECT.
    final String query = "select\n"
        + "    SUM(\"net_weight1\") as \"net_weight_converted\"\n"
        + "  from ("
        + "    select\n"
        + "       SUM(\"net_weight\") as \"net_weight1\"\n"
        + "    from \"foodmart\".\"product\"\n"
        + "    group by \"product_id\")";
    final String expectedOracle = "SELECT SUM(SUM(\"net_weight\")) \"net_weight_converted\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_id\"";
    final String expectedMysql = "SELECT SUM(`net_weight1`) AS `net_weight_converted`\n"
        + "FROM (SELECT SUM(`net_weight`) AS `net_weight1`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_id`) AS `t1`";
    final String expectedPostgresql = "SELECT SUM(\"net_weight1\") AS \"net_weight_converted\"\n"
        + "FROM (SELECT SUM(\"net_weight\") AS \"net_weight1\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_id\") AS \"t1\"";
    final String expectedVertica = expectedPostgresql;
    final String expectedBigQuery = "SELECT SUM(net_weight1) AS net_weight_converted\n"
        + "FROM (SELECT SUM(net_weight) AS net_weight1\n"
        + "FROM foodmart.product\n"
        + "GROUP BY product_id) AS t1";
    final String expectedHive = "SELECT SUM(`net_weight1`) `net_weight_converted`\n"
        + "FROM (SELECT SUM(`net_weight`) `net_weight1`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_id`) `t1`";
    final String expectedSpark = expectedHive;
    final String expectedExasol = expectedBigQuery;
    final String expectedStarRocks = "SELECT SUM(`net_weight1`) AS `net_weight_converted`\n"
        + "FROM (SELECT SUM(`net_weight`) AS `net_weight1`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_id`) AS `t1`";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withExasol().ok(expectedExasol)
        .withHive().ok(expectedHive)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql)
        .withSpark().ok(expectedSpark)
        .withVertica().ok(expectedVertica)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7838">[CALCITE-7838]
   * HsqldbSqlDialect incorrectly claims to support nested aggregations</a>.
   *
   * <p>The inner aggregate is wrapped in an expression, so the outer aggregate
   * must read it from a sub-SELECT on dialects that do not support nested
   * aggregate functions. Oracle can do it in a single SELECT. */
  @Test void testNestedAggregatesOverExpression() {
    final String query = "select\n"
        + "    SUM(\"net_weight1\") as \"net_weight_converted\"\n"
        + "  from ("
        + "    select\n"
        + "       SUM(\"net_weight\") + 1 as \"net_weight1\"\n"
        + "    from \"foodmart\".\"product\"\n"
        + "    group by \"product_id\")";
    final String expectedOracle =
        "SELECT SUM(SUM(\"net_weight\") + 1) \"net_weight_converted\"\n"
            + "FROM \"foodmart\".\"product\"\n"
            + "GROUP BY \"product_id\"";
    final String expectedHsqldb =
        "SELECT SUM(net_weight1) AS net_weight_converted\n"
            + "FROM (SELECT SUM(net_weight) + 1 AS net_weight1\n"
            + "FROM foodmart.product\n"
            + "GROUP BY product_id) AS t1";
    sql(query)
        .withOracle().ok(expectedOracle)
        .withHsqldb().ok(expectedHsqldb);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2628">[CALCITE-2628]
   * JDBC adapter throws NullPointerException while generating GROUP BY query
   * for MySQL</a>.
   *
   * <p>MySQL does not support nested aggregates, so {@link RelToSqlConverter}
   * performs some extra checks, looking for aggregates in the input
   * sub-query, and these would fail with {@code NullPointerException}
   * and {@code ClassCastException} in some cases. */
  @Test void testNestedAggregatesMySqlTable() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(b.groupKey(),
            b.count(false, "c", b.field(3)))
        .build();
    final String expectedSql = "SELECT COUNT(`MGR`) AS `c`\n"
        + "FROM `scott`.`EMP`";
    relFn(relFn).withMysql().ok(expectedSql);
  }

  /** As {@link #testNestedAggregatesMySqlTable()}, but input is a sub-query,
   * not a table. */
  @Test void testNestedAggregatesMySqlStar() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.equals(b.field("DEPTNO"), b.literal(10)))
        .aggregate(b.groupKey(),
            b.count(false, "c", b.field(3)))
        .build();
    final String expectedSql = "SELECT COUNT(`MGR`) AS `c`\n"
        + "FROM `scott`.`EMP`\n"
        + "WHERE `DEPTNO` = 10";
    relFn(relFn).withMysql().ok(expectedSql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3207">[CALCITE-3207]
   * Fail to convert Join RelNode with like condition to sql statement</a>.
   */
  @Test void testJoinWithLikeConditionRel2Sql() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .scan("DEPT")
        .join(JoinRelType.LEFT,
            b.and(
                b.equals(b.field(2, 0, "DEPTNO"),
                    b.field(2, 1, "DEPTNO")),
                b.call(SqlStdOperatorTable.LIKE,
                    b.field(2, 1, "DNAME"),
                    b.literal("ACCOUNTING"))))
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "LEFT JOIN \"scott\".\"DEPT\" "
        + "ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\" "
        + "AND \"DEPT\".\"DNAME\" LIKE 'ACCOUNTING'";
    relFn(relFn).ok(expectedSql);
  }

  @Test void testSelectQueryWithGroupByAndProjectList1() {
    String query = "select count(*) from \"product\"\n"
        + "group by \"product_class_id\", \"product_id\"";

    final String expected = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\", \"product_id\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithGroupByHaving() {
    String query = "select count(*) from \"product\" group by \"product_class_id\","
        + " \"product_id\"  having \"product_id\"  > 10";
    final String expected = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\", \"product_id\"\n"
        + "HAVING \"product_id\" > 10";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1665">[CALCITE-1665]
   * Aggregates and having cannot be combined</a>. */
  @Test void testSelectQueryWithGroupByHaving2() {
    String query = " select \"product\".\"product_id\",\n"
        + "    min(\"sales_fact_1997\".\"store_id\")\n"
        + "    from \"product\"\n"
        + "    inner join \"sales_fact_1997\"\n"
        + "    on \"product\".\"product_id\" = \"sales_fact_1997\".\"product_id\"\n"
        + "    group by \"product\".\"product_id\"\n"
        + "    having count(*) > 1";

    String expected = "SELECT \"product\".\"product_id\", "
        + "MIN(\"sales_fact_1997\".\"store_id\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "INNER JOIN \"foodmart\".\"sales_fact_1997\" "
        + "ON \"product\".\"product_id\" = \"sales_fact_1997\".\"product_id\"\n"
        + "GROUP BY \"product\".\"product_id\"\n"
        + "HAVING COUNT(*) > 1";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1665">[CALCITE-1665]
   * Aggregates and having cannot be combined</a>. */
  @Test void testSelectQueryWithGroupByHaving3() {
    String query = " select * from (select \"product\".\"product_id\",\n"
        + "    min(\"sales_fact_1997\".\"store_id\")\n"
        + "    from \"product\"\n"
        + "    inner join \"sales_fact_1997\"\n"
        + "    on \"product\".\"product_id\" = \"sales_fact_1997\".\"product_id\"\n"
        + "    group by \"product\".\"product_id\"\n"
        + "    having count(*) > 1) where \"product_id\" > 100";

    String expected = "SELECT *\n"
        + "FROM (SELECT \"product\".\"product_id\","
        + " MIN(\"sales_fact_1997\".\"store_id\") AS \"EXPR$1\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "INNER JOIN \"foodmart\".\"sales_fact_1997\" ON \"product\".\"product_id\" = \"sales_fact_1997\".\"product_id\"\n"
        + "GROUP BY \"product\".\"product_id\"\n"
        + "HAVING COUNT(*) > 1) AS \"t2\"\n"
        + "WHERE \"t2\".\"product_id\" > 100";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3811">[CALCITE-3811]
   * JDBC adapter generates SQL with invalid field names if Filter's row type
   * is different from its input</a>. */
  @Test void testHavingAlias() {
    final RelBuilder builder = relBuilder();
    builder.scan("EMP")
        .project(builder.alias(builder.field("DEPTNO"), "D"))
        .aggregate(builder.groupKey(builder.field("D")),
            builder.countStar("emps.count"))
        .filter(
            builder.lessThan(builder.field("emps.count"), builder.literal(2)));

    final LogicalFilter filter = (LogicalFilter) builder.build();
    assertThat(filter.getRowType().getFieldNames(),
        hasToString("[D, emps.count]"));

    // Create a LogicalAggregate similar to the input of filter, but with different
    // field names.
    final LogicalAggregate newAggregate =
        (LogicalAggregate) builder.scan("EMP")
            .project(builder.alias(builder.field("DEPTNO"), "D2"))
            .aggregate(builder.groupKey(builder.field("D2")),
                builder.countStar("emps.count"))
            .build();
    assertThat(newAggregate.getRowType().getFieldNames(),
        hasToString("[D2, emps.count]"));

    // Change filter's input. Its row type does not change.
    filter.replaceInput(0, newAggregate);
    assertThat(filter.getRowType().getFieldNames(),
        hasToString("[D, emps.count]"));

    final RelNode root =
        builder.push(filter)
            .project(builder.alias(builder.field("D"), "emps.deptno"))
            .build();
    final String expectedMysql = "SELECT `D2` AS `emps.deptno`\n"
        + "FROM (SELECT `DEPTNO` AS `D2`, COUNT(*) AS `emps.count`\n"
        + "FROM `scott`.`EMP`\n"
        + "GROUP BY `DEPTNO`\n"
        + "HAVING `emps.count` < 2) AS `t1`";
    final String expectedPostgresql = "SELECT \"DEPTNO\" AS \"emps.deptno\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\"\n"
        + "HAVING COUNT(*) < 2";
    final String expectedBigQuery = "SELECT D2 AS `emps.deptno`\n"
        + "FROM (SELECT DEPTNO AS D2, COUNT(*) AS `emps.count`\n"
        + "FROM scott.EMP\n"
        + "GROUP BY DEPTNO\n"
        + "HAVING `emps.count` < 2) AS t1";
    relFn(b -> root)
        .withBigQuery().ok(expectedBigQuery)
        .withMysql().ok(expectedMysql)
        .withPostgresql().ok(expectedPostgresql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3896">[CALCITE-3896]
   * JDBC adapter, when generating SQL, changes target of ambiguous HAVING
   * clause with a Project on Filter on Aggregate</a>.
   *
   * <p>The alias is ambiguous in dialects such as MySQL and BigQuery that
   * have {@link SqlConformance#isHavingAlias()} = true. When the HAVING clause
   * tries to reference a column, it sees the alias instead. */
  @Test void testHavingAliasSameAsColumnIgnoringCase() {
    checkHavingAliasSameAsColumn(true);
  }

  @Test void testHavingAliasSameAsColumn() {
    checkHavingAliasSameAsColumn(false);
  }

  private void checkHavingAliasSameAsColumn(boolean upperAlias) {
    final String alias = upperAlias ? "GROSS_WEIGHT" : "gross_weight";
    final String query = "select \"product_id\" + 1,\n"
        + "  sum(\"gross_weight\") as \"" + alias + "\"\n"
        + "from \"product\"\n"
        + "group by \"product_id\"\n"
        + "having sum(\"product\".\"gross_weight\") < 2.000E2";
    // PostgreSQL has isHavingAlias=false, case-sensitive=true
    final String expectedPostgresql = "SELECT \"product_id\" + 1,"
        + " SUM(\"gross_weight\") AS \"" + alias + "\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_id\"\n"
        + "HAVING SUM(\"gross_weight\") < 2.000E2";
    // MySQL has isHavingAlias=true, case-sensitive=true
    final String expectedMysql = "SELECT `product_id` + 1, `" + alias + "`\n"
        + "FROM (SELECT `product_id`, SUM(`gross_weight`) AS `" + alias + "`\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_id`\n"
        + "HAVING `" + alias + "` < 2.000E2) AS `t1`";
    // BigQuery has isHavingAlias=true, case-sensitive=false
    final String expectedBigQuery = upperAlias
        ? "SELECT product_id + 1, GROSS_WEIGHT\n"
            + "FROM (SELECT product_id, SUM(gross_weight) AS GROSS_WEIGHT\n"
            + "FROM foodmart.product\n"
            + "GROUP BY product_id\n"
            + "HAVING GROSS_WEIGHT < 2.000E2) AS t1"
        // Before [CALCITE-3896] was fixed, we got
        // "HAVING SUM(gross_weight) < 200) AS t1"
        // which on BigQuery gives you an error about aggregating aggregates
        : "SELECT product_id + 1, gross_weight\n"
            + "FROM (SELECT product_id, SUM(gross_weight) AS gross_weight\n"
            + "FROM foodmart.product\n"
            + "GROUP BY product_id\n"
            + "HAVING gross_weight < 2.000E2) AS t1";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withPostgresql().ok(expectedPostgresql)
        .withMysql().ok(expectedMysql);
  }

  @Test void testHaving4() {
    final String query = "select \"product_id\"\n"
        + "from (\n"
        + "  select \"product_id\", avg(\"gross_weight\") as agw\n"
        + "  from \"product\"\n"
        + "  where \"net_weight\" < 100\n"
        + "  group by \"product_id\")\n"
        + "where agw > 50\n"
        + "group by \"product_id\"\n"
        + "having avg(agw) > 60\n";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM (SELECT \"product_id\", AVG(\"gross_weight\") AS \"AGW\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"net_weight\" < CAST(100 AS DOUBLE)\n"
        + "GROUP BY \"product_id\"\n"
        + "HAVING AVG(\"gross_weight\") > CAST(50 AS DOUBLE)) AS \"t2\"\n"
        + "GROUP BY \"product_id\"\n"
        + "HAVING AVG(\"AGW\") > 6.00E1";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithOrderByClause() {
    String query = "select \"product_id\" from \"product\"\n"
        + "order by \"net_weight\"";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"net_weight\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithOrderByClause1() {
    String query =
        "select \"product_id\", \"net_weight\" from \"product\" order by \"net_weight\"";
    final String expected = "SELECT \"product_id\", \"net_weight\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"net_weight\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithTwoOrderByClause() {
    String query = "select \"product_id\" from \"product\"\n"
        + "order by \"net_weight\", \"gross_weight\"";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"net_weight\", \"gross_weight\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithAscDescOrderByClause() {
    String query = "select \"product_id\" from \"product\" "
        + "order by \"net_weight\" asc, \"gross_weight\" desc, \"low_fat\"";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"net_weight\", \"gross_weight\" DESC, \"low_fat\"";
    sql(query).ok(expected);
  }

  /** A dialect that doesn't treat integer literals in the ORDER BY as field
   * references. */
  private SqlDialect nonOrdinalDialect() {
    return new SqlDialect(SqlDialect.EMPTY_CONTEXT) {
      @Override public SqlConformance getConformance() {
        return SqlConformanceEnum.STRICT_99;
      }
    };
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5044">[CALCITE-5044]
   * JDBC adapter generates integer literal in ORDER BY, which some dialects
   * wrongly interpret as a reference to a field</a>. */
  @Test void testRewriteOrderByWithNumericConstants() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(b.literal(1), b.field(1), b.field(2), b.literal("23"),
            b.alias(b.literal(12), "col1"), b.literal(34))
        .sort(
            RelCollations.of(
                ImmutableList.of(
                    new RelFieldCollation(0), new RelFieldCollation(3), new RelFieldCollation(4),
                    new RelFieldCollation(1),
                    new RelFieldCollation(5, Direction.DESCENDING, NullDirection.LAST))))
        .project(b.field(2), b.field(1))
        .build();
    // Default dialect rewrite numeric constant keys to string literal in the order-by.
    // case1: numeric constant - rewrite it.
    // case2: string constant - no need rewrite it.
    // case3: wrap alias to numeric constant - rewrite it.
    // case4: wrap collation's info to numeric constant - rewrite it.
    relFn(relFn)
        .ok("SELECT \"JOB\", \"ENAME\"\n"
            + "FROM \"scott\".\"EMP\"\n"
            + "ORDER BY '1', '23', '12', \"ENAME\", '34' DESC NULLS LAST")
        .dialect(nonOrdinalDialect())
        .ok("SELECT JOB, ENAME\n"
            + "FROM scott.EMP\n"
            + "ORDER BY 1, '23', 12, ENAME, 34 DESC NULLS LAST");
  }

  @Test void testNoNeedRewriteOrderByConstantsForOver() {
    final String query = "select row_number() over "
        + "(order by 1 nulls last) from \"employee\"";
    // A constant ORDER BY key places every row in the same peer group, so it
    // is removed when the window is built, leaving an empty OVER clause.
    sql(query).ok("SELECT ROW_NUMBER() OVER ()\n"
        + "FROM \"foodmart\".\"employee\"");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5510">[CALCITE-5510]
   * RelToSqlConverter don't support sort by ordinal when sort by column is an expression</a>.
   */
  @Test void testOrderByOrdinalWithExpression() {
    final String query = "select \"product_id\", count(*) as \"c\"\n"
        + "from \"product\"\n"
        + "group by \"product_id\"\n"
        + "order by 2";
    final String ordinalExpected = "SELECT \"product_id\", COUNT(*) AS \"c\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_id\"\n"
        + "ORDER BY 2";
    final String nonOrdinalExpected = "SELECT product_id, COUNT(*) AS c\n"
        + "FROM foodmart.product\n"
        + "GROUP BY product_id\n"
        + "ORDER BY COUNT(*)";
    final String prestoExpected = "SELECT \"product_id\", COUNT(*) AS \"c\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_id\"\n"
        + "ORDER BY 2";
    final String trinoExpected = prestoExpected;
    sql(query)
        .ok(ordinalExpected)
        .dialect(nonOrdinalDialect())
        .ok(nonOrdinalExpected)
        .withPresto()
        .ok(prestoExpected)
        .withTrino()
        .ok(trinoExpected);
  }

  /**
   * Test case for the base case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6355">[CALCITE-6355]
   * RelToSqlConverter[ORDER BY] generates an incorrect order by when NULLS LAST is used in
   * non-projected</a>.
   */
  @Test void testOrderByOrdinalDesc() {
    String query = "select \"product_id\"\n"
                   + "from \"product\"\n"
                   + "where \"net_weight\" is not null\n"
                   + "group by \"product_id\""
                   + "order by MAX(\"net_weight\") desc";
    final String expected = "SELECT \"product_id\"\n"
                            + "FROM (SELECT \"product_id\", MAX(\"net_weight\") AS \"EXPR$1\"\n"
                            + "FROM \"foodmart\".\"product\"\n"
                            + "WHERE \"net_weight\" IS NOT NULL\n"
                            + "GROUP BY \"product_id\"\n"
                            + "ORDER BY 2 DESC) AS \"t3\"";
    sql(query).ok(expected);
  }

  /**
   * Test case for the problematic case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6355">[CALCITE-6355]
   * RelToSqlConverter[ORDER BY] generates an incorrect order by when NULLS LAST is used in
   * non-projected</a>.
   */
  @Test void testOrderByOrdinalDescNullsLast() {
    String query = "select \"product_id\"\n"
                   + "from \"product\"\n"
                   + "where \"net_weight\" is not null\n"
                   + "group by \"product_id\""
                   + "order by MAX(\"net_weight\") desc nulls last";
    final String expected = "SELECT \"product_id\"\n"
                            + "FROM (SELECT \"product_id\", MAX(\"net_weight\") AS \"EXPR$1\"\n"
                            + "FROM \"foodmart\".\"product\"\n"
                            + "WHERE \"net_weight\" IS NOT NULL\n"
                            + "GROUP BY \"product_id\"\n"
                            + "ORDER BY 2 DESC NULLS LAST) AS \"t3\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3440">[CALCITE-3440]
   * RelToSqlConverter does not properly alias ambiguous ORDER BY</a>. */
  @Test void testOrderByColumnWithSameNameAsAlias() {
    String query = "select \"product_id\" as \"p\",\n"
        + " \"net_weight\" as \"product_id\"\n"
        + "from \"product\"\n"
        + "order by 1";
    final String expected = "SELECT \"product_id\" AS \"p\","
        + " \"net_weight\" AS \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY 1";
    sql(query).ok(expected);
  }

  @Test void testOrderByColumnWithSameNameAsAlias2() {
    // We use ordinal "2" because the column name "product_id" is obscured
    // by alias "product_id".
    String query = "select \"net_weight\" as \"product_id\",\n"
        + "  \"product_id\" as \"product_id\"\n"
        + "from \"product\"\n"
        + "order by \"product\".\"product_id\"";
    final String expected = "SELECT \"net_weight\" AS \"product_id\","
        + " \"product_id\" AS \"product_id0\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY 2";
    final String expectedMysql = "SELECT `net_weight` AS `product_id`,"
        + " `product_id` AS `product_id0`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL, 2";
    sql(query).ok(expected)
        .withMysql().ok(expectedMysql);
  }

  @Test void testHiveSelectCharset() {
    String query = "select \"hire_date\", cast(\"hire_date\" as varchar(10)) "
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT `hire_date`, CAST(`hire_date` AS VARCHAR(10))\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query).withHive().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5885">[CALCITE-5885]
   * SqlNode#toSqlString() does not honor dialect's supportsCharSet() flag on nested types</a>.
   */
  @Test void testCastArrayCharset() {
    final String query = "select cast(array['a', 'b', 'c'] as varchar array)";
    final String expectedPostgresql = "SELECT CAST(ARRAY['a', 'b', 'c'] AS VARCHAR ARRAY)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query)
        .withHive().throws_("Hive dialect does not support cast to ARRAY")
        .withPostgresql().ok(expectedPostgresql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7056">[CALCITE-7056]
   * Convert RelNode to Sql failed when the RelNode includes quantify operators</a>.
   */
  @Test void testQuantifyOperatorsWithTypeCoercion() {
    final String query = "SELECT '1970-01-01 01:23:45'"
        + " = any (array[timestamp '1970-01-01 01:23:45',"
        + "timestamp '1970-01-01 01:23:46'])";
    final String expected = "SELECT TIMESTAMP '1970-01-01 01:23:45' ="
        + " SOME ARRAY[TIMESTAMP '1970-01-01 01:23:45', TIMESTAMP '1970-01-01 01:23:46']\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query).withCalcite().ok(expected);

    final String query1 = "SELECT 1, \"gross_weight\" < SOME(SELECT \"gross_weight\" "
        + "FROM \"foodmart\".\"product\") AS \"t\" "
        + "FROM \"foodmart\".\"product\"";
    final String expected1 = "SELECT 1, \"gross_weight\" < SOME (SELECT \"gross_weight\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t\"\nFROM \"foodmart\".\"product\"";
    sql(query1).withCalcite().ok(expected1);

    final String query2 = "SELECT 1 = SOME (ARRAY[2,3,null])";
    final String expected2 = "SELECT 1 = SOME ARRAY[2, 3, NULL]\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query2).withCalcite().ok(expected2);

    final String query3 =
        "WITH tb(a) as (VALUES "
            + "(ARRAY[timestamp '1970-01-01 01:23:45', timestamp '1970-01-01 01:23:46'])) "
            + "SELECT timestamp '1970-01-01 01:23:45' >= some (a) FROM tb";
    final String expected3 = "SELECT TIMESTAMP '1970-01-01 01:23:45'"
        + " >= SOME ARRAY[TIMESTAMP '1970-01-01 01:23:45', TIMESTAMP '1970-01-01 01:23:46']\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query3).withCalcite().ok(expected3);

    final String query4 = "SELECT 1.0 = SOME (VALUES (1.0), (2.0))";
    final String expected4 = "SELECT 1.0 IN "
        + "(SELECT *\nFROM (VALUES (1.0),\n(2.0)) AS \"t\" (\"EXPR$0\"))\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query4).withCalcite().ok(expected4);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7114">[CALCITE-7114]
   * Invalid unparse for cast to array type in Spark</a>.
   */
  @Test void testCastArraySpark() {
    final String query = "select cast(array['a','b','c']"
        + " as varchar array)";
    final String expectedSpark = "SELECT CAST(ARRAY ('a', 'b', 'c') AS ARRAY< STRING >)\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query)
        .withSpark().ok(expectedSpark);

    final String query1 = "select cast(array[array['a'], array['b'], array['c']]"
        + " as varchar array array)";
    final String expectedSpark1 =
        "SELECT CAST(ARRAY (ARRAY ('a'), ARRAY ('b'), ARRAY ('c')) AS ARRAY< ARRAY< STRING > >)\n"
            + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query1)
        .withSpark().ok(expectedSpark1);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7433">[CALCITE-7433]
   * Invalid unparse for cast to map type in Spark</a>.
   */
  @Test void testCastMapSpark() {
    final String query = "select cast(MAP['a',1,'b',2,'c',3]"
        + " as MAP<varchar,integer>)";
    final String expectedSpark =
        "SELECT CAST(MAP ('a', 1, 'b', 2, 'c', 3) AS MAP< STRING, INTEGER >)\n"
            + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query)
        .withSpark().ok(expectedSpark);

    final String query1 = "select cast(MAP['a',ARRAY[1,2,3]]"
        + " as MAP<varchar,integer array>)";
    final String expectedSpark1 =
        "SELECT CAST(MAP ('a', ARRAY (1, 2, 3)) AS MAP< STRING, ARRAY< INTEGER > >)\n"
            + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query1)
        .withSpark().ok(expectedSpark1);

    final String query2 = "select cast(MAP['a',ARRAY[1.0,2.0,3.0]]"
        + " as MAP<varchar,real array>)";
    final String expectedSpark2 =
        "SELECT CAST(MAP ('a', ARRAY (1.0, 2.0, 3.0)) AS MAP< STRING, ARRAY< REAL > >)\n"
            + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query2)
        .withSpark().ok(expectedSpark2);

    final String query3 = "select cast(MAP['a',MAP['b','c']]"
        + " as MAP<varchar,MAP<varchar,varchar>>)";
    final String expectedSpark3 =
        "SELECT CAST(MAP ('a', MAP ('b', 'c')) AS MAP< STRING, MAP< STRING, STRING > >)\n"
            + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query3)
        .withSpark().ok(expectedSpark3);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7055">[CALCITE-7055]
   * Invalid unparse for cast to array type in StarRocks</a>.
   */
  @Test void testCastArrayStarRocks() {
    final String query = "select cast(array['a','b','c']"
        + " as varchar array)";
    final String expectedStarRocks =
        "SELECT CAST(['a', 'b', 'c'] AS ARRAY< VARCHAR >)";
    sql(query).withStarRocks().ok(expectedStarRocks);

    final String query1 = "select cast(array[array['a'], array['b'], array['c']]"
        + " as varchar array array)";
    final String expectedStarRocks1 =
        "SELECT CAST([['a'],['b'],['c']] AS ARRAY< ARRAY< VARCHAR > >)";
    sql(query1).withStarRocks().ok(expectedStarRocks1);

    final String query2 = "select cast(array[MAP['a',1],MAP['b',2],MAP['c',3]]"
        + " as MAP<varchar,integer> array)";
    final String expectedStarRocks2 =
        "SELECT CAST([MAP { 'a' : 1 }, MAP { 'b' : 2 }, MAP { 'c' : 3 }]"
            + " AS ARRAY< MAP< VARCHAR, INT > >)";
    sql(query2).withStarRocks().ok(expectedStarRocks2);

    final String query3 = "select cast(MAP['a',ARRAY[1,2,3]]"
        + " as MAP<varchar,integer array>)";
    final String expectedStarRocks3 =
        "SELECT CAST(MAP { 'a' :[1, 2, 3] } AS MAP< VARCHAR, ARRAY< INT > >)";
    sql(query3).withStarRocks().ok(expectedStarRocks3);

    final String query4 = "select cast(MAP['a',ARRAY[1.0,2.0,3.0]]"
        + " as MAP<varchar,real array>)";
    final String expectedStarRocks4 =
        "SELECT CAST(MAP { 'a' :[1.0, 2.0, 3.0] } AS MAP< VARCHAR, ARRAY< FLOAT > >)";
    sql(query4).withStarRocks().ok(expectedStarRocks4);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7081">[CALCITE-7081]
   * Invalid unparse for cast to nested type in ClickHouse</a>.
   */
  @Test void testCastNestedClickHouse() {
    // All converted sql had been test passed in ClickHouse env.
    final String query = "select cast(array['a','b','c']"
        + " as varchar array)";
    final String expectedClickHouse =
        "SELECT CAST(array('a', 'b', 'c') AS Array(`String`))";
    sql(query).withClickHouse().ok(expectedClickHouse);

    final String query0 = "select cast(array['a','b','c',null]"
        + " as varchar array)";
    final String expectedClickHouse0 =
        "SELECT CAST(array('a', 'b', 'c', NULL) AS Array(`Nullable(String)`))";
    sql(query0).withClickHouse().ok(expectedClickHouse0);

    final String query1 = "select cast(array[array['a'], array['b'], array['c']]"
        + " as varchar array array)";
    final String expectedClickHouse1 =
        "SELECT CAST(array(array('a'), array('b'), array('c')) AS Array(Array(`String`)))";
    sql(query1).withClickHouse().ok(expectedClickHouse1);

    final String query2 = "select cast(array[MAP['a','1'],MAP['b','2'],MAP['c','3']]"
        + " as MAP<varchar,varchar> array)";
    final String expectedClickHouse2 =
        "SELECT CAST(array(map('a', '1'), map('b', '2'), map('c', '3'))"
            + " AS Array(Map(`String`, `String`)))";
    sql(query2).withClickHouse().ok(expectedClickHouse2);

    final String query3 = "select cast(MAP['a',ARRAY[1,2,3]]"
        + " as MAP<varchar,integer array>)";
    final String expectedClickHouse3 =
        "SELECT CAST(map('a', array(1, 2, 3)) AS Map(`String`, Array(`Int32`)))";
    sql(query3).withClickHouse().ok(expectedClickHouse3);

    final String query4 = "select cast(MAP['a',ARRAY[1.0,2.0,3.0]]"
        + " as MAP<varchar,real array>)";
    final String expectedClickHouse4 =
        "SELECT CAST(map('a', array(1.0, 2.0, 3.0)) AS Map(`String`, Array(`Float32`)))";
    sql(query4).withClickHouse().ok(expectedClickHouse4);

    final String query5 = "select cast(MAP['a',MAP['b','c']]"
        + " as MAP<varchar,MAP<varchar,varchar>>)";
    final String expectedClickHouse5 =
        "SELECT CAST(map('a', map('b', 'c')) AS Map(`String`, Map(`String`, `String`)))";
    sql(query5).withClickHouse().ok(expectedClickHouse5);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6088">[CALCITE-6088]
   * SqlItemOperator fails in RelToSqlConverter</a>. */
  @Test void testSqlItemOperator() {
    sql("SELECT foo[0].\"EXPR$1\" FROM (SELECT ARRAY[ROW('a', 'b')] AS foo)")
        .ok("SELECT ARRAY[ROW('a', 'b')][0].\"EXPR$1\"\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")");
    sql("SELECT foo['k'].\"EXPR$1\" FROM (SELECT MAP['k', ROW('a', 'b')] AS foo)")
        .ok("SELECT MAP['k', ROW('a', 'b')]['k'].\"EXPR$1\"\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")");
    sql("select\"books\"[0].\"title\" from \"authors\"")
        .schema(CalciteAssert.SchemaSpec.BOOKSTORE)
        .ok("SELECT \"books\"[0].\"title\"\n"
            + "FROM \"bookstore\".\"authors\"");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6344">[CALCITE-6344]
   * RelToSqlConverter invalid quotation for arrays and item operator
   * (ansi dialect)</a>. */
  @Test void testSqlItemOperator2() {
    sql("SELECT \"books\"[0].\"title\" from \"bookstore\".\"authors\"")
        .schema(CalciteAssert.SchemaSpec.BOOKSTORE)
        .withPostgresql()
        .ok("SELECT \"books\"[0].\"title\"\n"
            + "FROM \"bookstore\".\"authors\"");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3282">[CALCITE-3282]
   * HiveSqlDialect unparse Interger type as Int in order
   * to be compatible with Hive1.x</a>. */
  @Test void testHiveCastAsInt() {
    String query = "select cast( cast(\"employee_id\" as varchar) as int) "
        + "from \"foodmart\".\"reserve_employee\" ";
    final String expected = "SELECT `employee_id`\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query).withHive().ok(expected);
  }

  @Test void testBigQueryCast() {
    String query = "select cast(cast(\"employee_id\" as varchar) as bigint), "
            + "cast(cast(\"employee_id\" as varchar) as smallint), "
            + "cast(cast(\"employee_id\" as varchar) as tinyint), "
            + "cast(cast(\"employee_id\" as varchar) as integer), "
            + "cast(cast(\"employee_id\" as varchar) as float), "
            + "cast(cast(\"employee_id\" as varchar) as char), "
            + "cast(cast(\"employee_id\" as varchar) as binary), "
            + "cast(cast(\"employee_id\" as varchar) as varbinary), "
            + "cast(cast(\"employee_id\" as varchar) as timestamp), "
            + "cast(cast(\"employee_id\" as varchar) as double), "
            + "cast(cast(\"employee_id\" as varchar) as decimal), "
            + "cast(cast(\"employee_id\" as varchar) as date), "
            + "cast(cast(\"employee_id\" as varchar) as time), "
            + "cast(cast(\"employee_id\" as varchar) as boolean) "
            + "from \"foodmart\".\"reserve_employee\" ";
    final String expected = "SELECT CAST(employee_id AS INT64), "
            + "CAST(employee_id AS INT64), "
            + "CAST(employee_id AS INT64), "
            + "employee_id, "
            + "CAST(employee_id AS FLOAT64), "
            + "CAST(employee_id AS STRING), "
            + "CAST(CAST(employee_id AS STRING) AS BYTES), "
            + "CAST(CAST(employee_id AS STRING) AS BYTES), "
            // CAST('7369' AS TIMESTAMP) is an error,
            // but CAST(7369 AS TIMESTAMP) is 1970-01-01 00:00:07
            + "CAST(CAST(employee_id AS STRING) AS TIMESTAMP), "
            + "CAST(employee_id AS FLOAT64), "
            + "CAST(employee_id AS NUMERIC), "
            + "CAST(CAST(employee_id AS STRING) AS DATE), "
            + "CAST(CAST(employee_id AS STRING) AS TIME), "
            + "CAST(CAST(employee_id AS STRING) AS BOOL)\n"
            + "FROM foodmart.reserve_employee";
    sql(query).withBigQuery().ok(expected);
  }

  @Test void testBigQueryParseDatetimeFunctions() {
    String parseTime = "select parse_time('%I:%M:%S', '07:30:00')\n"
        + "from \"foodmart\".\"product\"\n";
    final String expectedTimestampTrunc =
        "SELECT PARSE_TIME('%I:%M:%S', '07:30:00')\n"
            + "FROM \"foodmart\".\"product\"";
    sql(parseTime).withLibrary(SqlLibrary.BIG_QUERY).ok(expectedTimestampTrunc);

    String parseDate = "select parse_date('%A %b %e %Y', 'Thursday Dec 25 2008')\n"
        + "from \"foodmart\".\"product\"\n";
    final String expectedParseDate =
        "SELECT PARSE_DATE('%A %b %e %Y', 'Thursday Dec 25 2008')\n"
            + "FROM \"foodmart\".\"product\"";
    sql(parseDate).withLibrary(SqlLibrary.BIG_QUERY).ok(expectedParseDate);

    String parseTimestamp =
        "select parse_timestamp('%a %b %e %I:%M:%S %Y', 'Thu Dec 25 07:30:00 2008')\n"
        + "from \"foodmart\".\"product\"\n";
    final String expectedParseTimestamp =
        "SELECT PARSE_TIMESTAMP('%a %b %e %I:%M:%S %Y', 'Thu Dec 25 07:30:00 2008')\n"
            + "FROM \"foodmart\".\"product\"";
    sql(parseTimestamp).withLibrary(SqlLibrary.BIG_QUERY).ok(expectedParseTimestamp);

    String parseDatetime =
        "select parse_datetime('%a %b %e %I:%M:%S %Y', 'Thu Dec 25 07:30:00 2008')\n"
        + "from \"foodmart\".\"product\"\n";
    final String expectedParseDatetime =
        "SELECT PARSE_DATETIME('%a %b %e %I:%M:%S %Y', 'Thu Dec 25 07:30:00 2008')\n"
            + "FROM \"foodmart\".\"product\"";
    sql(parseDatetime).withLibrary(SqlLibrary.BIG_QUERY).ok(expectedParseDatetime);
  }

  @Test void testBigQueryTimeTruncFunctions() {
    String timestampTrunc = "select timestamp_trunc(timestamp '2012-02-03 15:30:00', month)\n"
        + "from \"foodmart\".\"product\"\n";
    final String expectedTimestampTrunc =
        "SELECT TIMESTAMP_TRUNC(TIMESTAMP '2012-02-03 15:30:00', MONTH)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(timestampTrunc).withLibrary(SqlLibrary.BIG_QUERY).ok(expectedTimestampTrunc);

    String timeTrunc = "select time_trunc(time '15:30:00', minute)\n"
        + "from \"foodmart\".\"product\"\n";
    final String expectedTimeTrunc = "SELECT TIME_TRUNC(TIME '15:30:00', MINUTE)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(timeTrunc).withLibrary(SqlLibrary.BIG_QUERY).ok(expectedTimeTrunc);
  }

  @Test void testBigQueryDatetimeFormatFunctions() {
    final String formatTime = "select format_time('%H', time '12:45:30')\n"
        + "from \"foodmart\".\"product\"\n";
    final String formatDate = "select format_date('%b-%d-%Y', date '2012-02-03')\n"
        + "from \"foodmart\".\"product\"\n";
    final String formatTimestamp = "select format_timestamp('%b-%d-%Y',\n"
        + "    timestamp with local time zone '2012-02-03 12:30:40')\n"
        + "from \"foodmart\".\"product\"\n";
    final String formatDatetime = "select format_datetime('%R',\n"
        + "    timestamp '2012-02-03 12:34:34')\n"
        + "from \"foodmart\".\"product\"\n";

    final String expectedBqFormatTime =
        "SELECT FORMAT_TIME('%H', TIME '12:45:30')\n"
            + "FROM foodmart.product";
    final String expectedBqFormatDate =
        "SELECT FORMAT_DATE('%b-%d-%Y', DATE '2012-02-03')\n"
            + "FROM foodmart.product";
    final String expectedBqFormatTimestamp =
        "SELECT FORMAT_TIMESTAMP('%b-%d-%Y', TIMESTAMP WITH LOCAL TIME ZONE '2012-02-03 12:30:40')\n"
            + "FROM foodmart.product";
    final String expectedBqFormatDatetime =
        "SELECT FORMAT_DATETIME('%R', TIMESTAMP '2012-02-03 12:34:34')\n"
            + "FROM foodmart.product";
    final Sql sql = fixture().withBigQuery().withLibrary(SqlLibrary.BIG_QUERY);
    sql.withSql(formatTime)
        .ok(expectedBqFormatTime);
    sql.withSql(formatDate)
        .ok(expectedBqFormatDate);
    sql.withSql(formatTimestamp)
        .ok(expectedBqFormatTimestamp);
    sql.withSql(formatDatetime)
        .ok(expectedBqFormatDatetime);
  }

  /**
   * Test that the type of a SAFE_CAST rex call is converted to an argument of the SQL call.
   * See <a href="https://issues.apache.org/jira/browse/CALCITE-6117">[CALCITE-6117]</a>.
   */
  @Test void testBigQuerySafeCast() {
    final String query = "select safe_cast(\"product_name\" as date) "
        + "from \"foodmart\".\"product\"";
    final String expected = "SELECT SAFE_CAST(\"product_name\" AS DATE)\n"
        + "FROM \"foodmart\".\"product\"";

    sql(query).withLibrary(SqlLibrary.BIG_QUERY).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7456">[CALCITE-7456]
   * Enable the TRY_CAST function to support the MSSQL dialect</a>. */
  @Test void testMssqlTryCast() {
    final String query = "select try_cast(\"product_name\" as date) "
        + "from \"foodmart\".\"product\"";
    final String expected = "SELECT TRY_CAST([product_name] AS DATE)\n"
        + "FROM [foodmart].[product]";

    sql(query).withLibrary(SqlLibrary.MSSQL).withMssql().ok(expected);
  }

  @Test void testSafeCastToMssqlTryCast() {
    final String query = "select safe_cast(\"product_name\" as date) "
        + "from \"foodmart\".\"product\"";
    final String expected = "SELECT TRY_CAST([product_name] AS DATE)\n"
        + "FROM [foodmart].[product]";

    sql(query).withLibrary(SqlLibrary.BIG_QUERY).withMssql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8040">[CALCITE-8040]
   * MysqlSqlDialect throws ClassCastException when unparsing a parsed EXTRACT
   * call</a>.
   *
   * <p>A parsed EXTRACT call has a
   * {@link org.apache.calcite.sql.SqlIntervalQualifier}, rather than a literal,
   * as its first operand. */
  @Test void testMysqlExtractFromParsedSql() throws Exception {
    final SqlDialect dialect = MysqlSqlDialect.DEFAULT;
    final String date = "CAST('2000-01-01' AS DATE)";
    final String timestamp = "CAST('2000-01-01 00:00:00' AS TIMESTAMP)";
    checkParsedExtract(dialect, "DAY", date,
        "SELECT EXTRACT(DAY FROM CAST('2000-01-01' AS DATE))");
    checkParsedExtract(dialect, "HOUR", timestamp,
        "SELECT EXTRACT(HOUR FROM CAST('2000-01-01 00:00:00' AS TIMESTAMP))");
    checkParsedExtract(dialect, "DOW", date,
        "SELECT DAYOFWEEK(CAST('2000-01-01' AS DATE))");
    checkParsedExtract(dialect, "DOY", date,
        "SELECT DAYOFYEAR(CAST('2000-01-01' AS DATE))");
  }

  /** As {@link #testMysqlExtractFromParsedSql()}, but for ClickHouse. */
  @Test void testClickHouseExtractFromParsedSql() throws Exception {
    final SqlDialect dialect = ClickHouseSqlDialect.DEFAULT;
    final String date = "DATE '2000-01-01'";
    checkParsedExtract(dialect, "DAY", date,
        "SELECT EXTRACT(DAY FROM DATE '2000-01-01')");
    checkParsedExtract(dialect, "DOW", date,
        "SELECT DAYOFWEEK(DATE '2000-01-01')");
    checkParsedExtract(dialect, "DOY", date,
        "SELECT DAYOFYEAR(DATE '2000-01-01')");
    checkParsedExtract(dialect, "WEEK", date,
        "SELECT toWeek(DATE '2000-01-01')");
  }

  /** As {@link #testMysqlExtractFromParsedSql()}, but for StarRocks. */
  @Test void testStarRocksExtractFromParsedSql() throws Exception {
    final SqlDialect dialect = StarRocksSqlDialect.DEFAULT;
    final String date = "DATE '2000-01-01'";
    checkParsedExtract(dialect, "DAY", date,
        "SELECT EXTRACT(DAY FROM '2000-01-01')");
    checkParsedExtract(dialect, "DOW", date,
        "SELECT EXTRACT(DAYOFWEEK FROM '2000-01-01')");
    checkParsedExtract(dialect, "DOY", date,
        "SELECT EXTRACT(DAYOFYEAR FROM '2000-01-01')");
    // The second operand need not be a literal
    checkParsedExtract(dialect, "DAY", "D",
        "SELECT EXTRACT(DAY FROM `D`)");
    checkParsedExtract(dialect, "DOW", "D",
        "SELECT EXTRACT(DAYOFWEEK FROM `D`)");
  }

  /** Parses {@code SELECT EXTRACT(<unit> FROM <operand>)} and checks
   * how it unparses in a given dialect. */
  private static void checkParsedExtract(SqlDialect dialect, String unit,
      String operand, String expected) throws Exception {
    final SqlParser.Config config = dialect.configureParser(SqlParser.config());
    final SqlNode node =
        SqlParser.create("SELECT EXTRACT(" + unit + " FROM " + operand + ")",
            config).parseQuery();
    assertThat(node.toSqlString(dialect).getSql(), is(expected));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6150">[CALCITE-6150]
   * JDBC adapter for ClickHouse generates incorrect SQL for certain units in
   * the EXTRACT function</a>. Also tests other units in other dialects,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7096">[CALCITE-7096]
   * Invalid unparse for EXTRACT in StarRocks/Doris</a>.
   * */
  @Test void testExtract() {
    final String sql = "SELECT\n"
        + "EXTRACT(YEAR FROM DATE '2023-12-01'),\n"
        + "EXTRACT(QUARTER FROM DATE '2023-12-01'),\n"
        + "EXTRACT(MONTH FROM DATE '2023-12-01'),\n"
        + "EXTRACT(WEEK FROM DATE '2023-12-01'),\n"
        + "EXTRACT(DOY FROM DATE '2023-12-01'),\n"
        + "EXTRACT(DAY FROM DATE '2023-12-01'),\n"
        + "EXTRACT(DOW FROM DATE '2023-12-01'),\n"
        + "EXTRACT(HOUR FROM TIMESTAMP '2023-12-01 00:00:00'),\n"
        + "EXTRACT(MINUTE FROM TIMESTAMP '2023-12-01 00:00:00'),\n"
        + "EXTRACT(SECOND FROM TIMESTAMP '2023-12-01 00:00:00')";
    final String expectedClickHouse = "SELECT "
        + "EXTRACT(YEAR FROM toDate('2023-12-01')), "
        + "EXTRACT(QUARTER FROM toDate('2023-12-01')), "
        + "EXTRACT(MONTH FROM toDate('2023-12-01')), "
        + "toWeek(toDate('2023-12-01')), "
        + "DAYOFYEAR(toDate('2023-12-01')), "
        + "EXTRACT(DAY FROM toDate('2023-12-01')), "
        + "DAYOFWEEK(toDate('2023-12-01')), "
        + "EXTRACT(HOUR FROM toDateTime('2023-12-01 00:00:00')), "
        + "EXTRACT(MINUTE FROM toDateTime('2023-12-01 00:00:00')), "
        + "EXTRACT(SECOND FROM toDateTime('2023-12-01 00:00:00'))";
    final String expectedMySQL = "SELECT "
        + "EXTRACT(YEAR FROM DATE '2023-12-01'), "
        + "EXTRACT(QUARTER FROM DATE '2023-12-01'), "
        + "EXTRACT(MONTH FROM DATE '2023-12-01'), "
        + "EXTRACT(WEEK FROM DATE '2023-12-01'), "
        + "DAYOFYEAR(DATE '2023-12-01'), "
        + "EXTRACT(DAY FROM DATE '2023-12-01'), "
        + "DAYOFWEEK(DATE '2023-12-01'), "
        + "EXTRACT(HOUR FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(MINUTE FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(SECOND FROM TIMESTAMP '2023-12-01 00:00:00')";
    final String expectedStarRocks = "SELECT "
        + "EXTRACT(YEAR FROM '2023-12-01'), "
        + "EXTRACT(QUARTER FROM '2023-12-01'), "
        + "EXTRACT(MONTH FROM '2023-12-01'), "
        + "EXTRACT(WEEK FROM '2023-12-01'), "
        + "EXTRACT(DAYOFYEAR FROM '2023-12-01'), "
        + "EXTRACT(DAY FROM '2023-12-01'), "
        + "EXTRACT(DAYOFWEEK FROM '2023-12-01'), "
        + "EXTRACT(HOUR FROM '2023-12-01 00:00:00'), "
        + "EXTRACT(MINUTE FROM '2023-12-01 00:00:00'), "
        + "EXTRACT(SECOND FROM '2023-12-01 00:00:00')";
    final String expectedHive = "SELECT "
        + "EXTRACT(YEAR FROM DATE '2023-12-01'), "
        + "EXTRACT(QUARTER FROM DATE '2023-12-01'), "
        + "EXTRACT(MONTH FROM DATE '2023-12-01'), "
        + "EXTRACT(WEEK FROM DATE '2023-12-01'), "
        + "EXTRACT(DOY FROM DATE '2023-12-01'), "
        + "EXTRACT(DAY FROM DATE '2023-12-01'), "
        + "EXTRACT(DOW FROM DATE '2023-12-01'), "
        + "EXTRACT(HOUR FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(MINUTE FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(SECOND FROM TIMESTAMP '2023-12-01 00:00:00')";
    final String expectedPostgresql = "SELECT "
        + "EXTRACT(YEAR FROM DATE '2023-12-01'), "
        + "EXTRACT(QUARTER FROM DATE '2023-12-01'), "
        + "EXTRACT(MONTH FROM DATE '2023-12-01'), "
        + "EXTRACT(WEEK FROM DATE '2023-12-01'), "
        + "EXTRACT(DOY FROM DATE '2023-12-01'), "
        + "EXTRACT(DAY FROM DATE '2023-12-01'), "
        + "EXTRACT(DOW FROM DATE '2023-12-01'), "
        + "EXTRACT(HOUR FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(MINUTE FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(SECOND FROM TIMESTAMP '2023-12-01 00:00:00')\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedHsqldb = "SELECT "
        + "EXTRACT(YEAR FROM DATE '2023-12-01'), "
        + "EXTRACT(QUARTER FROM DATE '2023-12-01'), "
        + "EXTRACT(MONTH FROM DATE '2023-12-01'), "
        + "EXTRACT(WEEK FROM DATE '2023-12-01'), "
        + "EXTRACT(DOY FROM DATE '2023-12-01'), "
        + "EXTRACT(DAY FROM DATE '2023-12-01'), "
        + "EXTRACT(DOW FROM DATE '2023-12-01'), "
        + "EXTRACT(HOUR FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(MINUTE FROM TIMESTAMP '2023-12-01 00:00:00'), "
        + "EXTRACT(SECOND FROM TIMESTAMP '2023-12-01 00:00:00')\n"
        + "FROM (VALUES (0)) AS t (ZERO)";
    final String expectedDoris = "SELECT "
            + "EXTRACT(YEAR FROM '2023-12-01'), "
            + "EXTRACT(QUARTER FROM '2023-12-01'), "
            + "EXTRACT(MONTH FROM '2023-12-01'), "
            + "EXTRACT(WEEK FROM '2023-12-01'), "
            + "EXTRACT(DAYOFYEAR FROM '2023-12-01'), "
            + "EXTRACT(DAY FROM '2023-12-01'), "
            + "EXTRACT(DAYOFWEEK FROM '2023-12-01'), "
            + "EXTRACT(HOUR FROM '2023-12-01 00:00:00'), "
            + "EXTRACT(MINUTE FROM '2023-12-01 00:00:00'), "
            + "EXTRACT(SECOND FROM '2023-12-01 00:00:00')";
    sql(sql)
        .withClickHouse().ok(expectedClickHouse)
        .withMysql().ok(expectedMySQL)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedDoris)
        .withHive().ok(expectedHive)
        .withPostgresql().ok(expectedPostgresql)
        .withHsqldb().ok(expectedHsqldb);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3220">[CALCITE-3220]
   * HiveSqlDialect should transform the SQL-standard TRIM function to TRIM,
   * LTRIM or RTRIM</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3663">[CALCITE-3663]
   * Support for TRIM function in BigQuery dialect</a>, and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6999">[CALCITE-6999]
   * Invalid unparse for TRIM in PrestoDialect</a>, and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3771">[CALCITE-3771]
   * Support of TRIM function for SPARK dialect and improvement in HIVE
   * Dialect</a>. */
  @Test void testHiveSparkAndBqTrim() {
    final String query = "SELECT TRIM(' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT TRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedBigQuery = "SELECT TRIM(' str ')\n"
        + "FROM foodmart.reserve_employee";
    final String exptectedPresto = "SELECT TRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withHive().ok(expected)
        .withSpark().ok(expected)
        .withPresto().ok(exptectedPresto);
  }

  @Test void testHiveSparkAndBqTrimWithBoth() {
    final String query = "SELECT TRIM(both ' ' from ' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT TRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedBigQuery = "SELECT TRIM(' str ')\n"
        + "FROM foodmart.reserve_employee";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withHive().ok(expected)
        .withSpark().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6997">[CALCITE-6997]
   * SQLite dialect implementation</a>. */
  @Test void testLeadingTrim() {
    final String query = "SELECT TRIM(LEADING ' ' from ' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT LTRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedBigQuery = "SELECT LTRIM(' str ')\n"
        + "FROM foodmart.reserve_employee";
    final String expectedSqlite = "SELECT LTRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withHive().ok(expected)
        .withSpark().ok(expected)
        .withSQLite().ok(expectedSqlite);
  }

  @Test void testTailingTrim() {
    final String query = "SELECT TRIM(TRAILING ' ' from ' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT RTRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedBigQuery = "SELECT RTRIM(' str ')\n"
        + "FROM foodmart.reserve_employee";
    final String expectedSqlite = "SELECT RTRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withHive().ok(expected)
        .withSpark().ok(expected)
        .withSQLite().ok(expectedSqlite);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3663">[CALCITE-3663]
   * Support for TRIM function in BigQuery dialect</a>. */
  @Test void testBqTrimWithLeadingChar() {
    final String query = "SELECT TRIM(LEADING 'a' from 'abcd')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT LTRIM('abcd', 'a')\n"
        + "FROM foodmart.reserve_employee";
    final String expectedHsqldb = "SELECT TRIM(LEADING 'a' FROM 'abcd')\n"
        + "FROM foodmart.reserve_employee";
    sql(query)
        .withBigQuery().ok(expected)
        .withHsqldb().ok(expectedHsqldb);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7087">[CALCITE-7087]
   * SQLite does not support RIGHT/FULL JOIN until version 3.39.0</a>. */
  @Test void testSqliteRightJoinRewrittenToLeftOnOldVersion() {
    final String query = "SELECT \"EMP\".\"ENAME\", \"DEPT\".\"DNAME\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "RIGHT JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    final String expected = "SELECT \"EMP\".\"ENAME\", \"DEPT\".\"DNAME\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "LEFT JOIN \"scott\".\"EMP\" ON \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\"";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .withSQLite(3, 38)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7087">[CALCITE-7087]
   * SQLite does not support RIGHT/FULL JOIN until version 3.39.0</a>. */
  @Test void testSqliteRightJoinKeptOnNewerVersion() {
    final String query = "SELECT \"EMP\".\"ENAME\", \"DEPT\".\"DNAME\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "RIGHT JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .withSQLite(3, 39)
        .ok(query);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7087">[CALCITE-7087]
   * SQLite does not support RIGHT/FULL JOIN until version 3.39.0</a>. */
  @Test void testSqliteFullJoinThrowsOnOldVersion() {
    final String query = "SELECT \"EMP\".\"ENAME\", \"DEPT\".\"DNAME\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "FULL JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    final String expected = "SELECT \"ENAME\", \"DNAME\"\n"
        + "FROM (SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "LEFT JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"\n"
        + "UNION ALL\n"
        + "SELECT *\n"
        + "FROM (SELECT \"EMP0\".\"EMPNO\","
        + " \"EMP0\".\"ENAME\","
        + " \"EMP0\".\"JOB\","
        + " \"EMP0\".\"MGR\","
        + " \"EMP0\".\"HIREDATE\","
        + " \"EMP0\".\"SAL\","
        + " \"EMP0\".\"COMM\","
        + " \"EMP0\".\"DEPTNO\","
        + " \"DEPT0\".\"DEPTNO\" AS \"DEPTNO0\","
        + " \"DEPT0\".\"DNAME\","
        + " \"DEPT0\".\"LOC\"\n"
        + "FROM \"scott\".\"DEPT\" AS \"DEPT0\"\n"
        + "LEFT JOIN \"scott\".\"EMP\" AS \"EMP0\""
        + " ON \"DEPT0\".\"DEPTNO\" = \"EMP0\".\"DEPTNO\") AS \"t\"\n"
        + "WHERE \"t\".\"DEPTNO\" = \"t\".\"DEPTNO0\" IS NOT TRUE) AS \"t1\"";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .withSQLite(3, 38)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7087">[CALCITE-7087]
   * SQLite does not support RIGHT/FULL JOIN until version 3.39.0</a>. */
  @Test void testSqliteFullJoinKeptOnNewerVersion() {
    final String query = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "FULL JOIN \"scott\".\"DEPT\""
        + " ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .withSQLite(3, 39)
        .ok(query);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3771">[CALCITE-3771]
   * Support of TRIM function for SPARK dialect and improvement in HIVE Dialect</a>. */
  @Test void testHiveAndSparkTrimWithLeadingChar() {
    final String query = "SELECT TRIM(LEADING 'a' from 'abcd')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT REGEXP_REPLACE('abcd', '^(a)*', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query)
        .withHive().ok(expected)
        .withSpark().ok(expected);
  }

  @Test void testBqTrimWithBothChar() {
    final String query = "SELECT TRIM(both 'a' from 'abcda')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT TRIM('abcda', 'a')\n"
        + "FROM foodmart.reserve_employee";
    final String expectedSqlite = "SELECT TRIM('abcda', 'a')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query)
        .withBigQuery().ok(expected)
        .withSQLite().ok(expectedSqlite);
  }

  @Test void testBothTrim() {
    final String query = "SELECT TRIM(both 'a' from 'abcda')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT REGEXP_REPLACE('abcda', '^(a)*|(a)*$', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query)
        .withHive().ok(expected)
        .withSpark().ok(expected);
  }

  @Test void testHiveBqTrimWithTailingChar() {
    final String query = "SELECT TRIM(TRAILING 'a' from 'abcd')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT RTRIM('abcd', 'a')\n"
        + "FROM foodmart.reserve_employee";
    final String expectedPresto = "SELECT RTRIM('abcd', 'a')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    final String expectedSqlite = "SELECT RTRIM('abcd', 'a')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";

    sql(query)
        .withBigQuery().ok(expected)
        .withPresto().ok(expectedPresto)
        .withSQLite().ok(expectedSqlite);
  }

  @Test void testHiveAndSparkTrimWithTailingChar() {
    final String query = "SELECT TRIM(TRAILING 'a' from 'abcd')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT REGEXP_REPLACE('abcd', '(a)*$', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query)
        .withHive().ok(expected)
        .withSpark().ok(expected);
  }

  @Test void testBqTrimWithBothSpecialCharacter() {
    final String query = "SELECT TRIM(BOTH '$@*A' from '$@*AABC$@*AADCAA$@*A')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT TRIM('$@*AABC$@*AADCAA$@*A', '$@*A')\n"
        + "FROM foodmart.reserve_employee";
    final String expectedSqlite = "SELECT TRIM('$@*AABC$@*AADCAA$@*A', '$@*A')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query)
      .withBigQuery().ok(expected)
      .withSQLite().ok(expectedSqlite);
  }

  @Test void testHiveAndSparkTrimWithBothSpecialCharacter() {
    final String query = "SELECT TRIM(BOTH '$@*A' from '$@*AABC$@*AADCAA$@*A')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    // Hive and Spark recognize backslash escape sequences inside single-quoted
    // string constants, so each backslash produced by escapeSpecialChar is
    // doubled by the dialect. The emitted regex therefore contains \\$\\@\\*A
    // rather than \$\@\*A; when Hive/Spark parse the literal they collapse
    // it back to \$\@\*A, which is what the REGEXP_REPLACE engine sees.
    final String expected = "SELECT REGEXP_REPLACE('$@*AABC$@*AADCAA$@*A',"
        + " '^(\\\\$\\\\@\\\\*A)*|(\\\\$\\\\@\\\\*A)*$', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query)
        .withHive().ok(expected)
        .withSpark().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2715">[CALCITE-2715]
   * MS SQL Server does not support character set as part of data type</a>
   * and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4690">[CALCITE-4690]
   * Error when executing query with CHARACTER SET in Redshift</a>. */
  @Test void testCharacterSet() {
    String query = "select \"hire_date\", cast(\"hire_date\" as varchar(10))\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedMssql = "SELECT [hire_date],"
        + " CAST([hire_date] AS VARCHAR(10))\n"
        + "FROM [foodmart].[reserve_employee]";
    final String expectedRedshift = "SELECT \"hire_date\","
        + " CAST(\"hire_date\" AS VARCHAR(10))\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    final String expectedExasol = "SELECT hire_date,"
        + " CAST(hire_date AS VARCHAR(10))\n"
        + "FROM foodmart.reserve_employee";
    sql(query)
        .withExasol().ok(expectedExasol)
        .withMssql().ok(expectedMssql)
        .withRedshift().ok(expectedRedshift);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6121">[CALCITE-6121]
   * Invalid unparse for TIMESTAMP with SparkSqlDialect</a>. */
  @Test void testCastToTimestampWithoutPrecision() {
    final String query = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > cast(\"hire_date\" as TIMESTAMP(0))";
    final String expectedSpark = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND(5)) > CAST(`hire_date` AS TIMESTAMP)";
    final String expectedPresto = "SELECT *\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE (\"hire_date\" - INTERVAL '19800' SECOND) > CAST(\"hire_date\" AS TIMESTAMP)";
    final String expectedTrino = expectedPresto;
    final String expectedStarRocks = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND) > CAST(`hire_date` AS DATETIME)";
    final String expectedHive = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND(5)) > CAST(`hire_date` AS TIMESTAMP)";
    sql(query)
        .withSpark().ok(expectedSpark)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withHive().ok(expectedHive);
  }

  @Test void testExasolCastToTimestamp() {
    final String query = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > cast(\"hire_date\" as TIMESTAMP(0))";
    final String expected = "SELECT *\n"
        + "FROM foodmart.employee\n"
        + "WHERE (hire_date - INTERVAL '19800' SECOND(5))"
        + " > CAST(hire_date AS TIMESTAMP)";
    sql(query).withExasol().ok(expected);
  }

  /**
   * Tests that IN can be un-parsed.
   *
   * <p>This cannot be tested using "sql", because Calcite's SQL parser
   * replaces INs with ORs or sub-queries.
   */
  @Test void testUnparseIn1() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("DEPTNO"), b.literal(21)))
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"DEPTNO\" = 21";
    relFn(relFn).ok(expectedSql);
  }

  @Test void testUnparseIn2() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.in(b.field("DEPTNO"), b.literal(20), b.literal(21)))
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"DEPTNO\" IN (20, 21)";
    relFn(relFn).ok(expectedSql);
  }

  @Test void testUnparseInStruct1() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.in(
                b.call(SqlStdOperatorTable.ROW,
                    b.field("DEPTNO"), b.field("JOB")),
                b.call(SqlStdOperatorTable.ROW, b.literal(1),
                    b.literal("PRESIDENT"))))
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE ROW(\"DEPTNO\", \"JOB\") = ROW(1, 'PRESIDENT')";
    relFn(relFn).ok(expectedSql);
  }

  @Test void testUnparseInStruct2() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.in(
                b.call(SqlStdOperatorTable.ROW,
                    b.field("DEPTNO"), b.field("JOB")),
                b.call(SqlStdOperatorTable.ROW, b.literal(1),
                    b.literal("PRESIDENT")),
                b.call(SqlStdOperatorTable.ROW, b.literal(2),
                    b.literal("PRESIDENT"))))
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE ROW(\"DEPTNO\", \"JOB\") IN (ROW(1, 'PRESIDENT'), ROW(2, 'PRESIDENT'))";
    relFn(relFn).ok(expectedSql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4876">[CALCITE-4876]
   * Converting RelNode to SQL with CalciteSqlDialect gets wrong result
   * while EnumerableIntersect is followed by EnumerableLimit</a>.
   */
  @Test void testUnparseIntersectWithLimit() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("DEPT")
        .project(b.field("DEPTNO"))
        .scan("EMP")
        .project(b.field("DEPTNO"))
        .intersect(true)
        .limit(1, 3)
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM (SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "INTERSECT ALL\n"
        + "SELECT \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\")\n"
        + "OFFSET 1 ROWS\n"
        + "FETCH NEXT 3 ROWS ONLY";
    relFn(relFn).ok(expectedSql);
  }

  @Test void testSelectQueryWithLimitClause() {
    String query = "select \"product_id\" from \"product\" limit 100 offset 10";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    final String expectedStarRocks = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    final String expectedSnowflake = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    final String expectedVertica = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    final String expectedPresto = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10\n"
        + "LIMIT 100";
    final String expectedTrino = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10 ROWS\n"
        + "FETCH NEXT 100 ROWS ONLY";

    sql(query).withHive().ok(expected)
        .withVertica().ok(expectedVertica)
        .withStarRocks().ok(expectedStarRocks)
        .withSnowflake().ok(expectedSnowflake)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7309">[CALCITE-7309]
   * Position is unparsed incorrectly for ClickHouseSqlDialect</a>. */
  @Test void testPositionForClickHouse() {
    final String query = "SELECT POSITION('a' IN 'abca')";
    final String expected = "SELECT POSITION('abca', 'a')";
    sql(query).withClickHouse().ok(expected);

    final String query1 = "SELECT POSITION('a' IN 'abca' FROM 1)";
    final String expected1 = "SELECT POSITION('abca', 'a', 1)";
    sql(query1).withClickHouse().ok(expected1);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7316">[CALCITE-7316]
   * The POSITION function in SQLite is missing the FROM clause</a>. */
  @Test void testPositionFunctionForSqlite() {
    final String query = "select position('A' IN 'ABC') from \"product\"";
    final String expected = "SELECT INSTR('ABC', 'A')\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).withSQLite().ok(expected);

    final String query1 = "select position('C' IN 'ABCABC' FROM 4) from \"product\"";
    final String expected1 =
        "SELECT CASE WHEN INSTR(SUBSTR('ABCABC', 4), 'C') > 0 THEN "
            + "INSTR(SUBSTR('ABCABC', 4), 'C') + (4 - 1) "
            + "ELSE INSTR(SUBSTR('ABCABC', 4), 'C') END\n"
            + "FROM \"foodmart\".\"product\"";
    sql(query1).withSQLite().ok(expected1);

    final String query2 = "select position('A' IN 'ABC' FROM 2) from \"product\"";
    final String expected2 =
        "SELECT CASE WHEN INSTR(SUBSTR('ABC', 2), 'A') > 0 THEN "
            + "INSTR(SUBSTR('ABC', 2), 'A') + (2 - 1) "
            + "ELSE INSTR(SUBSTR('ABC', 2), 'A') END\n"
            + "FROM \"foodmart\".\"product\"";
    sql(query2).withSQLite().ok(expected2);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7316">[CALCITE-7316]
   * The POSITION function in SQLite is missing the FROM clause</a>. */
  @Test void testPositionFunctionForSqliteInWhereClause() {
    final String query = "select * from \"product\"\n"
        + "where \"product_class_id\" = "
        + "position(\"product_name\" IN \"brand_name\" FROM 2)";
    final String expected =
        "SELECT *\n"
            + "FROM \"foodmart\".\"product\"\n"
            + "WHERE \"product_class_id\" = CASE WHEN INSTR(SUBSTR(\"brand_name\", 2), "
            + "\"product_name\") > 0 THEN INSTR(SUBSTR(\"brand_name\", 2), "
            + "\"product_name\") + (2 - 1) ELSE INSTR(SUBSTR(\"brand_name\", 2), "
            + "\"product_name\") END";
    sql(query).withSQLite().ok(expected);
  }

  @Test void testPositionFunctionForHive() {
    final String query = "select position('A' IN 'ABC') from \"product\"";
    final String expected = "SELECT INSTR('ABC', 'A')\n"
        + "FROM `foodmart`.`product`";
    sql(query).withHive().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7322">[CALCITE-7322]
   * The POSITION function in MySQL is missing the FROM clause</a>. */
  @Test void testPositionFunctionForMySql() {
    final String query = "select position('A' IN 'ABC') from \"product\"";
    final String expected = "SELECT LOCATE('A', 'ABC')\n"
        + "FROM `foodmart`.`product`";
    sql(query).withMysql().ok(expected);

    final String query1 = "select position('A' IN 'ABC' FROM '2') from \"product\"";
    final String expected1 = "SELECT LOCATE('A', 'ABC', 2)\n"
        + "FROM `foodmart`.`product`";
    sql(query1).withMysql().ok(expected1);
  }

  @Test void testPositionFunctionForBigQuery() {
    final String query = "select position('A' IN 'ABC') from \"product\"";
    final String expected = "SELECT INSTR('ABC', 'A')\n"
        + "FROM foodmart.product";
    sql(query).withBigQuery().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5922">[CALCITE-5922]
   * The SQL generated for the POSITION function(with 3 input arguments) by the
   * SparkSqlDialect is not recognized by Spark SQL</a>. */
  @Test void testPositionForSpark() {
    final String query = "SELECT POSITION('a' IN 'abc')";
    final String expected = "SELECT POSITION('a', 'abc')\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query).withSpark().ok(expected);

    final String query2 = "SELECT POSITION('a' IN 'abc' FROM 1)";
    final String expected2 = "SELECT POSITION('a', 'abc', 1)\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    sql(query2).withSpark().ok(expected2);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7408">[CALCITE-7408]
   * URL_ENCODE/URL_DECODE is unparsed incorrectly for ClickHouseSqlDialect</a>. */
  @Test void testUrlencodeAndUrldecode() {
    final String query = "SELECT URL_ENCODE(\"product_name\") from \"product\"";
    final String expected = "SELECT encodeURLComponent(`product_name`)\nFROM `foodmart`.`product`";
    sql(query).withLibrary(SqlLibrary.SPARK).withClickHouse().ok(expected);

    final String query1 = "SELECT URL_DECODE(\"product_name\") from \"product\"";
    final String expected1 = "SELECT decodeURLComponent(`product_name`)\nFROM `foodmart`.`product`";
    sql(query1).withLibrary(SqlLibrary.SPARK).withClickHouse().ok(expected1);
  }

  @Test void testInstrFunction4Operands() {
    final String query = "SELECT INSTR('ABC', 'A', 1, 1) from \"product\"";
    final String expectedBQ = "SELECT INSTR('ABC', 'A', 1, 1)\n"
        + "FROM foodmart.product";
    final String expectedHive = "SELECT INSTR('ABC', 'A', 1, 1)\n"
        + "FROM `foodmart`.`product`";
    final String expected_oracle = "SELECT INSTR('ABC', 'A', 1, 1)\n"
        + "FROM \"foodmart\".\"product\"";
    final Sql sqlOracle = fixture().withOracle().withLibrary(SqlLibrary.ORACLE);
    sqlOracle.withSql(query).withOracle().ok(expected_oracle);
    final Sql sqlBQ = fixture().withBigQuery().withLibrary(SqlLibrary.BIG_QUERY);
    sqlBQ.withSql(query).withBigQuery().ok(expectedBQ);
    final Sql sqlHive = fixture().withHive().withLibrary(SqlLibrary.HIVE);
    sqlHive.withSql(query).withHive().ok(expectedHive);
  }

  @Test void testInstrFunction3Operands() {
    final String query = "SELECT INSTR('ABC', 'A', 1) from \"product\"";
    final String expectedBQ = "SELECT INSTR('ABC', 'A', 1)\n"
        + "FROM foodmart.product";
    final String expectedHive = "SELECT INSTR('ABC', 'A', 1)\n"
        + "FROM `foodmart`.`product`";
    final String expectedOracle = "SELECT INSTR('ABC', 'A', 1)\n"
        + "FROM \"foodmart\".\"product\"";
    final Sql sqlOracle = fixture().withOracle().withLibrary(SqlLibrary.ORACLE);
    sqlOracle.withSql(query).withOracle().ok(expectedOracle);
    final Sql sqlBQ = fixture().withBigQuery().withLibrary(SqlLibrary.BIG_QUERY);
    sqlBQ.withSql(query).withBigQuery().ok(expectedBQ);
    final Sql sqlHive = fixture().withHive().withLibrary(SqlLibrary.HIVE);
    sqlHive.withSql(query).withHive().ok(expectedHive);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6689">[CALCITE-6689]
   *  Add support for INSTR() in Hive SqlLibrary</a>. */
  @Test void testInstrFunction2Operands() {
    final String query = "SELECT INSTR('ABC', 'A') from \"product\"";
    final String expectedBQ = "SELECT INSTR('ABC', 'A')\n"
        + "FROM foodmart.product";
    final String expectedHive = "SELECT INSTR('ABC', 'A')\n"
        + "FROM `foodmart`.`product`";
    final String expectedOracle = "SELECT INSTR('ABC', 'A')\n"
        + "FROM \"foodmart\".\"product\"";
    final Sql sqlOracle = fixture().withOracle().withLibrary(SqlLibrary.ORACLE);
    sqlOracle.withSql(query).withOracle().ok(expectedOracle);
    final Sql sqlBQ = fixture().withBigQuery().withLibrary(SqlLibrary.BIG_QUERY);
    sqlBQ.withSql(query).withBigQuery().ok(expectedBQ);
    final Sql sqlHive = fixture().withHive().withLibrary(SqlLibrary.HIVE);
    sqlHive.withSql(query).withHive().ok(expectedHive);
  }

  /** Tests that we escape single-quotes in character literals using back-slash
   * in BigQuery. The norm is to escape single-quotes with single-quotes. */
  @Test void testCharLiteralForBigQuery() {
    final String query = "select 'that''s all folks!' from \"product\"";
    final String expectedPostgresql = "SELECT 'that''s all folks!'\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedBigQuery = "SELECT 'that\\'s all folks!'\n"
        + "FROM foodmart.product";
    sql(query)
        .withPostgresql().ok(expectedPostgresql)
        .withBigQuery().ok(expectedBigQuery);
  }

  /** Tests that a backslash in a character literal is escaped for BigQuery,
   * which uses backslash as the escape character. Without doubling the
   * backslash the generated literal is terminated early. */
  @Test void testCharLiteralWithBackslashForBigQuery() {
    final String query = "select 'a\\b' from \"product\"";
    final String expectedPostgresql = "SELECT 'a\\b'\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedBigQuery = "SELECT 'a\\\\b'\n"
        + "FROM foodmart.product";
    sql(query)
        .withPostgresql().ok(expectedPostgresql)
        .withBigQuery().ok(expectedBigQuery);
  }

  @Test void testIdentifier() {
    // Note that IGNORE is reserved in BigQuery but not in standard SQL
    final String query = "select *\n"
        + "from (\n"
        + "  select 1 as \"one\", 2 as \"tWo\", 3 as \"THREE\",\n"
        + "    4 as \"fo$ur\", 5 as \"ignore\", 6 as \"si`x\"\n"
        + "  from \"foodmart\".\"days\") as \"my$table\"\n"
        + "where \"one\" < \"tWo\" and \"THREE\" < \"fo$ur\"";
    final String expectedBigQuery = "SELECT *\n"
        + "FROM (SELECT 1 AS one, 2 AS tWo, 3 AS THREE,"
        + " 4 AS `fo$ur`, 5 AS `ignore`, 6 AS `si\\`x`\n"
        + "FROM foodmart.days) AS t\n"
        + "WHERE one < tWo AND THREE < `fo$ur`";
    final String expectedMysql =  "SELECT *\n"
        + "FROM (SELECT 1 AS `one`, 2 AS `tWo`, 3 AS `THREE`,"
        + " 4 AS `fo$ur`, 5 AS `ignore`, 6 AS `si``x`\n"
        + "FROM `foodmart`.`days`) AS `t`\n"
        + "WHERE `one` < `tWo` AND `THREE` < `fo$ur`";
    final String expectedPostgresql = "SELECT *\n"
        + "FROM (SELECT 1 AS \"one\", 2 AS \"tWo\", 3 AS \"THREE\","
        + " 4 AS \"fo$ur\", 5 AS \"ignore\", 6 AS \"si`x\"\n"
        + "FROM \"foodmart\".\"days\") AS \"t\"\n"
        + "WHERE \"one\" < \"tWo\" AND \"THREE\" < \"fo$ur\"";
    final String expectedOracle = expectedPostgresql.replace(" AS ", " ");
    final String expectedExasol = "SELECT *\n"
        + "FROM (SELECT 1 AS one, 2 AS tWo, 3 AS THREE,"
        + " 4 AS \"fo$ur\", 5 AS \"ignore\", 6 AS \"si`x\"\n"
        + "FROM foodmart.days) AS t\n"
        + "WHERE one < tWo AND THREE < \"fo$ur\"";
    // Firebolt quotes like Exasol, except that IGNORE is not reserved
    final String expectedFirebolt =
        expectedExasol.replace("\"ignore\"", "ignore");
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql)
        .withExasol().ok(expectedExasol)
        .withFirebolt().ok(expectedFirebolt);
  }

  @Test void testModFunctionForHive() {
    final String query = "select mod(11,3) from \"product\"";
    final String expected = "SELECT 11 % 3\n"
        + "FROM `foodmart`.`product`";
    sql(query).withHive().ok(expected);
  }

  @Test void testUnionOperatorForBigQuery() {
    final String query = "select mod(11,3) from \"product\"\n"
        + "UNION select 1 from \"product\"";
    final String expected = "SELECT MOD(11, 3)\n"
        + "FROM foodmart.product\n"
        + "UNION DISTINCT\n"
        + "SELECT 1\n"
        + "FROM foodmart.product";
    sql(query).withBigQuery().ok(expected);
  }

  @Test void testUnionAllOperatorForBigQuery() {
    final String query = "select mod(11,3) from \"product\"\n"
        + "UNION ALL select 1 from \"product\"";
    final String expected = "SELECT MOD(11, 3)\n"
        + "FROM foodmart.product\n"
        + "UNION ALL\n"
        + "SELECT 1\n"
        + "FROM foodmart.product";
    sql(query).withBigQuery().ok(expected);
  }

  @Test void testIntersectOperatorForBigQuery() {
    final String query = "select mod(11,3) from \"product\"\n"
        + "INTERSECT select 1 from \"product\"";
    final String expected = "SELECT MOD(11, 3)\n"
        + "FROM foodmart.product\n"
        + "INTERSECT DISTINCT\n"
        + "SELECT 1\n"
        + "FROM foodmart.product";
    sql(query).withBigQuery().ok(expected);
  }

  @Test void testExceptOperatorForBigQuery() {
    final String query = "select mod(11,3) from \"product\"\n"
        + "EXCEPT select 1 from \"product\"";
    final String expected = "SELECT MOD(11, 3)\n"
        + "FROM foodmart.product\n"
        + "EXCEPT DISTINCT\n"
        + "SELECT 1\n"
        + "FROM foodmart.product";
    sql(query).withBigQuery().ok(expected);
  }

  @Test void testSelectOrderByDescNullsFirst() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    // Hive and MSSQL do not support NULLS FIRST, so need to emulate
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL DESC, `product_id` DESC";
    final String mssqlExpected = "SELECT [product_id]\n"
        + "FROM [foodmart].[product]\n"
        + "ORDER BY CASE WHEN [product_id] IS NULL THEN 0 ELSE 1 END, [product_id] DESC";
    sql(query)
        .dialect(HiveSqlDialect.DEFAULT).ok(expected)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected);
  }

  @Test void testSelectOrderByAscNullsLast() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls last";
    // Hive and MSSQL do not support NULLS LAST, so need to emulate
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL, `product_id`";
    final String mssqlExpected = "SELECT [product_id]\n"
        + "FROM [foodmart].[product]\n"
        + "ORDER BY CASE WHEN [product_id] IS NULL THEN 1 ELSE 0 END, [product_id]";
    sql(query)
        .dialect(HiveSqlDialect.DEFAULT).ok(expected)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected);
  }

  @Test void testSelectOrderByAscNullsFirst() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls first";
    // Hive and MSSQL do not support NULLS FIRST, but nulls sort low, so no
    // need to emulate
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id`";
    final String mssqlExpected = "SELECT [product_id]\n"
        + "FROM [foodmart].[product]\n"
        + "ORDER BY [product_id]";
    sql(query)
        .dialect(HiveSqlDialect.DEFAULT).ok(expected)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected);
  }

  @Test void testSelectOrderByDescNullsLast() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls last";
    // Hive and MSSQL do not support NULLS LAST, but nulls sort low, so no
    // need to emulate
    final String expectedHive = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` DESC";
    final String mssqlExpected = "SELECT [product_id]\n"
        + "FROM [foodmart].[product]\n"
        + "ORDER BY [product_id] DESC";
    sql(query)
        .dialect(HiveSqlDialect.DEFAULT).ok(expectedHive)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected);
  }

  @Test void testHiveSelectQueryWithOverDescAndNullsFirstShouldBeEmulated() {
    final String query = "SELECT row_number() over "
        + "(order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
        + "OVER (ORDER BY `hire_date` IS NULL DESC, `hire_date` DESC)\n"
        + "FROM `foodmart`.`employee`";
    sql(query).dialect(HiveSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testHiveSelectQueryWithOverAscAndNullsLastShouldBeEmulated() {
    final String query = "SELECT row_number() over "
        + "(order by \"hire_date\" nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date` IS NULL, `hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    sql(query).dialect(HiveSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testHiveSelectQueryWithOverAscNullsFirstShouldNotAddNullEmulation() {
    final String query = "SELECT row_number() over "
        + "(order by \"hire_date\" nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    sql(query).dialect(HiveSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testHiveSubstring() {
    String query = "SELECT SUBSTRING('ABC', 2)"
            + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT SUBSTRING('ABC', 2)\n"
            + "FROM `foodmart`.`reserve_employee`";
    sql(query).withHive().ok(expected);
  }

  @Test void testHiveSubstringWithLength() {
    String query = "SELECT SUBSTRING('ABC', 2, 3)"
            + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT SUBSTRING('ABC', 2, 3)\n"
            + "FROM `foodmart`.`reserve_employee`";
    sql(query).withHive().ok(expected);
  }

  @Test void testHiveSubstringWithANSI() {
    String query = "SELECT SUBSTRING('ABC' FROM 2)"
            + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT SUBSTRING('ABC', 2)\n"
            + "FROM `foodmart`.`reserve_employee`";
    sql(query).withHive().ok(expected);
  }

  @Test void testHiveSubstringWithANSIAndLength() {
    String query = "SELECT SUBSTRING('ABC' FROM 2 FOR 3)"
            + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT SUBSTRING('ABC', 2, 3)\n"
            + "FROM `foodmart`.`reserve_employee`";
    sql(query).withHive().ok(expected);
  }

  @Test void testHiveSelectQueryWithOverDescNullsLastShouldNotAddNullEmulation() {
    final String query = "SELECT row_number() over "
            + "(order by \"hire_date\" desc nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(HiveSqlDialect.DEFAULT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2719">[CALCITE-2719]
   * MySQL does not support cast to BIGINT type</a>
   * and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6426">[CALCITE-6426]
   * Invalid unparse for INT and BIGINT in StarRocksDialect</a>. */
  @Test void testCastToBigint() {
    final String query = "select cast(\"product_id\" as bigint) from \"product\"";
    // MySQL does not allow cast to BIGINT; instead cast to SIGNED.
    final String expectedMysql = "SELECT CAST(`product_id` AS SIGNED)\n"
        + "FROM `foodmart`.`product`";
    final String expectedStarRocks = "SELECT CAST(`product_id` AS BIGINT)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withMysql().ok(expectedMysql)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7069">[CALCITE-7069]
   * Invalid unparse for INT UNSIGNED and BIGINT UNSIGNED in MysqlSqlDialect</a>. */
  @Test void testCastToUnsignedInMySQL() {
    final String query1 = "select cast(\"product_id\" as bigint unsigned) from \"product\"";
    // MySQL does not allow cast to BIGINT UNSIGNED; instead cast to UNSIGNED.
    final String expectedMysql1 = "SELECT CAST(`product_id` AS UNSIGNED)\n"
        + "FROM `foodmart`.`product`";
    final String query2 = "select cast(\"product_id\" as integer unsigned) from \"product\"";
    sql(query1)
        .withMysql().ok(expectedMysql1)
        .withStarRocks().ok(expectedMysql1)
        .withDoris().throws_("Doris doesn't support UNSIGNED TINYINT/SMALLINT/INTEGER/BIGINT!");
    sql(query2)
        // MySQL does not allow cast to INTEGER UNSIGNED, and we shouldn't use the next level
        .withMysql().throws_("MySQL doesn't support UNSIGNED TINYINT/SMALLINT/INTEGER!")
        .withStarRocks().throws_("StarRocks doesn't support UNSIGNED TINYINT/SMALLINT/INTEGER!")
        .withDoris().throws_("Doris doesn't support UNSIGNED TINYINT/SMALLINT/INTEGER/BIGINT!");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2719">[CALCITE-2719]
   * MySQL does not support cast to BIGINT type</a>
   * and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6426">[CALCITE-6426]
   * Invalid unparse for INT and BIGINT in StarRocksDialect</a>. */
  @Test void testCastToInteger() {
    final String query = "select \"employee_id\",\n"
        + "  cast(\"salary_paid\" * 10000 as integer)\n"
        + "from \"salary\"";
    // MySQL does not allow cast to INTEGER; instead cast to SIGNED.
    final String expectedMysql = "SELECT `employee_id`,"
        + " CAST(`salary_paid` * 10000 AS SIGNED)\n"
        + "FROM `foodmart`.`salary`";
    final String expectedStarRocks = "SELECT `employee_id`,"
        + " CAST(`salary_paid` * 10000 AS INT)\n"
        + "FROM `foodmart`.`salary`";
    sql(query)
        .withMysql().ok(expectedMysql)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testHiveSelectQueryWithOrderByDescAndHighNullsWithVersionGreaterThanOrEq21() {
    final HiveSqlDialect hive2_1Dialect =
        new HiveSqlDialect(HiveSqlDialect.DEFAULT_CONTEXT
            .withDatabaseMajorVersion(2)
            .withDatabaseMinorVersion(1)
            .withNullCollation(NullCollation.LOW));

    final HiveSqlDialect hive2_2_Dialect =
        new HiveSqlDialect(HiveSqlDialect.DEFAULT_CONTEXT
            .withDatabaseMajorVersion(2)
            .withDatabaseMinorVersion(2)
            .withNullCollation(NullCollation.LOW));

    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` DESC NULLS FIRST";
    sql(query).dialect(hive2_1Dialect).ok(expected);
    sql(query).dialect(hive2_2_Dialect).ok(expected);
  }

  @Test void testHiveSelectQueryWithOverDescAndHighNullsWithVersionGreaterThanOrEq21() {
    final HiveSqlDialect hive2_1Dialect =
        new HiveSqlDialect(SqlDialect.EMPTY_CONTEXT
            .withDatabaseMajorVersion(2)
            .withDatabaseMinorVersion(1)
            .withNullCollation(NullCollation.LOW));

    final HiveSqlDialect hive2_2_Dialect =
        new HiveSqlDialect(SqlDialect.EMPTY_CONTEXT
            .withDatabaseMajorVersion(2)
            .withDatabaseMinorVersion(2)
            .withNullCollation(NullCollation.LOW));

    final String query = "SELECT row_number() over "
        + "(order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY hire_date DESC NULLS FIRST)\n"
        + "FROM foodmart.employee";
    sql(query).dialect(hive2_1Dialect).ok(expected);
    sql(query).dialect(hive2_2_Dialect).ok(expected);
  }

  @Test void testHiveSelectQueryWithOrderByDescAndHighNullsWithVersion20() {
    final HiveSqlDialect hive2_1_0_Dialect =
        new HiveSqlDialect(HiveSqlDialect.DEFAULT_CONTEXT
            .withDatabaseMajorVersion(2)
            .withDatabaseMinorVersion(0)
            .withNullCollation(NullCollation.LOW));
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL DESC, `product_id` DESC";
    sql(query).dialect(hive2_1_0_Dialect).ok(expected);
  }

  @Test void testHiveSelectQueryWithOverDescAndHighNullsWithVersion20() {
    final HiveSqlDialect hive2_1_0_Dialect =
        new HiveSqlDialect(SqlDialect.EMPTY_CONTEXT
            .withDatabaseMajorVersion(2)
            .withDatabaseMinorVersion(0)
            .withNullCollation(NullCollation.LOW));
    final String query = "SELECT row_number() over "
        + "(order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER "
        + "(ORDER BY hire_date IS NULL DESC, hire_date DESC)\n"
        + "FROM foodmart.employee";
    sql(query).dialect(hive2_1_0_Dialect).ok(expected);
  }

  @Test void testJethroDataSelectQueryWithOrderByDescAndNullsFirstShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";

    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"product_id\", \"product_id\" DESC";
    sql(query).dialect(jethroDataSqlDialect()).ok(expected);
  }

  @Test void testJethroDataSelectQueryWithOverDescAndNullsFirstShouldBeEmulated() {
    final String query = "SELECT row_number() over "
            + "(order by \"hire_date\" desc nulls first) FROM \"employee\"";

    final String expected = "SELECT ROW_NUMBER() OVER "
            + "(ORDER BY \"hire_date\", \"hire_date\" DESC)\n"
            + "FROM \"foodmart\".\"employee\"";
    sql(query).dialect(jethroDataSqlDialect()).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOrderByDescAndNullsFirstShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL DESC, `product_id` DESC";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOverDescAndNullsFirstShouldBeEmulated() {
    final String query = "SELECT row_number() over "
            + "(order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER "
            + "(ORDER BY `hire_date` IS NULL DESC, `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOrderByAscAndNullsLastShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL, `product_id`";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOverAscAndNullsLastShouldBeEmulated() {
    final String query = "SELECT row_number() over "
            + "(order by \"hire_date\" nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER "
            + "(ORDER BY `hire_date` IS NULL, `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOrderByAscNullsFirstShouldNotAddNullEmulation() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id`";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOverAscNullsFirstShouldNotAddNullEmulation() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOrderByDescNullsLastShouldNotAddNullEmulation() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` DESC";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlSelectQueryWithOverDescNullsLastShouldNotAddNullEmulation() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(MysqlSqlDialect.DEFAULT).ok(expected);
  }

  @Test void testMySqlCastToVarcharWithLessThanMaxPrecision() {
    final String query = "select cast(\"product_id\" as varchar(50)), \"product_id\" "
        + "from \"product\" ";
    final String expected = "SELECT CAST(`product_id` AS CHAR(50)), `product_id`\n"
        + "FROM `foodmart`.`product`";
    sql(query).withMysql().ok(expected);
  }

  @Test void testMySqlCastToTimestamp() {
    final String query = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > cast(\"hire_date\" as TIMESTAMP) ";
    final String expected = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND)"
        + " > CAST(`hire_date` AS DATETIME)";
    sql(query).withMysql().ok(expected);
  }

  @Test void testMySqlCastToVarcharWithGreaterThanMaxPrecision() {
    final String query = "select cast(\"product_id\" as varchar(500)), \"product_id\" "
        + "from \"product\" ";
    final String expected = "SELECT CAST(`product_id` AS CHAR(255)), `product_id`\n"
        + "FROM `foodmart`.`product`";
    sql(query).withMysql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6866">[CALCITE-6866]
   * PostgreSQLDialect support to unparse LISTAGG aggregate function</a>. */
  @Test void testPostgresqlLISTAGG() {
    final String query = "SELECT \"product_class_id\","
        + "LISTAGG(CAST(\"brand_name\" AS VARCHAR), ',') "
        + "FROM \"foodmart\".\"product\" group by \"product_class_id\"";

    sql(query).withPostgresql().ok("SELECT \"product_class_id\", "
        + "STRING_AGG(CAST(\"brand_name\" AS VARCHAR), ',')\n"
        + "FROM \"foodmart\".\"product\"\nGROUP BY \"product_class_id\"");
  }

  @Test void testMySqlUnparseListAggCall() {
    final String query = "select\n"
        + "listagg(distinct \"product_name\", ',') within group(order by \"cases_per_pallet\"),\n"
        + "listagg(\"product_name\", ',') within group(order by \"cases_per_pallet\"),\n"
        + "listagg(distinct \"product_name\") within group(order by \"cases_per_pallet\" desc),\n"
        + "listagg(distinct \"product_name\", ',') within group(order by \"cases_per_pallet\"),\n"
        + "listagg(\"product_name\"),\n"
        + "listagg(\"product_name\", ',')\n"
        + "from \"product\"\n"
        + "group by \"product_id\"\n";
    final String expected = "SELECT GROUP_CONCAT(DISTINCT `product_name` "
        + "ORDER BY `cases_per_pallet` IS NULL, `cases_per_pallet` SEPARATOR ','), "
        + "GROUP_CONCAT(`product_name` "
        + "ORDER BY `cases_per_pallet` IS NULL, `cases_per_pallet` SEPARATOR ','), "
        + "GROUP_CONCAT(DISTINCT `product_name` "
        + "ORDER BY `cases_per_pallet` IS NULL DESC, `cases_per_pallet` DESC), "
        + "GROUP_CONCAT(DISTINCT `product_name` "
        + "ORDER BY `cases_per_pallet` IS NULL, `cases_per_pallet` SEPARATOR ','), "
        + "GROUP_CONCAT(`product_name`), GROUP_CONCAT(`product_name` SEPARATOR ',')\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_id`";
    sql(query).withMysql().ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOrderByAscNullsLastAndNoEmulation() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id`";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOverAscNullsLastAndNoEmulation() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOrderByAscNullsFirstAndNullEmulation() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL DESC, `product_id`";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOverAscNullsFirstAndNullEmulation() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
            + "OVER (ORDER BY `hire_date` IS NULL DESC, `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOrderByDescNullsFirstAndNoEmulation() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` DESC";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOverDescNullsFirstAndNoEmulation() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOrderByDescNullsLastAndNullEmulation() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL, `product_id` DESC";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithHighNullsSelectWithOverDescNullsLastAndNullEmulation() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
            + "OVER (ORDER BY `hire_date` IS NULL, `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.HIGH)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOrderByDescAndNullsFirstShouldNotBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` DESC";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOverDescAndNullsFirstShouldNotBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOrderByAscAndNullsFirstShouldNotBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id`";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOverAscAndNullsFirstShouldNotBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOrderByDescAndNullsLastShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL, `product_id` DESC";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOverDescAndNullsLastShouldBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
            + "OVER (ORDER BY `hire_date` IS NULL, `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOrderByAscAndNullsLastShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL, `product_id`";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithFirstNullsSelectWithOverAscAndNullsLastShouldBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
            + "OVER (ORDER BY `hire_date` IS NULL, `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.FIRST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOrderByDescAndNullsFirstShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL DESC, `product_id` DESC";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOverDescAndNullsFirstShouldBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
            + "OVER (ORDER BY `hire_date` IS NULL DESC, `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOrderByAscAndNullsFirstShouldBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls first";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` IS NULL DESC, `product_id`";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOverAscAndNullsFirstShouldBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" nulls first) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() "
            + "OVER (ORDER BY `hire_date` IS NULL DESC, `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOrderByDescAndNullsLastShouldNotBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" desc nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id` DESC";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOverDescAndNullsLastShouldNotBeEmulated() {
    final String query = "SELECT row_number() "
            + "over (order by \"hire_date\" desc nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date` DESC)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOrderByAscAndNullsLastShouldNotBeEmulated() {
    final String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" nulls last";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `product_id`";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  @Test void testMySqlWithLastNullsSelectWithOverAscAndNullsLastShouldNotBeEmulated() {
    final String query = "SELECT row_number() over "
            + "(order by \"hire_date\" nulls last) FROM \"employee\"";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY `hire_date`)\n"
            + "FROM `foodmart`.`employee`";
    sql(query).dialect(mySqlDialect(NullCollation.LAST)).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6699">[CALCITE-6699]
   * Invalid unparse for Varchar in StarRocksDialect </a>. */
  @Test void testStarRocksCastToVarcharWithLessThanMaxPrecision() {
    final String query = "select cast(\"product_id\" as varchar(50)), \"product_id\" "
        + "from \"product\" ";
    final String expected = "SELECT CAST(`product_id` AS VARCHAR(50)), `product_id`\n"
        + "FROM `foodmart`.`product`";
    sql(query).withStarRocks().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6699">[CALCITE-6699]
   * Invalid unparse for Varchar in StarRocksDialect </a>. */
  @Test void testStarRocksCastToVarcharWithGreaterThanMaxPrecision() {
    final String query = "select cast(\"product_id\" as varchar(150000)), \"product_id\" "
        + "from \"product\" ";
    final String expected = "SELECT CAST(`product_id` AS VARCHAR(65533)), `product_id`\n"
        + "FROM `foodmart`.`product`";
    sql(query).withStarRocks().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6699">[CALCITE-6699]
   * Invalid unparse for Varchar in StarRocksDialect </a>. */
  @Test void testStarRocksCastToVarcharWithDefaultPrecision() {
    final String query = "select cast(\"product_id\" as varchar), \"product_id\" "
        + "from \"product\" ";
    final String expected = "SELECT CAST(`product_id` AS VARCHAR), `product_id`\n"
        + "FROM `foodmart`.`product`";
    sql(query).withStarRocks().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6419">[CALCITE-6419]
   * Invalid unparse for VARCHAR without precision in HiveSqlDialect And SparkSqlDialect</a>. */
  @Test void testCastToVarchar() {
    String query = "select cast(\"product_id\" as varchar) from \"product\"";
    final String expectedClickHouse = "SELECT CAST(`product_id` AS `String`)\n"
        + "FROM `foodmart`.`product`";
    final String expectedMysql = "SELECT CAST(`product_id` AS CHAR)\n"
        + "FROM `foodmart`.`product`";
    final String expectedHive = "SELECT CAST(`product_id` AS STRING)\n"
        + "FROM `foodmart`.`product`";
    final String expectedSpark = "SELECT CAST(`product_id` AS STRING)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withClickHouse().ok(expectedClickHouse)
        .withMysql().ok(expectedMysql)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedSpark);
  }

  @Test void testCastToVarcharWithPrecision() {
    String query = "select cast(\"product_id\" as varchar(5)) from \"product\"";
    final String expectedMysql = "SELECT CAST(`product_id` AS CHAR(5))\n"
        + "FROM `foodmart`.`product`";
    final String expectedHive = "SELECT CAST(`product_id` AS VARCHAR(5))\n"
        + "FROM `foodmart`.`product`";
    final String expectedSpark = "SELECT CAST(`product_id` AS STRING)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withMysql().ok(expectedMysql)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedSpark);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6900">[CALCITE-6900]
   * Support Char type cast in ClickHouse Dialect</a>. */
  @Test void testCastToChar() {
    String query = "select cast(\"product_id\" as char) from \"product\"";
    final String expectedMysql = "SELECT CAST(`product_id` AS CHAR)\n"
        + "FROM `foodmart`.`product`";
    final String expectedMssql = "SELECT CAST([product_id] AS CHAR)\n"
        + "FROM [foodmart].[product]";
    final String expectedHive = "SELECT CAST(`product_id` AS CHAR(1))\n"
        + "FROM `foodmart`.`product`";
    final String expectedSpark = "SELECT CAST(`product_id` AS CHAR(1))\n"
        + "FROM `foodmart`.`product`";
    final String expectedClickHouse = "SELECT CAST(`product_id` AS `FixedString(1)`)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withMysql().ok(expectedMysql)
        .withMssql().ok(expectedMssql)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedSpark)
        .withClickHouse().ok(expectedClickHouse);
  }

  @Test void testCastToCharWithPrecision() {
    String query = "select cast(\"product_id\" as char(5)) from \"product\"";
    final String expectedMysql = "SELECT CAST(`product_id` AS CHAR(5))\n"
        + "FROM `foodmart`.`product`";
    final String expectedMssql = "SELECT CAST([product_id] AS CHAR(5))\n"
        + "FROM [foodmart].[product]";
    final String expectedHive = "SELECT CAST(`product_id` AS CHAR(5))\n"
        + "FROM `foodmart`.`product`";
    final String expectedSpark = "SELECT CAST(`product_id` AS CHAR(5))\n"
        + "FROM `foodmart`.`product`";
    final String expectedClickHouse = "SELECT CAST(`product_id` AS `FixedString(5)`)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withMysql().ok(expectedMysql)
        .withMssql().ok(expectedMssql)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedSpark)
        .withClickHouse().ok(expectedClickHouse);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7067">[CALCITE-7067]
   * Maximum precision of unsigned bigint type in MysqlSqlDialect should be 20</a>. */
  @Test void testCastToUBigInt() {
    String query = "select cast(18446744073709551615 as bigint unsigned) from \"product\"";
    final String expectedMysql = "SELECT CAST(18446744073709551615 AS UNSIGNED)\n"
        + "FROM `foodmart`.`product`";
    final String errMsg = "org.apache.calcite.runtime.CalciteContextException: "
        + "From line 1, column 13 to line 1, column 32: "
        + "Numeric literal '18446744073709551615' out of range";
    sql(query)
        .withMysql().ok(expectedMysql)
        .withPostgresql().throws_(errMsg)
        .withOracle().throws_(errMsg);
  }

  @Test void testSelectQueryWithLimitClauseWithoutOrder() {
    String query = "select \"product_id\" from \"product\" limit 100 offset 10";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10 ROWS\n"
        + "FETCH NEXT 100 ROWS ONLY";
    final String expectedClickHouse = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "LIMIT 10, 100";
    final String expectedPresto = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10\n"
        + "LIMIT 100";
    final String expectedTrino = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10 ROWS\n"
        + "FETCH NEXT 100 ROWS ONLY";
    final String expectedStarRocks = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    sql(query)
        .ok(expected)
        .withClickHouse().ok(expectedClickHouse)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testSelectQueryWithLimitOffsetClause() {
    String query = "select \"product_id\" from \"product\"\n"
        + "order by \"net_weight\" asc limit 100 offset 10";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"net_weight\"\n"
        + "OFFSET 10 ROWS\n"
        + "FETCH NEXT 100 ROWS ONLY";
    // BigQuery uses LIMIT/OFFSET, and nulls sort low by default
    final String expectedBigQuery = "SELECT product_id\n"
        + "FROM foodmart.product\n"
        + "ORDER BY net_weight NULLS LAST\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    final String expectedStarRocks = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `net_weight` IS NULL, `net_weight`\n"
        + "LIMIT 100\n"
        + "OFFSET 10";
    sql(query).ok(expected)
        .withBigQuery().ok(expectedBigQuery)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testSelectQueryWithParameters() {
    String query = "select * from \"product\" "
        + "where \"product_id\" = ? "
        + "AND ? >= \"shelf_width\"";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" = ? "
        + "AND ? >= \"shelf_width\"";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithFetchOffsetClause() {
    String query = "select \"product_id\" from \"product\"\n"
        + "order by \"product_id\" offset 10 rows fetch next 100 rows only";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"product_id\"\n"
        + "OFFSET 10 ROWS\n"
        + "FETCH NEXT 100 ROWS ONLY";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithFetchClause() {
    String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "order by \"product_id\" fetch next 100 rows only";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"product_id\"\n"
        + "FETCH NEXT 100 ROWS ONLY";
    final String expectedMssql10 = "SELECT TOP (100) [product_id]\n"
        + "FROM [foodmart].[product]\n"
        + "ORDER BY CASE WHEN [product_id] IS NULL THEN 1 ELSE 0 END, [product_id]";
    final String expectedMssql = "SELECT TOP (100) [product_id]\n"
        + "FROM [foodmart].[product]\n"
        + "ORDER BY CASE WHEN [product_id] IS NULL THEN 1 ELSE 0 END, [product_id]";
    final String expectedSybase = "SELECT TOP (100) product_id\n"
        + "FROM foodmart.product\n"
        + "ORDER BY product_id";
    sql(query).ok(expected)
        .withMssql(10).ok(expectedMssql10)
        .withMssql(11).ok(expectedMssql)
        .withMssql(14).ok(expectedMssql)
        .withSybase().ok(expectedSybase);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testFetchExpressionWithLimitDialect() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "fetch next (1 + 2) rows only";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "LIMIT 3";
    sql(query).withMysql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7662">[CALCITE-7662]
   * Add expression support for OFFSET</a>. */
  @Test void testOffsetExpressionWithLimitDialect() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "offset 1 + 2 rows";
    final String expected = "SELECT `product_id`\n"
        + "FROM `foodmart`.`product`\n"
        + "LIMIT 18446744073709551615\n"
        + "OFFSET 3";
    sql(query).withMysql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testNegativeFetchExpressionIsRejectedBeforeSqlGeneration() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "fetch next (0 - 1) rows only";
    final String error =
        "FETCH value -1 is out of range; expected a non-negative value";
    sql(query).throws_(error);
    sql(query).withMysql().throws_(error);
    sql(query).withSQLite().throws_(error);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7662">[CALCITE-7662]
   * Add expression support for OFFSET</a>. */
  @Test void testNegativeOffsetExpressionIsRejectedBeforeSqlGeneration() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "offset 0 - 1 rows";
    final String error =
        "OFFSET value -1 is out of range; expected a non-negative value";
    sql(query).throws_(error);
    sql(query).withMysql().throws_(error);
    sql(query).withSQLite().throws_(error);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testParameterizedFetchExpressionWithLimitDialect() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "fetch next (? + 1) rows only";
    sql(query).withMysql().throws_(
        "LIMIT dialect does not support FETCH expressions that cannot "
            + "be reduced to a literal");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7662">[CALCITE-7662]
   * Add expression support for OFFSET</a>. */
  @Test void testParameterizedOffsetExpressionWithLimitDialect() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "offset ? + 1 rows";
    sql(query).withMysql().throws_(
        "LIMIT dialect does not support OFFSET expressions that cannot "
            + "be reduced to a literal");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testParameterizedFetchExpressionWithSQLite() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "fetch next (? + 1) rows only";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "LIMIT ? + 1";
    sql(query).withSQLite().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7662">[CALCITE-7662]
   * Add expression support for OFFSET</a>. */
  @Test void testParameterizedOffsetExpressionWithSQLite() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "offset ? + 1 rows";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "LIMIT -1\n"
        + "OFFSET ? + 1";
    sql(query).withSQLite().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7662">[CALCITE-7662]
   * Add expression support for OFFSET</a>. */
  @Test void testDynamicOffsetExpressionIsNotReduced() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "offset extract(day from current_date) rows";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET EXTRACT(DAY FROM CURRENT_DATE) ROWS";
    sql(query).ok(expected);
    sql(query).withPostgresql().ok(expected);
    sql(query).withMysql().throws_(
        "LIMIT dialect does not support OFFSET expressions that cannot "
            + "be reduced to a literal");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testDynamicFetchExpressionIsNotReduced() {
    final String query = "select \"product_id\"\n"
        + "from \"product\"\n"
        + "fetch next (extract(day from current_date)) rows only";
    final String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "FETCH NEXT (EXTRACT(DAY FROM CURRENT_DATE)) ROWS ONLY";
    sql(query).ok(expected);
    sql(query).withMysql().throws_(
        "LIMIT dialect does not support FETCH expressions that cannot "
            + "be reduced to a literal");
  }

  @Test void testSelectQueryComplex() {
    String query =
        "select count(*), \"units_per_case\" from \"product\" where \"cases_per_pallet\" > 100 "
            + "group by \"product_id\", \"units_per_case\" order by \"units_per_case\" desc";
    final String expected = "SELECT COUNT(*), \"units_per_case\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE CAST(\"cases_per_pallet\" AS INTEGER) > 100\n"
        + "GROUP BY \"product_id\", \"units_per_case\"\n"
        + "ORDER BY \"units_per_case\" DESC";
    sql(query).ok(expected);
  }

  @Test void testSelectQueryWithGroup() {
    String query = "select"
        + " count(*), sum(\"employee_id\") from \"reserve_employee\" "
        + "where \"hire_date\" > '2015-01-01' "
        + "and (\"position_title\" = 'SDE' or \"position_title\" = 'SDM') "
        + "group by \"store_id\", \"position_title\"";
    final String expected = "SELECT COUNT(*), SUM(\"employee_id\")\n"
        + "FROM \"foodmart\".\"reserve_employee\"\n"
        + "WHERE \"hire_date\" > '2015-01-01' "
        + "AND (\"position_title\" = 'SDE' OR \"position_title\" = 'SDM')\n"
        + "GROUP BY \"store_id\", \"position_title\"";
    sql(query).ok(expected);
  }

  @Test void testSimpleJoin() {
    String query = "select *\n"
        + "from \"sales_fact_1997\" as s\n"
        + "join \"customer\" as c on s.\"customer_id\" = c.\"customer_id\"\n"
        + "join \"product\" as p on s.\"product_id\" = p.\"product_id\"\n"
        + "join \"product_class\" as pc\n"
        + "  on p.\"product_class_id\" = pc.\"product_class_id\"\n"
        + "where c.\"city\" = 'San Francisco'\n"
        + "and pc.\"product_department\" = 'Snacks'\n";
    final String expected = "SELECT "
        + "\"sales_fact_1997\".\"product_id\" AS \"product_id\", "
        + "\"sales_fact_1997\".\"time_id\" AS \"time_id\", "
        + "\"sales_fact_1997\".\"customer_id\" AS \"customer_id\", "
        + "\"sales_fact_1997\".\"promotion_id\" AS \"promotion_id\", "
        + "\"sales_fact_1997\".\"store_id\" AS \"store_id\", "
        + "\"sales_fact_1997\".\"store_sales\" AS \"store_sales\", "
        + "\"sales_fact_1997\".\"store_cost\" AS \"store_cost\", "
        + "\"sales_fact_1997\".\"unit_sales\" AS \"unit_sales\", "
        + "\"customer\".\"customer_id\" AS \"customer_id0\", "
        + "\"customer\".\"account_num\" AS \"account_num\", "
        + "\"customer\".\"lname\" AS \"lname\", "
        + "\"customer\".\"fname\" AS \"fname\", "
        + "\"customer\".\"mi\" AS \"mi\", "
        + "\"customer\".\"address1\" AS \"address1\", "
        + "\"customer\".\"address2\" AS \"address2\", "
        + "\"customer\".\"address3\" AS \"address3\", "
        + "\"customer\".\"address4\" AS \"address4\", "
        + "\"customer\".\"city\" AS \"city\", "
        + "\"customer\".\"state_province\" AS \"state_province\", "
        + "\"customer\".\"postal_code\" AS \"postal_code\", "
        + "\"customer\".\"country\" AS \"country\", "
        + "\"customer\".\"customer_region_id\" AS \"customer_region_id\", "
        + "\"customer\".\"phone1\" AS \"phone1\", "
        + "\"customer\".\"phone2\" AS \"phone2\", "
        + "\"customer\".\"birthdate\" AS \"birthdate\", "
        + "\"customer\".\"marital_status\" AS \"marital_status\", "
        + "\"customer\".\"yearly_income\" AS \"yearly_income\", "
        + "\"customer\".\"gender\" AS \"gender\", "
        + "\"customer\".\"total_children\" AS \"total_children\", "
        + "\"customer\".\"num_children_at_home\" AS \"num_children_at_home\", "
        + "\"customer\".\"education\" AS \"education\", "
        + "\"customer\".\"date_accnt_opened\" AS \"date_accnt_opened\", "
        + "\"customer\".\"member_card\" AS \"member_card\", "
        + "\"customer\".\"occupation\" AS \"occupation\", "
        + "\"customer\".\"houseowner\" AS \"houseowner\", "
        + "\"customer\".\"num_cars_owned\" AS \"num_cars_owned\", "
        + "\"customer\".\"fullname\" AS \"fullname\", "
        + "\"product\".\"product_class_id\" AS \"product_class_id\", "
        + "\"product\".\"product_id\" AS \"product_id0\", "
        + "\"product\".\"brand_name\" AS \"brand_name\", "
        + "\"product\".\"product_name\" AS \"product_name\", "
        + "\"product\".\"SKU\" AS \"SKU\", "
        + "\"product\".\"SRP\" AS \"SRP\", "
        + "\"product\".\"gross_weight\" AS \"gross_weight\", "
        + "\"product\".\"net_weight\" AS \"net_weight\", "
        + "\"product\".\"recyclable_package\" AS \"recyclable_package\", "
        + "\"product\".\"low_fat\" AS \"low_fat\", "
        + "\"product\".\"units_per_case\" AS \"units_per_case\", "
        + "\"product\".\"cases_per_pallet\" AS \"cases_per_pallet\", "
        + "\"product\".\"shelf_width\" AS \"shelf_width\", "
        + "\"product\".\"shelf_height\" AS \"shelf_height\", "
        + "\"product\".\"shelf_depth\" AS \"shelf_depth\", "
        + "\"product_class\".\"product_class_id\" AS \"product_class_id0\", "
        + "\"product_class\".\"product_subcategory\" AS \"product_subcategory\", "
        + "\"product_class\".\"product_category\" AS \"product_category\", "
        + "\"product_class\".\"product_department\" AS \"product_department\", "
        + "\"product_class\".\"product_family\" AS \"product_family\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "INNER JOIN \"foodmart\".\"customer\" "
        + "ON \"sales_fact_1997\".\"customer_id\" = \"customer\""
        + ".\"customer_id\"\n"
        + "INNER JOIN \"foodmart\".\"product\" "
        + "ON \"sales_fact_1997\".\"product_id\" = \"product\".\"product_id\"\n"
        + "INNER JOIN \"foodmart\".\"product_class\" "
        + "ON \"product\".\"product_class_id\" = \"product_class\""
        + ".\"product_class_id\"\n"
        + "WHERE \"customer\".\"city\" = 'San Francisco' AND "
        + "\"product_class\".\"product_department\" = 'Snacks'";
    sql(query).ok(expected);
  }

  @Test void testSimpleJoinUsing() {
    String query = "select *\n"
        + "from \"sales_fact_1997\" as s\n"
        + "  join \"customer\" as c using (\"customer_id\")\n"
        + "  join \"product\" as p using (\"product_id\")\n"
        + "  join \"product_class\" as pc using (\"product_class_id\")\n"
        + "where c.\"city\" = 'San Francisco'\n"
        + "and pc.\"product_department\" = 'Snacks'\n";
    final String expected = "SELECT"
        + " \"product\".\"product_class_id\","
        + " \"sales_fact_1997\".\"product_id\","
        + " \"sales_fact_1997\".\"customer_id\","
        + " \"sales_fact_1997\".\"time_id\","
        + " \"sales_fact_1997\".\"promotion_id\","
        + " \"sales_fact_1997\".\"store_id\","
        + " \"sales_fact_1997\".\"store_sales\","
        + " \"sales_fact_1997\".\"store_cost\","
        + " \"sales_fact_1997\".\"unit_sales\","
        + " \"customer\".\"account_num\","
        + " \"customer\".\"lname\","
        + " \"customer\".\"fname\","
        + " \"customer\".\"mi\","
        + " \"customer\".\"address1\","
        + " \"customer\".\"address2\","
        + " \"customer\".\"address3\","
        + " \"customer\".\"address4\","
        + " \"customer\".\"city\","
        + " \"customer\".\"state_province\","
        + " \"customer\".\"postal_code\","
        + " \"customer\".\"country\","
        + " \"customer\".\"customer_region_id\","
        + " \"customer\".\"phone1\","
        + " \"customer\".\"phone2\","
        + " \"customer\".\"birthdate\","
        + " \"customer\".\"marital_status\","
        + " \"customer\".\"yearly_income\","
        + " \"customer\".\"gender\","
        + " \"customer\".\"total_children\","
        + " \"customer\".\"num_children_at_home\","
        + " \"customer\".\"education\","
        + " \"customer\".\"date_accnt_opened\","
        + " \"customer\".\"member_card\","
        + " \"customer\".\"occupation\","
        + " \"customer\".\"houseowner\","
        + " \"customer\".\"num_cars_owned\","
        + " \"customer\".\"fullname\","
        + " \"product\".\"brand_name\","
        + " \"product\".\"product_name\","
        + " \"product\".\"SKU\","
        + " \"product\".\"SRP\","
        + " \"product\".\"gross_weight\","
        + " \"product\".\"net_weight\","
        + " \"product\".\"recyclable_package\","
        + " \"product\".\"low_fat\","
        + " \"product\".\"units_per_case\","
        + " \"product\".\"cases_per_pallet\","
        + " \"product\".\"shelf_width\","
        + " \"product\".\"shelf_height\","
        + " \"product\".\"shelf_depth\","
        + " \"product_class\".\"product_subcategory\","
        + " \"product_class\".\"product_category\","
        + " \"product_class\".\"product_department\","
        + " \"product_class\".\"product_family\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "INNER JOIN \"foodmart\".\"customer\" "
        + "ON \"sales_fact_1997\".\"customer_id\" = \"customer\""
        + ".\"customer_id\"\n"
        + "INNER JOIN \"foodmart\".\"product\" "
        + "ON \"sales_fact_1997\".\"product_id\" = \"product\".\"product_id\"\n"
        + "INNER JOIN \"foodmart\".\"product_class\" "
        + "ON \"product\".\"product_class_id\" = \"product_class\""
        + ".\"product_class_id\"\n"
        + "WHERE \"customer\".\"city\" = 'San Francisco' AND "
        + "\"product_class\".\"product_department\" = 'Snacks'";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1636">[CALCITE-1636]
   * JDBC adapter generates wrong SQL for self join with sub-query</a>. */
  @Test void testSubQueryAlias() {
    String query = "select t1.\"customer_id\", t2.\"customer_id\"\n"
        + "from (select \"customer_id\" from \"sales_fact_1997\") as t1\n"
        + "inner join (select \"customer_id\" from \"sales_fact_1997\") t2\n"
        + "on t1.\"customer_id\" = t2.\"customer_id\"";
    final String expected = "SELECT *\n"
        + "FROM (SELECT sales_fact_1997.customer_id\n"
        + "FROM foodmart.sales_fact_1997 AS sales_fact_1997) AS t\n"
        + "INNER JOIN (SELECT sales_fact_19970.customer_id\n"
        + "FROM foodmart.sales_fact_1997 AS sales_fact_19970) AS t0 ON t.customer_id = t0.customer_id";

    sql(query).withDb2().ok(expected);
  }

  @Test void testCartesianProductWithCommaSyntax() {
    String query = "select * from \"department\" , \"employee\"";
    String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"department\",\n"
        + "\"foodmart\".\"employee\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2652">[CALCITE-2652]
   * SqlNode to SQL conversion fails if the join condition references a BOOLEAN
   * column</a>. */
  @Test void testJoinOnBoolean() {
    final String sql = "SELECT 1\n"
        + "from emps\n"
        + "join emp on (emp.deptno = emps.empno and manager)";
    final String s = sql(sql).schema(CalciteAssert.SchemaSpec.POST).exec();
    assertThat(s, notNullValue()); // sufficient that conversion did not throw
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4249">[CALCITE-4249]
   * JDBC adapter cannot translate NOT LIKE in join condition</a>. */
  @Test void testJoinOnNotLike() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .scan("DEPT")
        .join(JoinRelType.LEFT,
            b.and(
                b.equals(b.field(2, 0, "DEPTNO"),
                    b.field(2, 1, "DEPTNO")),
                b.not(
                    b.call(SqlStdOperatorTable.LIKE,
                        b.field(2, 1, "DNAME"),
                        b.literal("ACCOUNTING")))))
        .build();
    final String expectedSql = "SELECT *\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "LEFT JOIN \"scott\".\"DEPT\" "
        + "ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\" "
        + "AND \"DEPT\".\"DNAME\" NOT LIKE 'ACCOUNTING'";
    relFn(relFn).ok(expectedSql);
  }

  @Test void testCartesianProductWithInnerJoinSyntax() {
    String query = "select * from \"department\"\n"
        + "INNER JOIN \"employee\" ON TRUE";
    String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"department\",\n"
        + "\"foodmart\".\"employee\"";
    sql(query).ok(expected);
  }

  @Test void testFullJoinOnTrueCondition() {
    String query = "select * from \"department\"\n"
        + "FULL JOIN \"employee\" ON TRUE";
    String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"department\"\n"
        + "FULL JOIN \"foodmart\".\"employee\" ON TRUE";
    sql(query).ok(expected);
  }

  @Test void testCaseOnSubQuery() {
    String query = "SELECT CASE WHEN v.g IN (0, 1) THEN 0 ELSE 1 END\n"
        + "FROM (SELECT * FROM \"foodmart\".\"customer\") AS c,\n"
        + "  (SELECT 0 AS g) AS v\n"
        + "GROUP BY v.g";
    final String expected = "SELECT"
        + " CASE WHEN \"t0\".\"G\" IN (0, 1) THEN 0 ELSE 1 END\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"customer\") AS \"t\",\n"
        + "(VALUES (0)) AS \"t0\" (\"G\")\n"
        + "GROUP BY \"t0\".\"G\"";
    sql(query).ok(expected);
  }

  @Test void testSimpleIn() {
    String query = "select * from \"department\" where \"department_id\" in (\n"
        + "  select \"department_id\" from \"employee\"\n"
        + "  where \"store_id\" < 150)";
    final String expected = "SELECT "
        + "\"department\".\"department_id\", \"department\""
        + ".\"department_description\"\n"
        + "FROM \"foodmart\".\"department\"\n"
        + "INNER JOIN "
        + "(SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE \"store_id\" < 150\n"
        + "GROUP BY \"department_id\") AS \"t1\" "
        + "ON \"department\".\"department_id\" = \"t1\".\"department_id\"";
    sql(query).withConfig(c -> c.withExpand(true)).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1332">[CALCITE-1332]
   * DB2 should always use aliases for tables: x.y.z AS z</a>. */
  @Test void testDb2DialectJoinStar() {
    String query = "select * "
        + "from \"foodmart\".\"employee\" A "
        + "join \"foodmart\".\"department\" B\n"
        + "on A.\"department_id\" = B.\"department_id\"";
    final String expected = "SELECT *\n"
        + "FROM foodmart.employee AS employee\n"
        + "INNER JOIN foodmart.department AS department "
        + "ON employee.department_id = department.department_id";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectSelfJoinStar() {
    String query = "select * "
        + "from \"foodmart\".\"employee\" A join \"foodmart\".\"employee\" B\n"
        + "on A.\"department_id\" = B.\"department_id\"";
    final String expected = "SELECT *\n"
        + "FROM foodmart.employee AS employee\n"
        + "INNER JOIN foodmart.employee AS employee0 "
        + "ON employee.department_id = employee0.department_id";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectJoin() {
    String query = "select A.\"employee_id\", B.\"department_id\" "
        + "from \"foodmart\".\"employee\" A join \"foodmart\".\"department\" B\n"
        + "on A.\"department_id\" = B.\"department_id\"";
    final String expected = "SELECT"
        + " employee.employee_id, department.department_id\n"
        + "FROM foodmart.employee AS employee\n"
        + "INNER JOIN foodmart.department AS department "
        + "ON employee.department_id = department.department_id";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectSelfJoin() {
    String query = "select A.\"employee_id\", B.\"employee_id\" from "
        + "\"foodmart\".\"employee\" A join \"foodmart\".\"employee\" B\n"
        + "on A.\"department_id\" = B.\"department_id\"";
    final String expected = "SELECT"
        + " employee.employee_id, employee0.employee_id AS employee_id0\n"
        + "FROM foodmart.employee AS employee\n"
        + "INNER JOIN foodmart.employee AS employee0 "
        + "ON employee.department_id = employee0.department_id";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectWhere() {
    String query = "select A.\"employee_id\" from "
        + "\"foodmart\".\"employee\" A where A.\"department_id\" < 1000";
    final String expected = "SELECT employee.employee_id\n"
        + "FROM foodmart.employee AS employee\n"
        + "WHERE employee.department_id < 1000";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectJoinWhere() {
    String query = "select A.\"employee_id\", B.\"department_id\" "
        + "from \"foodmart\".\"employee\" A join \"foodmart\".\"department\" B\n"
        + "on A.\"department_id\" = B.\"department_id\" "
        + "where A.\"employee_id\" < 1000";
    final String expected = "SELECT"
        + " employee.employee_id, department.department_id\n"
        + "FROM foodmart.employee AS employee\n"
        + "INNER JOIN foodmart.department AS department "
        + "ON employee.department_id = department.department_id\n"
        + "WHERE employee.employee_id < 1000";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectSelfJoinWhere() {
    String query = "select A.\"employee_id\", B.\"employee_id\" from "
        + "\"foodmart\".\"employee\" A join \"foodmart\".\"employee\" B\n"
        + "on A.\"department_id\" = B.\"department_id\" "
        + "where B.\"employee_id\" < 2000";
    final String expected = "SELECT "
        + "employee.employee_id, employee0.employee_id AS employee_id0\n"
        + "FROM foodmart.employee AS employee\n"
        + "INNER JOIN foodmart.employee AS employee0 "
        + "ON employee.department_id = employee0.department_id\n"
        + "WHERE employee0.employee_id < 2000";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectCast() {
    String query = "select \"hire_date\", cast(\"hire_date\" as varchar(10)) "
        + "from \"foodmart\".\"reserve_employee\"";
    final String expected = "SELECT reserve_employee.hire_date, "
        + "CAST(reserve_employee.hire_date AS VARCHAR(10))\n"
        + "FROM foodmart.reserve_employee AS reserve_employee";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectSelectQueryWithGroupByHaving() {
    String query = "select count(*) from \"product\" "
        + "group by \"product_class_id\", \"product_id\" "
        + "having \"product_id\"  > 10";
    final String expected = "SELECT COUNT(*)\n"
        + "FROM foodmart.product AS product\n"
        + "GROUP BY product.product_class_id, product.product_id\n"
        + "HAVING product.product_id > 10";
    sql(query).withDb2().ok(expected);
  }


  @Test void testDb2DialectSelectQueryComplex() {
    String query = "select count(*), \"units_per_case\" "
        + "from \"product\" where \"cases_per_pallet\" > 100 "
        + "group by \"product_id\", \"units_per_case\" "
        + "order by \"units_per_case\" desc";
    final String expected = "SELECT COUNT(*), product.units_per_case\n"
        + "FROM foodmart.product AS product\n"
        + "WHERE CAST(product.cases_per_pallet AS INTEGER) > 100\n"
        + "GROUP BY product.product_id, product.units_per_case\n"
        + "ORDER BY product.units_per_case DESC";
    sql(query).withDb2().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4090">[CALCITE-4090]
   * DB2 aliasing breaks with a complex SELECT above a sub-query</a>. */
  @Test void testDb2SubQueryAlias() {
    String query = "select count(foo), \"units_per_case\"\n"
        + "from (select \"units_per_case\", \"cases_per_pallet\",\n"
        + "      \"product_id\", 1 as foo\n"
        + "  from \"product\")\n"
        + "where \"cases_per_pallet\" > 100\n"
        + "group by \"product_id\", \"units_per_case\"\n"
        + "order by \"units_per_case\" desc";
    final String expected = "SELECT COUNT(*), t.units_per_case\n"
        + "FROM (SELECT product.units_per_case, product.cases_per_pallet, "
        + "product.product_id, 1 AS FOO\n"
        + "FROM foodmart.product AS product) AS t\n"
        + "WHERE CAST(t.cases_per_pallet AS INTEGER) > 100\n"
        + "GROUP BY t.product_id, t.units_per_case\n"
        + "ORDER BY t.units_per_case DESC";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2SubQueryFromUnion() {
    String query = "select count(foo), \"units_per_case\"\n"
        + "from (select \"units_per_case\", \"cases_per_pallet\",\n"
        + "      \"product_id\", 1 as foo\n"
        + "  from \"product\"\n"
        + "  where \"cases_per_pallet\" > 100\n"
        + "  union all\n"
        + "  select \"units_per_case\", \"cases_per_pallet\",\n"
        + "      \"product_id\", 1 as foo\n"
        + "  from \"product\"\n"
        + "  where \"cases_per_pallet\" < 100)\n"
        + "where \"cases_per_pallet\" > 100\n"
        + "group by \"product_id\", \"units_per_case\"\n"
        + "order by \"units_per_case\" desc";
    final String expected = "SELECT COUNT(*), t3.units_per_case\n"
        + "FROM (SELECT product.units_per_case, product.cases_per_pallet, "
        + "product.product_id, 1 AS FOO\n"
        + "FROM foodmart.product AS product\n"
        + "WHERE CAST(product.cases_per_pallet AS INTEGER) > 100\n"
        + "UNION ALL\n"
        + "SELECT product0.units_per_case, product0.cases_per_pallet, "
        + "product0.product_id, 1 AS FOO\n"
        + "FROM foodmart.product AS product0\n"
        + "WHERE CAST(product0.cases_per_pallet AS INTEGER) < 100) AS t3\n"
        + "WHERE CAST(t3.cases_per_pallet AS INTEGER) > 100\n"
        + "GROUP BY t3.product_id, t3.units_per_case\n"
        + "ORDER BY t3.units_per_case DESC";
    sql(query).withDb2().ok(expected);
  }

  @Test void testDb2DialectSelectQueryWithGroup() {
    String query = "select count(*), sum(\"employee_id\") "
        + "from \"reserve_employee\" "
        + "where \"hire_date\" > '2015-01-01' "
        + "and (\"position_title\" = 'SDE' or \"position_title\" = 'SDM') "
        + "group by \"store_id\", \"position_title\"";
    final String expected = "SELECT"
        + " COUNT(*), SUM(reserve_employee.employee_id)\n"
        + "FROM foodmart.reserve_employee AS reserve_employee\n"
        + "WHERE reserve_employee.hire_date > '2015-01-01' "
        + "AND (reserve_employee.position_title = 'SDE' OR "
        + "reserve_employee.position_title = 'SDM')\n"
        + "GROUP BY reserve_employee.store_id, reserve_employee.position_title";
    sql(query).withDb2().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1372">[CALCITE-1372]
   * JDBC adapter generates SQL with wrong field names</a>. */
  @Test void testJoinPlan2() {
    final String sql = "SELECT v1.deptno, v2.deptno\n"
        + "FROM dept v1 LEFT JOIN emp v2 ON v1.deptno = v2.deptno\n"
        + "WHERE v2.job LIKE 'PRESIDENT'";
    final String expected = "SELECT \"DEPT\".\"DEPTNO\","
        + " \"EMP\".\"DEPTNO\" AS \"DEPTNO0\"\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "LEFT JOIN \"SCOTT\".\"EMP\""
        + " ON \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\"\n"
        + "WHERE \"EMP\".\"JOB\" LIKE 'PRESIDENT'";
    // DB2 does not have implicit aliases, so generates explicit "AS DEPT"
    // and "AS EMP"
    final String expectedDb2 = "SELECT DEPT.DEPTNO, EMP.DEPTNO AS DEPTNO0\n"
        + "FROM SCOTT.DEPT AS DEPT\n"
        + "LEFT JOIN SCOTT.EMP AS EMP ON DEPT.DEPTNO = EMP.DEPTNO\n"
        + "WHERE EMP.JOB LIKE 'PRESIDENT'";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected)
        .withDb2().ok(expectedDb2);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1422">[CALCITE-1422]
   * In JDBC adapter, allow IS NULL and IS NOT NULL operators in generated SQL
   * join condition</a>. */
  @Test void testSimpleJoinConditionWithIsNullOperators() {
    String query = "select *\n"
        + "from \"foodmart\".\"sales_fact_1997\" as \"t1\"\n"
        + "inner join \"foodmart\".\"customer\" as \"t2\"\n"
        + "on \"t1\".\"customer_id\" = \"t2\".\"customer_id\" or "
        + "(\"t1\".\"customer_id\" is null "
        + "and \"t2\".\"customer_id\" is null) or\n"
        + "\"t2\".\"occupation\" is null\n"
        + "inner join \"foodmart\".\"product\" as \"t3\"\n"
        + "on \"t1\".\"product_id\" = \"t3\".\"product_id\" or "
        + "(\"t1\".\"product_id\" is not null or "
        + "\"t3\".\"product_id\" is not null)";
    String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "INNER JOIN \"foodmart\".\"customer\" "
        + "ON \"sales_fact_1997\".\"customer_id\" = \"customer\".\"customer_id\""
        + " OR \"sales_fact_1997\".\"customer_id\" IS NULL"
        + " AND \"customer\".\"customer_id\" IS NULL"
        + " OR \"customer\".\"occupation\" IS NULL\n"
        + "INNER JOIN \"foodmart\".\"product\" "
        + "ON \"sales_fact_1997\".\"product_id\" = \"product\".\"product_id\""
        + " OR \"sales_fact_1997\".\"product_id\" IS NOT NULL"
        + " OR \"product\".\"product_id\" IS NOT NULL";
    // The hook prevents RelBuilder from removing "FALSE AND FALSE" and such
    try (Hook.Closeable ignore =
             Hook.REL_BUILDER_SIMPLIFY.addThread(Hook.propertyJ(false))) {
      sql(query).ok(expected);
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4610">[CALCITE-4610]
   * Join on range causes AssertionError in RelToSqlConverter</a>. */
  @Test void testJoinOnRange() {
    final String sql = "SELECT d.deptno, e.deptno\n"
        + "FROM dept d\n"
        + "LEFT JOIN emp e\n"
        + " ON d.deptno = e.deptno\n"
        + " AND d.deptno < 15\n"
        + " AND d.deptno > 10\n"
        + "WHERE e.job LIKE 'PRESIDENT'";
    final String expected = "SELECT \"DEPT\".\"DEPTNO\","
        + " \"EMP\".\"DEPTNO\" AS \"DEPTNO0\"\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "LEFT JOIN \"SCOTT\".\"EMP\" "
        + "ON \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\" "
        + "AND (CAST(\"DEPT\".\"DEPTNO\" AS INTEGER) > 10"
        + " AND CAST(\"DEPT\".\"DEPTNO\" AS INTEGER) < 15)\n"
        + "WHERE \"EMP\".\"JOB\" LIKE 'PRESIDENT'";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4620">[CALCITE-4620]
   * Join on CASE causes AssertionError in RelToSqlConverter</a>. */
  @Test void testJoinOnCase() {
    final String sql = "SELECT d.deptno, e.deptno\n"
        + "FROM dept AS d LEFT JOIN emp AS e\n"
        + " ON CASE WHEN e.job = 'PRESIDENT' THEN true ELSE d.deptno = 10 END\n"
        + "WHERE e.job LIKE 'PRESIDENT'";
    final String expected = "SELECT \"DEPT\".\"DEPTNO\", \"EMP\".\"DEPTNO\" AS \"DEPTNO0\"\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "LEFT JOIN \"SCOTT\".\"EMP\" ON \"EMP\".\"JOB\" = 'PRESIDENT' OR "
        + "CAST(\"DEPT\".\"DEPTNO\" AS INTEGER) = 10 AND \"EMP\".\"JOB\" = 'PRESIDENT' IS NOT TRUE\n"
        + "WHERE \"EMP\".\"JOB\" LIKE 'PRESIDENT'";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  @Test void testWhereCase() {
    final String sql = "SELECT d.deptno, e.deptno\n"
        + "FROM dept AS d LEFT JOIN emp AS e ON d.deptno = e.deptno\n"
        + "WHERE CASE WHEN e.job = 'PRESIDENT' THEN true\n"
        + "      ELSE d.deptno = 10 END\n";
    final String expected = "SELECT \"DEPT\".\"DEPTNO\","
        + " \"EMP\".\"DEPTNO\" AS \"DEPTNO0\"\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "LEFT JOIN \"SCOTT\".\"EMP\""
        + " ON \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\"\n"
        + "WHERE CASE WHEN \"EMP\".\"JOB\" = 'PRESIDENT' THEN TRUE"
        + " ELSE CAST(\"DEPT\".\"DEPTNO\" AS INTEGER) = 10 END";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1586">[CALCITE-1586]
   * JDBC adapter generates wrong SQL if UNION has more than two inputs</a>. */
  @Test void testThreeQueryUnion() {
    String query = "SELECT \"product_id\" FROM \"product\" "
        + " UNION ALL "
        + "SELECT \"product_id\" FROM \"sales_fact_1997\" "
        + " UNION ALL "
        + "SELECT \"product_class_id\" AS product_id FROM \"product_class\"";
    String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "UNION ALL\n"
        + "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "UNION ALL\n"
        + "SELECT \"product_class_id\" AS \"PRODUCT_ID\"\n"
        + "FROM \"foodmart\".\"product_class\"";

    final RuleSet rules = RuleSets.ofList(CoreRules.UNION_MERGE);
    sql(query)
        .optimize(rules, null)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1800">[CALCITE-1800]
   * JDBC adapter fails to SELECT FROM a UNION query</a>. */
  @Test void testUnionWrappedInASelect() {
    final String query = "select sum(\n"
        + "  case when \"product_id\"=0 then \"net_weight\" else 0 end)"
        + " as net_weight\n"
        + "from (\n"
        + "  select \"product_id\", \"net_weight\"\n"
        + "  from \"product\"\n"
        + "  union all\n"
        + "  select \"product_id\", 0 as \"net_weight\"\n"
        + "  from \"sales_fact_1997\") t0";
    final String expected = "SELECT SUM(CASE WHEN \"product_id\" = 0"
        + " THEN \"net_weight\" ELSE 0E0 END) AS \"NET_WEIGHT\"\n"
        + "FROM (SELECT \"product_id\", \"net_weight\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "UNION ALL\n"
        + "SELECT \"product_id\", 0E0 AS \"net_weight\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\") AS \"t1\"";
    sql(query).ok(expected);
  }


  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5013">[CALCITE-5013]
   * Unparse SqlSetOperator should be retained parentheses
   * when the operand has limit or offset</a>. */
  @Test void testSetOpRetainParentheses() {
    // Parentheses will be discarded, because semantics not be affected.
    final String discardedParenthesesQuery = "SELECT \"product_id\" FROM \"product\""
        + "UNION ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" WHERE \"product_id\" > 10)\n"
        + "INTERSECT ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" )";
    final String discardedParenthesesRes = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "UNION ALL\n"
        + "SELECT *\n"
        + "FROM (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" > 10\n"
        + "INTERSECT ALL\n"
        + "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\")";
    sql(discardedParenthesesQuery).ok(discardedParenthesesRes);

    // Parentheses will be retained because sub-query has LIMIT or OFFSET.
    // If parentheses are discarded the semantics of parsing will be affected.
    final String allSetOpQuery = "SELECT \"product_id\" FROM \"product\""
        + "UNION ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" LIMIT 10)\n"
        + "INTERSECT ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" OFFSET 10)\n"
        + "EXCEPT ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" LIMIT 5 OFFSET 5)";
    final String allSetOpRes = "SELECT *\n"
        + "FROM (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "UNION ALL\n"
        + "SELECT *\n"
        + "FROM ((SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "FETCH NEXT 10 ROWS ONLY)\n"
        + "INTERSECT ALL\n"
        + "(SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10 ROWS)))\n"
        + "EXCEPT ALL\n"
        + "(SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 5 ROWS\n"
        + "FETCH NEXT 5 ROWS ONLY)";
    sql(allSetOpQuery).ok(allSetOpRes);

    // After the config is enabled, order by will be retained, so parentheses are required.
    final String retainOrderQuery = "SELECT \"product_id\" FROM \"product\""
        + "UNION ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" ORDER BY \"product_id\")";
    final String retainOrderResult = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "UNION ALL\n"
        + "(SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"product_id\")";
    sql(retainOrderQuery).withConfig(c -> c.withRemoveSortInSubQuery(false)).ok(retainOrderResult);

    // Parentheses are required to keep ORDER and LIMIT on the sub-query.
    final String retainLimitQuery = "SELECT \"product_id\" FROM \"product\""
        + "UNION ALL\n"
        + "(SELECT \"product_id\" FROM \"product\" ORDER BY \"product_id\" LIMIT 2)";
    final String retainLimitResult = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "UNION ALL\n"
        + "(SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"product_id\"\n"
        + "FETCH NEXT 2 ROWS ONLY)";
    sql(retainLimitQuery).ok(retainLimitResult);
  }


  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5570">[CALCITE-5570]
   * Support nested map type for SqlDataTypeSpec</a>.
   */
  @Test void testCastAsMapType() {
    sql("SELECT CAST(MAP['A', 1.0] AS MAP<VARCHAR, DOUBLE>)")
        .ok("SELECT CAST(MAP['A', 1.0] AS "
            + "MAP< VARCHAR CHARACTER SET \"ISO-8859-1\", DOUBLE >)\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")");
    sql("SELECT CAST(MAP['A', ARRAY[1, 2, 3]] AS MAP<VARCHAR, INT ARRAY>)")
        .ok("SELECT CAST(MAP['A', ARRAY[1, 2, 3]] AS "
            + "MAP< VARCHAR CHARACTER SET \"ISO-8859-1\", INTEGER ARRAY >)\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")");
    sql("SELECT CAST(MAP[ARRAY['A'], MAP[1, 2]] AS MAP<VARCHAR ARRAY, MAP<INT, INT>>)")
        .ok("SELECT CAST(MAP[ARRAY['A'], MAP[1, 2]] AS "
            + "MAP< VARCHAR CHARACTER SET \"ISO-8859-1\" ARRAY, MAP< INTEGER, INTEGER > >)\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4674">[CALCITE-4674]
   * Excess quotes in generated SQL when STAR is a column alias</a>. */
  @Test void testAliasOnStarNoExcessQuotes() {
    final String query = "select \"customer_id\" as \"*\" from \"customer\"";
    final String expected = "SELECT \"customer_id\" AS \"*\"\n"
        + "FROM \"foodmart\".\"customer\"";
    sql(query).ok(expected);
  }

  @Test void testLiteral() {
    checkLiteral("DATE '1978-05-02'");
    checkLiteral2("DATE '1978-5-2'", "DATE '1978-05-02'");
    checkLiteral("TIME '12:34:56'");
    checkLiteral("TIME '12:34:56.78'");
    checkLiteral2("TIME '1:4:6.080'", "TIME '01:04:06.080'");
    checkLiteral("TIMESTAMP '1978-05-02 12:34:56.78'");
    checkLiteral2("TIMESTAMP '1978-5-2 2:4:6.80'",
        "TIMESTAMP '1978-05-02 02:04:06.80'");
    checkLiteral("'I can''t explain'");
    checkLiteral("''");
    checkLiteral("TRUE");
    checkLiteral("123");
    checkLiteral("123.45");
    checkLiteral("-123.45");
    checkLiteral("INTERVAL '1-2' YEAR TO MONTH");
    checkLiteral("INTERVAL -'1-2' YEAR TO MONTH");
    checkLiteral("INTERVAL '12-11' YEAR TO MONTH");
    checkLiteral("INTERVAL '1' YEAR");
    checkLiteral("INTERVAL '1' MONTH");
    checkLiteral("INTERVAL '12' DAY");
    checkLiteral("INTERVAL -'12' DAY");
    checkLiteral2("INTERVAL '1 2' DAY TO HOUR",
        "INTERVAL '1 02' DAY TO HOUR");
    checkLiteral2("INTERVAL '1 2:10' DAY TO MINUTE",
        "INTERVAL '1 02:10' DAY TO MINUTE");
    checkLiteral2("INTERVAL '1 2:00' DAY TO MINUTE",
        "INTERVAL '1 02:00' DAY TO MINUTE");
    checkLiteral2("INTERVAL '1 2:34:56' DAY TO SECOND",
        "INTERVAL '1 02:34:56' DAY TO SECOND");
    checkLiteral2("INTERVAL '1 2:34:56.789' DAY TO SECOND",
        "INTERVAL '1 02:34:56.789' DAY TO SECOND");
    checkLiteral2("INTERVAL '1 2:34:56.78' DAY TO SECOND",
        "INTERVAL '1 02:34:56.78' DAY TO SECOND");
    checkLiteral2("INTERVAL '1 2:34:56.078' DAY TO SECOND",
        "INTERVAL '1 02:34:56.078' DAY TO SECOND");
    checkLiteral2("INTERVAL -'1 2:34:56.078' DAY TO SECOND",
        "INTERVAL -'1 02:34:56.078' DAY TO SECOND");
    checkLiteral2("INTERVAL '1 2:3:5.070' DAY TO SECOND",
        "INTERVAL '1 02:03:05.07' DAY TO SECOND");
    checkLiteral("INTERVAL '1:23' HOUR TO MINUTE");
    checkLiteral("INTERVAL '1:02' HOUR TO MINUTE");
    checkLiteral("INTERVAL -'1:02' HOUR TO MINUTE");
    checkLiteral("INTERVAL '1:23:45' HOUR TO SECOND");
    checkLiteral("INTERVAL '1:03:05' HOUR TO SECOND");
    checkLiteral("INTERVAL '1:23:45.678' HOUR TO SECOND");
    checkLiteral("INTERVAL '1:03:05.06' HOUR TO SECOND");
    checkLiteral("INTERVAL '12' MINUTE");
    checkLiteral("INTERVAL '12:34' MINUTE TO SECOND");
    checkLiteral("INTERVAL '12:34.567' MINUTE TO SECOND");
    checkLiteral("INTERVAL '12' SECOND");
    checkLiteral("INTERVAL '12.345' SECOND");
  }

  private void checkLiteral(String expression) {
    checkLiteral2(expression, expression);
  }

  private void checkLiteral2(String expression, String expected) {
    String expectedHsqldb = "SELECT *\n"
        + "FROM (VALUES (" + expected + ")) AS t (EXPR$0)";
    sql("VALUES " + expression)
        .withHsqldb().ok(expectedHsqldb);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2625">[CALCITE-2625]
   * Removing Window Boundaries from SqlWindow of Aggregate Function which do
   * not allow Framing</a>. */
  @Test void testRowNumberFunctionForPrintingOfFrameBoundary() {
    String query = "SELECT row_number() over (order by \"hire_date\") FROM \"employee\"";
    String expected = "SELECT ROW_NUMBER() OVER (ORDER BY \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6569">[CALCITE-6569]
   * RelToSqlConverter support IGNORE NULLS for window functions</a>. */
  @Test void testIgnoreNullsWindow() {
    final String query0 = "SELECT LEAD(\"employee_id\", 2) IGNORE NULLS "
        + "OVER (ORDER BY \"hire_date\") FROM \"employee\"";
    final String expected0 = "SELECT LEAD(\"employee_id\", 2) IGNORE NULLS OVER (ORDER BY "
        + "\"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query0).ok(expected0);

    final String query1 = "SELECT "
        + "LAG(\"employee_id\", 1) IGNORE NULLS OVER (ORDER BY \"hire_date\"),"
        + "FIRST_VALUE(\"employee_id\") IGNORE NULLS OVER (ORDER BY \"hire_date\"),"
        + "LAST_VALUE(\"employee_id\") IGNORE NULLS OVER (ORDER BY \"hire_date\")"
        + "FROM \"employee\"";
    final String expected1 = "SELECT "
        + "LAG(\"employee_id\", 1) IGNORE NULLS OVER (ORDER BY \"hire_date\"), "
        + "FIRST_VALUE(\"employee_id\") IGNORE NULLS OVER (ORDER BY \"hire_date\""
        + " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), "
        + "LAST_VALUE(\"employee_id\") IGNORE NULLS OVER (ORDER BY \"hire_date\""
        + " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query1).ok(expected1);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3112">[CALCITE-3112]
   * Support Window in RelToSqlConverter</a>. */
  @Test void testConvertWindowToSql() {
    String query0 = "SELECT row_number() over (order by \"hire_date\") FROM \"employee\"";
    String expected0 = "SELECT ROW_NUMBER() OVER (ORDER BY \"hire_date\")\n"
            + "FROM \"foodmart\".\"employee\"";

    String query1 = "SELECT rank() over (order by \"hire_date\") FROM \"employee\"";
    String expected1 = "SELECT RANK() OVER (ORDER BY \"hire_date\")\n"
            + "FROM \"foodmart\".\"employee\"";

    String query2 = "SELECT lead(\"employee_id\",1,'NA') over "
            + "(partition by \"hire_date\" order by \"employee_id\")\n"
            + "FROM \"employee\"";
    String expected2 = "SELECT LEAD(\"employee_id\", 1, 'NA') OVER "
            + "(PARTITION BY \"hire_date\" "
            + "ORDER BY \"employee_id\")\n"
            + "FROM \"foodmart\".\"employee\"";

    String query3 = "SELECT lag(\"employee_id\",1,'NA') over "
            + "(partition by \"hire_date\" order by \"employee_id\")\n"
            + "FROM \"employee\"";
    String expected3 = "SELECT LAG(\"employee_id\", 1, 'NA') OVER "
            + "(PARTITION BY \"hire_date\" ORDER BY \"employee_id\")\n"
            + "FROM \"foodmart\".\"employee\"";

    String query4 = "SELECT lag(\"employee_id\",1,'NA') "
            + "over (partition by \"hire_date\" order by \"employee_id\") as lag1, "
            + "lag(\"employee_id\",1,'NA') "
            + "over (partition by \"birth_date\" order by \"employee_id\") as lag2, "
            + "count(*) over (partition by \"hire_date\" order by \"employee_id\") as count1, "
            + "count(*) over (partition by \"birth_date\" order by \"employee_id\") as count2\n"
            + "FROM \"employee\"";
    String expected4 = "SELECT LAG(\"employee_id\", 1, 'NA') OVER "
            + "(PARTITION BY \"hire_date\" ORDER BY \"employee_id\") AS \"LAG1\", "
            + "LAG(\"employee_id\", 1, 'NA') OVER "
            + "(PARTITION BY \"birth_date\" ORDER BY \"employee_id\") AS \"LAG2\", "
            + "COUNT(*) OVER (PARTITION BY \"hire_date\" ORDER BY \"employee_id\" "
            + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS \"COUNT1\", "
            + "COUNT(*) OVER (PARTITION BY \"birth_date\" ORDER BY \"employee_id\" "
            + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS \"COUNT2\"\n"
            + "FROM \"foodmart\".\"employee\"";

    String query5 = "SELECT lag(\"employee_id\",1,'NA') "
            + "over (partition by \"hire_date\" order by \"employee_id\") as lag1, "
            + "lag(\"employee_id\",1,'NA') "
            + "over (partition by \"birth_date\" order by \"employee_id\") as lag2, "
            + "max(sum(\"employee_id\")) over (partition by \"hire_date\" order by \"employee_id\") as count1, "
            + "max(sum(\"employee_id\")) over (partition by \"birth_date\" order by \"employee_id\") as count2\n"
            + "FROM \"employee\" group by \"employee_id\", \"hire_date\", \"birth_date\"";
    String expected5 = "SELECT LAG(\"employee_id\", 1, 'NA') OVER "
            + "(PARTITION BY \"hire_date\" ORDER BY \"employee_id\") AS \"LAG1\", "
            + "LAG(\"employee_id\", 1, 'NA') OVER "
            + "(PARTITION BY \"birth_date\" ORDER BY \"employee_id\") AS \"LAG2\", "
            + "MAX(SUM(\"employee_id\")) OVER (PARTITION BY \"hire_date\" ORDER BY \"employee_id\" "
            + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS \"COUNT1\", "
            + "MAX(SUM(\"employee_id\")) OVER (PARTITION BY \"birth_date\" ORDER BY \"employee_id\" "
            + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS \"COUNT2\"\n"
            + "FROM \"foodmart\".\"employee\"\n"
            + "GROUP BY \"employee_id\", \"hire_date\", \"birth_date\"";

    String query6 = "SELECT lag(\"employee_id\",1,'NA') over "
            + "(partition by \"hire_date\" order by \"employee_id\"), \"hire_date\"\n"
            + "FROM \"employee\"\n"
            + "group by \"hire_date\", \"employee_id\"";
    String expected6 = "SELECT LAG(\"employee_id\", 1, 'NA') "
            + "OVER (PARTITION BY \"hire_date\" ORDER BY \"employee_id\"), \"hire_date\"\n"
            + "FROM \"foodmart\".\"employee\"\n"
            + "GROUP BY \"hire_date\", \"employee_id\"";
    String query7 = "SELECT "
        + "count(distinct \"employee_id\") over (order by \"hire_date\") FROM \"employee\"";
    String expected7 = "SELECT "
        + "COUNT(DISTINCT \"employee_id\") OVER (ORDER BY \"hire_date\""
        + " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\n"
        + "FROM \"foodmart\".\"employee\"";

    String query8 = "SELECT "
        + "sum(distinct \"position_id\") over (order by \"hire_date\") FROM \"employee\"";
    String expected8 =
        "SELECT CASE WHEN (COUNT(DISTINCT \"position_id\") OVER (ORDER BY \"hire_date\" "
            + "RANGE"
            + " BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)) > 0 THEN COALESCE(SUM(DISTINCT "
            + "\"position_id\") OVER (ORDER BY \"hire_date\" RANGE BETWEEN UNBOUNDED "
            + "PRECEDING AND CURRENT ROW), 0) ELSE NULL END\n"
            + "FROM \"foodmart\".\"employee\"";

    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(ProjectOverSumToSum0Rule.class);
    builder.addRuleClass(ProjectToWindowRule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules =
        RuleSets.ofList(CoreRules.PROJECT_OVER_SUM_TO_SUM0_RULE,
            CoreRules.PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW);

    sql(query0).optimize(rules, hepPlanner).ok(expected0);
    sql(query1).optimize(rules, hepPlanner).ok(expected1);
    sql(query2).optimize(rules, hepPlanner).ok(expected2);
    sql(query3).optimize(rules, hepPlanner).ok(expected3);
    sql(query4).optimize(rules, hepPlanner).ok(expected4);
    sql(query5).optimize(rules, hepPlanner).ok(expected5);
    sql(query6).optimize(rules, hepPlanner).ok(expected6);
    sql(query7).optimize(rules, hepPlanner).ok(expected7);
    sql(query8).optimize(rules, hepPlanner).ok(expected8);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7644">[CALCITE-7644]
   *  Window's ORDER BY expression is unparsed as positional ordinal</a>. */
  @Test void testWindowOrderByExpression() {
    // A window ORDER BY expression must not be unparsed as a positional ordinal.
    final String query = "SELECT \"employee_id\", \"salary\", \"hire_date\", "
        + "SUM(\"salary\") OVER ("
        + "PARTITION BY \"employee_id\" "
        + "ORDER BY CASE WHEN \"salary\" > 1000 THEN 1 ELSE 0 END "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS \"sum_val\"\n"
        + "FROM \"employee\"";
    final String expected = "SELECT \"employee_id\", \"salary\", \"hire_date\", "
        + "SUM(\"salary\") OVER (PARTITION BY \"employee_id\" "
        + "ORDER BY CASE WHEN CAST(\"salary\" AS DECIMAL(14, 4)) > 1000.0000 "
        + "THEN 1 ELSE 0 END "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS \"sum_val\"\n"
        + "FROM \"foodmart\".\"employee\"";

    final HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(ProjectToWindowRule.class);
    final HepPlanner hepPlanner = new HepPlanner(builder.build());
    final RuleSet rules =
        RuleSets.ofList(CoreRules.PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW);
    sql(query).optimize(rules, hepPlanner).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6475">[CALCITE-6475]
   * RelToSql converter fails when the IN-list contains NULL
   * and it is converted to VALUES</a>. */
  @Test void convertInListToValues1() {
    String query = "select \"product_id\" from \"product\"\n"
        + "where \"product_id\" in (12, null)";
    String expected = "SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" IN (SELECT *\n"
        + "FROM (VALUES (12),\n"
        + "(NULL)) AS \"t\" (\"ROW_VALUE\"))";
    sql(query).withConfig(c -> c.withInSubQueryThreshold(1)).ok(expected);
  }

  @Test void convertInListToValues2() {
    String query = "select \"brand_name\" from \"product\"\n"
        + "where cast(\"brand_name\" as char) in ('n', null)";
    String expected = "SELECT \"brand_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE CAST(\"brand_name\" AS CHAR(1) CHARACTER SET \"ISO-8859-1\") IN (SELECT *\n"
        + "FROM (VALUES ('n'),\n"
        + "(NULL)) AS \"t\" (\"ROW_VALUE\"))";
    sql(query).withConfig(c -> c.withInSubQueryThreshold(1)).ok(expected);
  }

  @Test void convertInListToValues3() {
    String query = "select \"brand_name\" from \"product\"\n"
        + "where (\"brand_name\" = \"product_name\") in (false, null)";
    String expected = "SELECT \"brand_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE (\"brand_name\" = \"product_name\") IN (SELECT *\n"
        + "FROM (VALUES (FALSE),\n"
        + "(NULL)) AS \"t\" (\"ROW_VALUE\"))";
    sql(query).withConfig(c -> c.withInSubQueryThreshold(1)).ok(expected);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3866">[CALCITE-3866]
   * "numeric field overflow" when running the generated SQL in PostgreSQL </a>.
   */
  @Test void testSumReturnType() {
    String query =
        "select sum(e1.\"store_sales\"), sum(e2.\"store_sales\") from \"sales_fact_dec_1998\" as "
            + "e1 , \"sales_fact_dec_1998\" as e2 where e1.\"product_id\" = e2.\"product_id\"";

    String expect = "SELECT SUM(CAST(\"t\".\"EXPR$0\" * \"t0\".\"$f1\" AS DECIMAL"
        + "(19, 4))), SUM(CAST(\"t\".\"$f2\" * \"t0\".\"EXPR$1\" AS DECIMAL(19, 4)))\n"
        + "FROM (SELECT \"product_id\", SUM(\"store_sales\") AS \"EXPR$0\", COUNT(*) AS \"$f2\"\n"
        + "FROM \"foodmart\".\"sales_fact_dec_1998\"\n"
        + "GROUP BY \"product_id\") AS \"t\"\n"
        + "INNER JOIN "
        + "(SELECT \"product_id\", COUNT(*) AS \"$f1\", SUM(\"store_sales\") AS \"EXPR$1\"\n"
        + "FROM \"foodmart\".\"sales_fact_dec_1998\"\n"
        + "GROUP BY \"product_id\") AS \"t0\" ON \"t\".\"product_id\" = \"t0\".\"product_id\"";

    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(FilterJoinRule.class);
    builder.addRuleClass(AggregateProjectMergeRule.class);
    builder.addRuleClass(AggregateJoinTransposeRule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules =
        RuleSets.ofList(CoreRules.FILTER_INTO_JOIN,
            CoreRules.JOIN_CONDITION_PUSH,
            CoreRules.AGGREGATE_PROJECT_MERGE,
            CoreRules.AGGREGATE_JOIN_TRANSPOSE_EXTENDED);
    sql(query).withPostgresql().optimize(rules, hepPlanner).ok(expect);
  }

  @Test void testMultiplicationNotAliasedToStar() {
    final String sql = "select s.\"customer_id\", sum(s.\"store_sales\" * s.\"store_cost\")"
        + "from \"sales_fact_1997\" as s\n"
        + "join \"customer\" as c\n"
        + "  on s.\"customer_id\" = c.\"customer_id\"\n"
        + "group by s.\"customer_id\"";
    final String expected = "SELECT \"t\".\"customer_id\", SUM(\"t\".\"$f1\")\n"
        + "FROM (SELECT \"customer_id\", \"store_sales\" * \"store_cost\" AS \"$f1\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\") AS \"t\"\n"
        + "INNER JOIN (SELECT \"customer_id\"\n"
        + "FROM \"foodmart\".\"customer\") AS \"t0\" ON \"t\".\"customer_id\" = \"t0\".\"customer_id\"\n"
        + "GROUP BY \"t\".\"customer_id\"";
    RuleSet rules = RuleSets.ofList(CoreRules.PROJECT_JOIN_TRANSPOSE);
    sql(sql).optimize(rules, null).ok(expected);
  }

  @Test void testMultiplicationRetainsExplicitAlias() {
    final String sql = "select s.\"customer_id\", s.\"store_sales\" * s.\"store_cost\" as \"total\""
        + "from \"sales_fact_1997\" as s\n"
        + "join \"customer\" as c\n"
        + "  on s.\"customer_id\" = c.\"customer_id\"\n";
    final String expected = "SELECT \"t\".\"customer_id\", \"t\".\"total\"\n"
        + "FROM (SELECT \"customer_id\", \"store_sales\" * \"store_cost\" AS \"total\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\") AS \"t\"\n"
        + "INNER JOIN (SELECT \"customer_id\"\n"
        + "FROM \"foodmart\".\"customer\") AS \"t0\" ON \"t\".\"customer_id\" = \"t0\""
        + ".\"customer_id\"";
    RuleSet rules = RuleSets.ofList(CoreRules.PROJECT_JOIN_TRANSPOSE);
    sql(sql).optimize(rules, null).ok(expected);
  }

  @Test void testRankFunctionForPrintingOfFrameBoundary() {
    String query = "SELECT rank() over (order by \"hire_date\") FROM \"employee\"";
    String expected = "SELECT RANK() OVER (ORDER BY \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query).ok(expected);
  }

  @Test void testLeadFunctionForPrintingOfFrameBoundary() {
    String query = "SELECT lead(\"employee_id\",1,'NA') over "
        + "(partition by \"hire_date\" order by \"employee_id\") FROM \"employee\"";
    String expected = "SELECT LEAD(\"employee_id\", 1, 'NA') OVER "
        + "(PARTITION BY \"hire_date\" ORDER BY \"employee_id\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query).ok(expected);
  }

  @Test void testLagFunctionForPrintingOfFrameBoundary() {
    String query = "SELECT lag(\"employee_id\",1,'NA') over "
        + "(partition by \"hire_date\" order by \"employee_id\") FROM \"employee\"";
    String expected = "SELECT LAG(\"employee_id\", 1, 'NA') OVER "
        + "(PARTITION BY \"hire_date\" ORDER BY \"employee_id\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3876">[CALCITE-3876]
   * RelToSqlConverter should not combine Projects when top Project contains
   * window function referencing window function from bottom Project</a>. */
  @Test void testWindowOnWindowDoesNotCombineProjects() {
    final String query = "SELECT ROW_NUMBER() OVER (ORDER BY rn)\n"
        + "FROM (SELECT *,\n"
        + "  ROW_NUMBER() OVER (ORDER BY \"product_id\") as rn\n"
        + "  FROM \"foodmart\".\"product\")";
    final String expected = "SELECT ROW_NUMBER() OVER (ORDER BY \"RN\")\n"
        + "FROM (SELECT \"product_class_id\", \"product_id\", \"brand_name\","
        + " \"product_name\", \"SKU\", \"SRP\", \"gross_weight\","
        + " \"net_weight\", \"recyclable_package\", \"low_fat\","
        + " \"units_per_case\", \"cases_per_pallet\", \"shelf_width\","
        + " \"shelf_height\", \"shelf_depth\","
        + " ROW_NUMBER() OVER (ORDER BY \"product_id\") AS \"RN\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t\"";
    sql(query)
        .withPostgresql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6563">[CALCITE-6563]
   * RelToSqlConverter should not merge two window functions</a>. */
  @Test void testConvertNestWindowToSql() {
    String query0 = " SELECT "
        + "RANK() OVER (ORDER BY \"daily_sales\" DESC) AS \"rank1\" "
        + "FROM ( SELECT \"product_name\", "
        + "SUM(\"product_id\") OVER (PARTITION BY \"product_name\") AS \"daily_sales\" "
        + "FROM \"product\" ) subquery";
    String expected00 = "SELECT RANK() OVER (ORDER BY \"daily_sales\" DESC) AS \"rank1\"\n"
        + "FROM (SELECT \"product_name\", SUM(\"product_id\") OVER (PARTITION BY \"product_name\" "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \"daily_sales\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t0\"";
    String expected01 = "SELECT RANK() OVER (ORDER BY \"daily_sales\" DESC) AS \"rank1\"\n"
        + "FROM (SELECT \"product_name\", SUM(\"product_id\") OVER (PARTITION BY \"product_name\""
        + " RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \"daily_sales\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t\"";
    RuleSet rules = RuleSets.ofList(CoreRules.PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW);
    // PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW rule will remove alias
    sql(query0).optimize(rules, null).ok(expected00);
    sql(query0).ok(expected01);

    String query1 = " SELECT \"product_id\","
        + "RANK() OVER (ORDER BY \"product_name\" DESC) AS \"rank1\" "
        + "FROM (SELECT \"product_id\", \"product_name\" FROM \"product\") a";
    String expected10 = "SELECT \"product_id\","
        + " RANK() OVER (ORDER BY \"product_name\" DESC) AS \"rank1\"\n"
        + "FROM \"foodmart\".\"product\"";
    String expected11 = "SELECT \"product_id\","
        + " RANK() OVER (ORDER BY \"product_name\" DESC) AS \"rank1\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query1).optimize(rules, null).ok(expected10);
    sql(query1).ok(expected11);

    String query2 = " SELECT "
        + "SUM (\"daily_sales\") OVER (PARTITION BY \"product_name\") AS \"sales\" "
        + "FROM ( SELECT \"product_name\", "
        + "CASE WHEN SUM(\"product_id\") OVER (PARTITION BY \"product_name\") > 0 "
        + "THEN 1 ELSE 0 END AS \"daily_sales\" "
        + "FROM \"product\" ) subquery";
    String expected20 = "SELECT "
        + "SUM(\"daily_sales\") "
        + "OVER (PARTITION BY \"product_name\" "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \"sales\"\n"
        + "FROM (SELECT \"product_name\", "
        + "CASE WHEN (SUM(\"product_id\") OVER (PARTITION BY \"product_name\" "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) > 0 THEN 1 ELSE 0 END "
        + "AS \"daily_sales\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t1\"";
    String expected21 = "SELECT "
        + "SUM(\"daily_sales\") "
        + "OVER (PARTITION BY \"product_name\" "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS \"sales\"\n"
        + "FROM (SELECT \"product_name\", "
        + "CASE WHEN (SUM(\"product_id\") "
        + "OVER (PARTITION BY \"product_name\" "
        + "RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) > 0 THEN 1 ELSE 0 END "
        + "AS \"daily_sales\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t\"";
    sql(query2).optimize(rules, null).ok(expected20);
    sql(query2).ok(expected21);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1798">[CALCITE-1798]
   * Generate dialect-specific SQL for FLOOR operator</a>. */
  @Test void testFloor() {
    String query = "SELECT floor(\"hire_date\" TO MINUTE) FROM \"employee\"";
    String expectedClickHouse = "SELECT toStartOfMinute(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedHsqldb = "SELECT TRUNC(hire_date, 'MI')\n"
        + "FROM foodmart.employee";
    String expectedOracle = "SELECT TRUNC(\"hire_date\", 'MINUTE')\n"
        + "FROM \"foodmart\".\"employee\"";
    String expectedPostgresql = "SELECT DATE_TRUNC('MINUTE', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    String expectedPresto = "SELECT DATE_TRUNC('MINUTE', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    String expectedTrino = expectedPresto;
    String expectedFirebolt = expectedPostgresql.replace("\"", "");
    String expectedStarRocks = "SELECT DATE_TRUNC('MINUTE', `hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDoris = "SELECT DATE_TRUNC(`hire_date`, 'MINUTE')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withClickHouse().ok(expectedClickHouse)
        .withFirebolt().ok(expectedFirebolt)
        .withHsqldb().ok(expectedHsqldb)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedDoris);
  }

  @Test void testFetchMssql() {
    String query = "SELECT * FROM \"employee\" LIMIT 1";
    String expected = "SELECT TOP (1) *\nFROM [foodmart].[employee]";
    sql(query)
        .withMssql().ok(expected);
  }

  @Test void testFetchOffset() {
    final String query = "SELECT * FROM \"employee\" LIMIT 1 OFFSET 1";
    final String expectedMssql = "SELECT *\n"
        + "FROM [foodmart].[employee]\n"
        + "OFFSET 1 ROWS\n"
        + "FETCH NEXT 1 ROWS ONLY";
    final String expectedSybase = "SELECT TOP (1) START AT 1 *\n"
        + "FROM foodmart.employee";
    final String expectedPresto = "SELECT *\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "OFFSET 1\n"
        + "LIMIT 1";
    final String expectedTrino = "SELECT *\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "OFFSET 1 ROWS\n"
        + "FETCH NEXT 1 ROWS ONLY";
    final String expectedStarRocks = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "LIMIT 1\n"
        + "OFFSET 1";
    final String expectedSqlite = "SELECT *\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "LIMIT 1\n"
        + "OFFSET 1";
    sql(query)
        .withMssql().ok(expectedMssql)
        .withSybase().ok(expectedSybase)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withSQLite().ok(expectedSqlite);
  }

  @Test void testFloorMssqlMonth() {
    String query = "SELECT floor(\"hire_date\" TO MONTH) FROM \"employee\"";
    String expected = "SELECT CONVERT(DATETIME, CONVERT(VARCHAR(7), [hire_date] , 126)+'-01')\n"
        + "FROM [foodmart].[employee]";
    sql(query)
        .withMssql().ok(expected);
  }

  @Test void testFloorMysqlMonth() {
    String query = "SELECT floor(\"hire_date\" TO MONTH) FROM \"employee\"";
    String expected = "SELECT DATE_FORMAT(`hire_date`, '%Y-%m-01')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  @Test void testFloorWeek() {
    final String query = "SELECT floor(\"hire_date\" TO WEEK) FROM \"employee\"";
    final String expectedClickHouse = "SELECT toMonday(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    final String expectedMssql = "SELECT CONVERT(DATETIME, CONVERT(VARCHAR(10), "
        + "DATEADD(day, - (6 + DATEPART(weekday, [hire_date] "
        + ")) % 7, [hire_date] "
        + "), 126))\n"
        + "FROM [foodmart].[employee]";
    final String expectedMysql = "SELECT STR_TO_DATE(DATE_FORMAT(`hire_date` , '%x%v-1'), "
        + "'%x%v-%w')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withClickHouse().ok(expectedClickHouse)
        .withMssql().ok(expectedMssql)
        .withMysql().ok(expectedMysql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6949">[CALCITE-6949]
   * ClickHouse not support floor date to SECOND/MILLISECOND/MICROSECOND/NANOSECOND</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6988">[CALCITE-6988]
   * DuckDB dialect implementation</a>.
   * */
  @Test void testFloorFunction() {
    String query = "SELECT floor(\"hire_date\" TO YEAR) FROM \"employee\"";
    String expectedClickHouse = "SELECT toStartOfYear(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB = "SELECT DATETRUNC('year', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withClickHouse().ok(expectedClickHouse)
        .withDuckDB().ok(expectedDuckDB);


    String query1 = "SELECT floor(\"hire_date\" TO MONTH) FROM \"employee\"";
    String expectedClickHouse1 = "SELECT toStartOfMonth(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB1 = "SELECT DATETRUNC('month', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query1)
        .withClickHouse().ok(expectedClickHouse1)
        .withDuckDB().ok(expectedDuckDB1);

    String query2 = "SELECT floor(\"hire_date\" TO WEEK) FROM \"employee\"";
    String expectedClickHouse2 = "SELECT toMonday(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB2 = "SELECT DATETRUNC('week', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query2)
        .withClickHouse().ok(expectedClickHouse2)
        .withDuckDB().ok(expectedDuckDB2);

    String query3 = "SELECT floor(\"hire_date\" TO DAY) FROM \"employee\"";
    String expectedClickHouse3 = "SELECT toDate(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB3 = "SELECT DATETRUNC('day', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query3)
        .withClickHouse().ok(expectedClickHouse3)
        .withDuckDB().ok(expectedDuckDB3);

    String query4 = "SELECT floor(\"hire_date\" TO HOUR) FROM \"employee\"";
    String expectedClickHouse4 = "SELECT toStartOfHour(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB4 = "SELECT DATETRUNC('hour', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query4)
        .withClickHouse().ok(expectedClickHouse4)
        .withDuckDB().ok(expectedDuckDB4);

    String query5 = "SELECT floor(\"hire_date\" TO MINUTE) FROM \"employee\"";
    String expectedClickHouse5 = "SELECT toStartOfMinute(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB5 = "SELECT DATETRUNC('minute', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query5)
        .withClickHouse().ok(expectedClickHouse5)
        .withDuckDB().ok(expectedDuckDB5);

    String query6 = "SELECT floor(\"hire_date\" TO SECOND) FROM \"employee\"";
    String expectedClickHouse6 = "SELECT toStartOfSecond(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB6 = "SELECT DATETRUNC('second', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query6)
        .withClickHouse().ok(expectedClickHouse6)
        .withDuckDB().ok(expectedDuckDB6);

    String query7 = "SELECT floor(\"hire_date\" TO MILLISECOND) FROM \"employee\"";
    String expectedClickHouse7 = "SELECT toStartOfMillisecond(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB7 = "SELECT DATETRUNC('milliseconds', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query7)
        .withClickHouse().ok(expectedClickHouse7)
        .withDuckDB().ok(expectedDuckDB7);

    String query8 = "SELECT floor(\"hire_date\" TO MICROSECOND) FROM \"employee\"";
    String expectedClickHouse8 = "SELECT toStartOfMicrosecond(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    String expectedDuckDB8 = "SELECT DATETRUNC('microseconds', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query8)
        .withClickHouse().ok(expectedClickHouse8)
        .withDuckDB().ok(expectedDuckDB8);

    String query9 = "SELECT floor(\"hire_date\" TO NANOSECOND) FROM \"employee\"";
    String expectedClickHouse9 = "SELECT toStartOfNanosecond(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    sql(query9).withClickHouse().ok(expectedClickHouse9);
  }

  @Test void testUnparseSqlIntervalQualifierDb2() {
    String queryDatePlus = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    String expectedDatePlus = "SELECT *\n"
        + "FROM foodmart.employee AS employee\n"
        + "WHERE (employee.hire_date + 19800 SECOND)"
        + " > TIMESTAMP '2005-10-17 00:00:00'";

    sql(queryDatePlus)
        .withDb2().ok(expectedDatePlus);

    String queryDateMinus = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    String expectedDateMinus = "SELECT *\n"
        + "FROM foodmart.employee AS employee\n"
        + "WHERE (employee.hire_date - 19800 SECOND)"
        + " > TIMESTAMP '2005-10-17 00:00:00'";

    sql(queryDateMinus)
        .withDb2().ok(expectedDateMinus);
  }

  @Test void testUnparseSqlIntervalQualifierMySql() {
    final String sql0 = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect0 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND)"
        + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql0).withMysql().ok(expect0);

    final String sql1 = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '10' HOUR > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect1 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` + INTERVAL '10' HOUR)"
        + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql1).withMysql().ok(expect1);

    final String sql2 = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '1-2' year to month > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect2 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` + INTERVAL '1-2' YEAR_MONTH)"
        + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql2).withMysql().ok(expect2);

    final String sql3 = "select  * from \"employee\" "
        + "where  \"hire_date\" + INTERVAL '39:12' MINUTE TO SECOND"
        + " > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect3 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` + INTERVAL '39:12' MINUTE_SECOND)"
        + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql3).withMysql().ok(expect3);
  }

  @Test void testUnparseSqlIntervalQualifierMsSql() {
    String queryDatePlus = "select  * from \"employee\" where  \"hire_date\" +"
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    String expectedDatePlus = "SELECT *\n"
        + "FROM [foodmart].[employee]\n"
        + "WHERE DATEADD(SECOND, 19800, [hire_date]) > '2005-10-17 00:00:00'";

    sql(queryDatePlus)
        .withMssql().ok(expectedDatePlus);

    String queryDateMinus = "select  * from \"employee\" where  \"hire_date\" -"
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    String expectedDateMinus = "SELECT *\n"
        + "FROM [foodmart].[employee]\n"
        + "WHERE DATEADD(SECOND, -19800, [hire_date]) > '2005-10-17 00:00:00'";

    sql(queryDateMinus)
        .withMssql().ok(expectedDateMinus);

    String queryDateMinusNegate = "select  * from \"employee\" "
        + "where  \"hire_date\" -INTERVAL '-19800' SECOND(5)"
        + " > TIMESTAMP '2005-10-17 00:00:00' ";
    String expectedDateMinusNegate = "SELECT *\n"
        + "FROM [foodmart].[employee]\n"
        + "WHERE DATEADD(SECOND, 19800, [hire_date]) > '2005-10-17 00:00:00'";

    sql(queryDateMinusNegate)
        .withMssql().ok(expectedDateMinusNegate);
  }

  @Test void testUnparseSqlIntervalQualifierBigQuery() {
    final String sql0 = "select  * from \"employee\" where  \"hire_date\" - "
            + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect0 = "SELECT *\n"
            + "FROM foodmart.employee\n"
            + "WHERE (hire_date - INTERVAL 19800 SECOND)"
            + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql0).withBigQuery().ok(expect0);

    final String sql1 = "select  * from \"employee\" where  \"hire_date\" + "
            + "INTERVAL '10' HOUR > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect1 = "SELECT *\n"
            + "FROM foodmart.employee\n"
            + "WHERE (hire_date + INTERVAL 10 HOUR)"
            + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql1).withBigQuery().ok(expect1);

    final String sql2 = "select  * from \"employee\" where  \"hire_date\" + "
            + "INTERVAL '1 2:34:56.78' DAY TO SECOND > TIMESTAMP '2005-10-17 00:00:00' ";
    sql(sql2).withBigQuery().throws_("Only INT64 is supported as the interval value for BigQuery.");
  }

  @Test void testUnparseSqlIntervalQualifierFirebolt() {
    final String sql0 = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect0 = "SELECT *\n"
        + "FROM foodmart.employee\n"
        + "WHERE (hire_date - INTERVAL '19800 SECOND ')"
        + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql0).withFirebolt().ok(expect0);

    final String sql1 = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '10' HOUR > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect1 = "SELECT *\n"
        + "FROM foodmart.employee\n"
        + "WHERE (hire_date + INTERVAL '10 HOUR ')"
        + " > TIMESTAMP '2005-10-17 00:00:00'";
    sql(sql1).withFirebolt().ok(expect1);

    final String sql2 = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '1 2:34:56.78' DAY TO SECOND > TIMESTAMP '2005-10-17 00:00:00' ";
    sql(sql2).withFirebolt().throws_("Only INT64 is supported as the interval value for Firebolt.");
  }

  @Test void testFloorMysqlWeek() {
    String query = "SELECT floor(\"hire_date\" TO WEEK) FROM \"employee\"";
    String expected = "SELECT STR_TO_DATE(DATE_FORMAT(`hire_date` , '%x%v-1'), '%x%v-%w')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  @Test void testFloorMonth() {
    final String query = "SELECT floor(\"hire_date\" TO MONTH) FROM \"employee\"";
    final String expectedClickHouse = "SELECT toStartOfMonth(`hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    final String expectedMssql = "SELECT CONVERT(DATETIME, CONVERT(VARCHAR(7), [hire_date] , "
        + "126)+'-01')\n"
        + "FROM [foodmart].[employee]";
    final String expectedMysql = "SELECT DATE_FORMAT(`hire_date`, '%Y-%m-01')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withClickHouse().ok(expectedClickHouse)
        .withMssql().ok(expectedMssql)
        .withMysql().ok(expectedMysql);
  }

  @Test void testFloorMysqlHour() {
    String query = "SELECT floor(\"hire_date\" TO HOUR) FROM \"employee\"";
    String expected = "SELECT DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:00:00')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  @Test void testFloorMysqlMinute() {
    String query = "SELECT floor(\"hire_date\" TO MINUTE) FROM \"employee\"";
    String expected = "SELECT DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:%i:00')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  @Test void testFloorMysqlSecond() {
    String query = "SELECT floor(\"hire_date\" TO SECOND) FROM \"employee\"";
    String expected = "SELECT DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:%i:%s')\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6958">[CALCITE-6958]
   * JDBC adapter for MySQL not support floor date to MILLISECOND/MICROSECOND</a>. */
  @Test void testFloorMysqlMillisecond() {
    String query = "SELECT floor(\"hire_date\" TO MILLISECOND) FROM \"employee\"";
    String expected = "SELECT SUBSTRING(DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:%i:%s.%f') , 1, 23)\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  @Test void testFloorMysqlMicrosecond() {
    String query = "SELECT floor(\"hire_date\" TO MICROSECOND) FROM \"employee\"";
    String expected = "SELECT SUBSTRING(DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:%i:%s.%f') , 1, 26)\n"
        + "FROM `foodmart`.`employee`";
    sql(query)
        .withMysql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1826">[CALCITE-1826]
   * JDBC dialect-specific FLOOR fails when in GROUP BY</a>. */
  @Test void testFloorWithGroupBy() {
    final String query = "SELECT floor(\"hire_date\" TO MINUTE)\n"
        + "FROM \"employee\"\n"
        + "GROUP BY floor(\"hire_date\" TO MINUTE)";
    final String expected = "SELECT TRUNC(hire_date, 'MI')\n"
        + "FROM foodmart.employee\n"
        + "GROUP BY TRUNC(hire_date, 'MI')";
    final String expectedClickHouse = "SELECT toStartOfMinute(`hire_date`)\n"
        + "FROM `foodmart`.`employee`\n"
        + "GROUP BY toStartOfMinute(`hire_date`)";
    final String expectedOracle = "SELECT TRUNC(\"hire_date\", 'MINUTE')\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "GROUP BY TRUNC(\"hire_date\", 'MINUTE')";
    final String expectedPostgresql = "SELECT DATE_TRUNC('MINUTE', \"hire_date\")\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "GROUP BY DATE_TRUNC('MINUTE', \"hire_date\")";
    final String expectedMysql = "SELECT"
        + " DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:%i:00')\n"
        + "FROM `foodmart`.`employee`\n"
        + "GROUP BY DATE_FORMAT(`hire_date`, '%Y-%m-%d %H:%i:00')";
    final String expectedFirebolt = expectedPostgresql.replace("\"", "");
    sql(query)
        .withClickHouse().ok(expectedClickHouse)
        .withFirebolt().ok(expectedFirebolt)
        .withHsqldb().ok(expected)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql);
  }

  @Test void testSubstring() {
    final String query = "select substring(\"brand_name\" from 2) "
        + "from \"product\"\n";
    final String expectedBigQuery = "SELECT SUBSTRING(brand_name, 2)\n"
        + "FROM foodmart.product";
    final String expectedClickHouse = "SELECT SUBSTRING(`brand_name`, 2)\n"
        + "FROM `foodmart`.`product`";
    final String expectedOracle = "SELECT SUBSTR(\"brand_name\", 2)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedPostgresql = "SELECT SUBSTRING(\"brand_name\", 2)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedPresto = "SELECT SUBSTR(\"brand_name\", 2)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedTrino = "SELECT SUBSTRING(\"brand_name\", 2)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSnowflake = expectedPostgresql;
    final String expectedRedshift = expectedPostgresql;
    final String expectedFirebolt = expectedPresto.replace("\"", "");
    final String expectedMysql = "SELECT SUBSTRING(`brand_name`, 2)\n"
        + "FROM `foodmart`.`product`";
    final String expectedStarRocks = "SELECT SUBSTRING(`brand_name`, 2)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withClickHouse().ok(expectedClickHouse)
        .withFirebolt().ok(expectedFirebolt)
        .withMssql()
        // mssql does not support this syntax and so should fail
        .throws_("MSSQL SUBSTRING requires FROM and FOR arguments")
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withRedshift().ok(expectedRedshift)
        .withSnowflake().ok(expectedSnowflake)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testSubstringWithFor() {
    final String query = "select substring(\"brand_name\" from 2 for 3) "
        + "from \"product\"\n";
    final String expectedBigQuery = "SELECT SUBSTRING(brand_name, 2, 3)\n"
        + "FROM foodmart.product";
    final String expectedClickHouse = "SELECT SUBSTRING(`brand_name`, 2, 3)\n"
        + "FROM `foodmart`.`product`";
    final String expectedOracle = "SELECT SUBSTR(\"brand_name\", 2, 3)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedPostgresql = "SELECT SUBSTRING(\"brand_name\", 2, 3)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedPresto = "SELECT SUBSTR(\"brand_name\", 2, 3)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedTrino = "SELECT SUBSTRING(\"brand_name\", 2, 3)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSnowflake = expectedPostgresql;
    final String expectedRedshift = expectedPostgresql;
    final String expectedFirebolt = expectedPresto.replace("\"", "");
    final String expectedMysql = "SELECT SUBSTRING(`brand_name`, 2, 3)\n"
        + "FROM `foodmart`.`product`";
    final String expectedMssql = "SELECT SUBSTRING([brand_name], 2, 3)\n"
        + "FROM [foodmart].[product]";
    final String expectedStarRocks = "SELECT SUBSTRING(`brand_name`, 2, 3)\n"
        + "FROM `foodmart`.`product`";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withClickHouse().ok(expectedClickHouse)
        .withFirebolt().ok(expectedFirebolt)
        .withMysql().ok(expectedMysql)
        .withMssql().ok(expectedMssql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withRedshift().ok(expectedRedshift)
        .withSnowflake().ok(expectedSnowflake)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1849">[CALCITE-1849]
   * Support sub-queries (RexSubQuery) in RelToSqlConverter</a>. */
  @Test void testExistsWithExpand() {
    String query = "select \"product_name\" from \"product\" a "
        + "where exists (select count(*) "
        + "from \"sales_fact_1997\"b "
        + "where b.\"product_id\" = a.\"product_id\")";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\" AS \"product\"\n"
        + "WHERE EXISTS (SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "WHERE \"product_id\" = \"product\".\"product_id\")";
    sql(query).withConfig(c -> c.withExpand(false)).ok(expected);
  }

  @Test void testNotExistsWithExpand() {
    String query = "select \"product_name\" from \"product\" a "
        + "where not exists (select count(*) "
        + "from \"sales_fact_1997\"b "
        + "where b.\"product_id\" = a.\"product_id\")";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\" AS \"product\"\n"
        + "WHERE NOT EXISTS (SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "WHERE \"product_id\" = \"product\".\"product_id\")";
    sql(query).withConfig(c -> c.withExpand(false)).ok(expected);
  }

  @Test void testSubQueryInWithExpand() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_id\" in (select \"product_id\" "
        + "from \"sales_fact_1997\"b "
        + "where b.\"product_id\" = a.\"product_id\")";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\" AS \"product\"\n"
        + "WHERE \"product_id\" IN (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "WHERE \"product_id\" = \"product\".\"product_id\")";
    sql(query).withConfig(c -> c.withExpand(false)).ok(expected);
  }

  @Test void testSubQueryInWithExpand2() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_id\" in (1, 2)";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" = 1 OR \"product_id\" = 2";
    sql(query).withConfig(c -> c.withExpand(false)).ok(expected);
  }

  @Test void testSubQueryNotInWithExpand() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_id\" not in (select \"product_id\" "
        + "from \"sales_fact_1997\"b "
        + "where b.\"product_id\" = a.\"product_id\")";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\" AS \"product\"\n"
        + "WHERE \"product_id\" NOT IN (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "WHERE \"product_id\" = \"product\".\"product_id\")";
    sql(query).withConfig(c -> c.withExpand(false)).ok(expected);
  }

  /** Test cases of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7378">[CALCITE-7378]
   * Potential incorrect column attribution in RelToSqlConverter due to implicit
   * table alias handling</a>. */
  @Test void testColumnAttributionWithImplicitAlias() {
    String query = "select \"product_name\" from \"product\" t1 "
        + "where \"product_id\" not in (select \"product_id\" "
        + "from \"product\" t2 "
        + "where t2.\"product_id\" = t1.\"product_id\" "
        + "and t1.\"product_id\" = 2 and t2.\"product_id\" = 1)";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\" AS \"product\"\n"
        + "WHERE \"product_id\" NOT IN (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\" AS \"product0\"\n"
        + "WHERE \"product_id\" = \"product\".\"product_id\" "
        + "AND \"product\".\"product_id\" = 2 AND \"product_id\" = 1)";
    sql(query).withConfig(c -> c.withExpand(false)).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5711">[CALCITE-5711]
   * Implement the SINGLE_VALUE aggregation in PostgreSQL Dialect</a>
   * and
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6431">[CALCITE-6431]
   * Implement the SINGLE_VALUE aggregation in HiveSqlDialect And SparkSQLDialect</a>. */
  @Test void testSubQueryWithSingleValue() {
    final String query = "select \"product_class_id\" as c\n"
        + "from \"product\" where  \"net_weight\" > (select \"product_class_id\" from \"product\")";
    final String expectedMysql = "SELECT `product`.`product_class_id` AS `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "LEFT JOIN (SELECT CASE COUNT(*) "
        + "WHEN 0 THEN NULL WHEN 1 THEN MIN(`product_class_id`) ELSE (SELECT NULL\n"
        + "UNION ALL\n"
        + "SELECT NULL) END AS `$f0`\n"
        + "FROM `foodmart`.`product`) AS `t0` ON TRUE\n"
        + "WHERE `product`.`net_weight` > CAST(`t0`.`$f0` AS DOUBLE)";
    final String expectedPostgresql = "SELECT \"product\".\"product_class_id\" AS \"C\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "LEFT JOIN (SELECT CASE COUNT(*) WHEN 0 THEN NULL WHEN 1 THEN MIN(\"product_class_id\") ELSE (SELECT CAST(NULL AS INTEGER)\n"
        + "UNION ALL\n"
        + "SELECT CAST(NULL AS INTEGER)) END AS \"$f0\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t0\" ON TRUE\n"
        + "WHERE \"product\".\"net_weight\" > CAST(\"t0\".\"$f0\" AS DOUBLE PRECISION)";
    final String expectedHsqldb = "SELECT product.product_class_id AS C\n"
        + "FROM foodmart.product\n"
        + "LEFT JOIN (SELECT CASE COUNT(*) WHEN 0 THEN NULL WHEN 1 THEN MIN(product_class_id) ELSE ((VALUES 0E0)\n"
        + "UNION ALL\n"
        + "(VALUES 0E0)) END AS $f0\n"
        + "FROM foodmart.product) AS t0 ON TRUE\n"
        + "WHERE product.net_weight > CAST(t0.$f0 AS DOUBLE)";
    final String expectedSpark = "SELECT `product`.`product_class_id` `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "LEFT JOIN (SELECT CASE COUNT(*) WHEN 0 THEN NULL WHEN 1 THEN MIN(`product_class_id`) ELSE RAISE_ERROR('more than one value in agg SINGLE_VALUE') END `$f0`\n"
        + "FROM `foodmart`.`product`) `t0` ON TRUE\n"
        + "WHERE `product`.`net_weight` > CAST(`t0`.`$f0` AS DOUBLE)";
    final String expectedHive = "SELECT `product`.`product_class_id` `C`\n"
        + "FROM `foodmart`.`product`\n"
        + "LEFT JOIN (SELECT CASE COUNT(*) WHEN 0 THEN NULL WHEN 1 THEN MIN(`product_class_id`) ELSE ASSERT_TRUE(FALSE) END `$f0`\n"
        + "FROM `foodmart`.`product`) `t0` ON TRUE\n"
        + "WHERE `product`.`net_weight` > CAST(`t0`.`$f0` AS DOUBLE)";
    sql(query)
        .withConfig(c -> c.withExpand(true))
        .withMysql().ok(expectedMysql)
        .withPostgresql().ok(expectedPostgresql)
        .withHsqldb().ok(expectedHsqldb)
        .withSpark().ok(expectedSpark)
        .withHive().ok(expectedHive);
  }

  @Test void testLike() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_name\" like 'abc'";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" LIKE 'abc'";
    sql(query).ok(expected);
  }

  @Test void testNotLike() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_name\" not like 'abc'";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" NOT LIKE 'abc'";
    sql(query).ok(expected);
  }

  @Test void testIlike() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_name\" ilike 'abC'";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" ILIKE 'abC'";
    sql(query).withLibrary(SqlLibrary.POSTGRESQL).ok(expected);
  }

  @Test void testRlike() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_name\" rlike '.+@.+\\\\..+'";
    String expectedSpark = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" RLIKE '.+@.+\\\\..+'";
    String expectedHive = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" RLIKE '.+@.+\\\\..+'";
    String expectedMysql = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" RLIKE '.+@.+\\\\..+'";
    sql(query)
        .withLibrary(SqlLibrary.SPARK).ok(expectedSpark)
        .withLibrary(SqlLibrary.HIVE).ok(expectedHive)
        .withLibrary(SqlLibrary.MYSQL).ok(expectedMysql);
  }

  @Test void testNotRlike() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_name\" not rlike '.+@.+\\\\..+'";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" NOT RLIKE '.+@.+\\\\..+'";
    String expectedHive = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" NOT RLIKE '.+@.+\\\\..+'";
    String expectedMysql = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" NOT RLIKE '.+@.+\\\\..+'";
    sql(query)
        .withLibrary(SqlLibrary.SPARK).ok(expected)
        .withLibrary(SqlLibrary.HIVE).ok(expectedHive)
        .withLibrary(SqlLibrary.MYSQL).ok(expectedMysql);
  }

  @Test void testNotIlike() {
    String query = "select \"product_name\" from \"product\" a "
        + "where \"product_name\" not ilike 'abC'";
    String expected = "SELECT \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_name\" NOT ILIKE 'abC'";
    sql(query).withLibrary(SqlLibrary.POSTGRESQL).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression() {
    String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    partition by \"product_class_id\", \"brand_name\"\n"
        + "    order by \"product_class_id\" asc, \"brand_name\" desc\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "PARTITION BY \"product_class_id\", \"brand_name\"\n"
        + "ORDER BY \"product_class_id\", \"brand_name\" DESC\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  /** Test for <a href="https://issues.apache.org/jira/browse/CALCITE-5877">[CALCITE-5877]
   *  AssertionError during MOD operation if result scale
   * is greater than maximum numeric scale</a>. */
  @Test void testNumericScaleMod() {
    final String sql = "SELECT MOD(CAST(2 AS DECIMAL(39, 20)), 2)";
    final String expected =
        "SELECT MOD(2.00000000000000000000, 2)\nFROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql).withPostgresqlModifiedDecimalTypeSystem()
        .ok(expected);
  }

  /** Test for <a href="https://issues.apache.org/jira/browse/CALCITE-6909">[CALCITE-6909]
   *  ClickHouse dialect should limit the Precision and Scale of the Decimal type
   *  to be within 76</a>. */
  @Test void testClickHouseDecimalPrecision() {
    final String sql = "SELECT CAST(1.23 AS DECIMAL(76, 20))";
    final String expected = "SELECT 1.23000000000000000000";
    sql(sql).withClickHouseModifiedDecimalTypeSystem()
        .ok(expected);
  }

  @Test void testDuckDBDecimalPrecision() {
    final String sql = "SELECT CAST(1.23 AS DECIMAL(38, 37))";
    final String expected = "SELECT 1.2300000000000000000000000000000000000";
    sql(sql).withDuckDBModifiedDecimalTypeSystem()
        .ok(expected);

    final String sql1 = "SELECT CAST('1.23000000000000000123' AS DECIMAL(38, 20))";
    final String expected1 = "SELECT 1.23000000000000000123";
    sql(sql1).withDuckDBModifiedDecimalTypeSystem()
        .ok(expected1);
  }

  /** Test for <a href="https://issues.apache.org/jira/browse/CALCITE-6974">[CALCITE-6974]
   *  Default typesystem has incorrect limits for DECIMAL for Presto/MySQL/Phoenix</a>. */
  @Test void testDecimalPrecision() {
    final String sql = "SELECT CAST(1.23 AS DECIMAL(38, 20))";
    String prestoExpect = "SELECT *\nFROM (VALUES (1.23000000000000000000)) AS \"t\" (\"EXPR$0\")";
    sql(sql).withPrestoModifiedDecimalTypeSystem()
        .ok(prestoExpect);

    final String sql1 = "SELECT CAST(1.23 AS DECIMAL(65, 30))";
    final String mysqlExpect = "SELECT 1.230000000000000000000000000000";
    sql(sql1).withMySqlModifiedDecimalTypeSystem()
        .ok(mysqlExpect);

    final String sql2 = "SELECT CAST(1.23 AS DECIMAL(38, 20))";
    String phoenixExpect = "SELECT *\nFROM (VALUES (1.23000000000000000000)) AS \"t\" (\"EXPR$0\")";
    sql(sql2).withPhoenixModifiedDecimalTypeSystem()
        .ok(phoenixExpect);
  }

  /** Test for <a href="https://issues.apache.org/jira/browse/CALCITE-5651">[CALCITE-5651]
   * Inferred scale for decimal should not exceed maximum allowed scale</a>. */
  @Test void testNumericScale() {
    final String sql = "WITH v(x) AS (VALUES('4.2')) "
        + " SELECT x1 + x2 FROM v AS v1(x1), v AS V2(x2)";
    final String expected = "SELECT CAST(\"t\".\"EXPR$0\" AS "
        + "DECIMAL(39, 10)) + CAST(\"t0\".\"EXPR$0\" AS "
        + "DECIMAL(39, 10))\nFROM (VALUES ('4.2')) AS "
        +  "\"t\" (\"EXPR$0\"),\n(VALUES ('4.2')) AS \"t0\" (\"EXPR$0\")";
    sql(sql).withPostgresqlModifiedDecimalTypeSystem()
        .ok(expected);
  }

  @Test void testMatchRecognizePatternExpression2() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+$)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" + $)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression3() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (^strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (^ \"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression4() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (^strt down+ up+$)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (^ \"STRT\" \"DOWN\" + \"UP\" + $)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression5() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down* up?)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" * \"UP\" ?)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression6() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt {-down-} up?)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" {- \"DOWN\" -} \"UP\" ?)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression7() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down{2} up{3,})\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" { 2 } \"UP\" { 3, })\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression8() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down{,2} up{3,5})\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" { , 2 } \"UP\" { 3, 5 })\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression9() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt {-down+-} {-up*-})\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" {- \"DOWN\" + -} {- \"UP\" * -})\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression10() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (A B C | A C B | B A C | B C A | C A B | C B A)\n"
        + "    define\n"
        + "      A as A.\"net_weight\" < PREV(A.\"net_weight\"),\n"
        + "      B as B.\"net_weight\" > PREV(B.\"net_weight\"),\n"
        + "      C as C.\"net_weight\" < PREV(C.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN "
        + "(\"A\" \"B\" \"C\" | \"A\" \"C\" \"B\" | \"B\" \"A\" \"C\" "
        + "| \"B\" \"C\" \"A\" | \"C\" \"A\" \"B\" | \"C\" \"B\" \"A\")\n"
        + "DEFINE "
        + "\"A\" AS PREV(\"A\".\"net_weight\", 0) < PREV(\"A\".\"net_weight\", 1), "
        + "\"B\" AS PREV(\"B\".\"net_weight\", 0) > PREV(\"B\".\"net_weight\", 1), "
        + "\"C\" AS PREV(\"C\".\"net_weight\", 0) < PREV(\"C\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression11() {
    final String sql = "select *\n"
        + "  from (select * from \"product\") match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression12() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr order by MR.\"net_weight\"";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))\n"
        + "ORDER BY \"net_weight\"";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternExpression13() {
    final String sql = "select *\n"
        + "  from (\n"
        + "select *\n"
        + "from \"sales_fact_1997\" as s\n"
        + "join \"customer\" as c\n"
        + "  on s.\"customer_id\" = c.\"customer_id\"\n"
        + "join \"product\" as p\n"
        + "  on s.\"product_id\" = p.\"product_id\"\n"
        + "join \"product_class\" as pc\n"
        + "  on p.\"product_class_id\" = pc.\"product_class_id\"\n"
        + "where c.\"city\" = 'San Francisco'\n"
        + "and pc.\"product_department\" = 'Snacks'"
        + ") match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr order by MR.\"net_weight\"";
    final String expected = "SELECT *\n"
        + "FROM (SELECT "
        + "\"sales_fact_1997\".\"product_id\" AS \"product_id\", "
        + "\"sales_fact_1997\".\"time_id\" AS \"time_id\", "
        + "\"sales_fact_1997\".\"customer_id\" AS \"customer_id\", "
        + "\"sales_fact_1997\".\"promotion_id\" AS \"promotion_id\", "
        + "\"sales_fact_1997\".\"store_id\" AS \"store_id\", "
        + "\"sales_fact_1997\".\"store_sales\" AS \"store_sales\", "
        + "\"sales_fact_1997\".\"store_cost\" AS \"store_cost\", "
        + "\"sales_fact_1997\".\"unit_sales\" AS \"unit_sales\", "
        + "\"customer\".\"customer_id\" AS \"customer_id0\", "
        + "\"customer\".\"account_num\" AS \"account_num\", "
        + "\"customer\".\"lname\" AS \"lname\", "
        + "\"customer\".\"fname\" AS \"fname\", "
        + "\"customer\".\"mi\" AS \"mi\", "
        + "\"customer\".\"address1\" AS \"address1\", "
        + "\"customer\".\"address2\" AS \"address2\", "
        + "\"customer\".\"address3\" AS \"address3\", "
        + "\"customer\".\"address4\" AS \"address4\", "
        + "\"customer\".\"city\" AS \"city\", "
        + "\"customer\".\"state_province\" AS \"state_province\", "
        + "\"customer\".\"postal_code\" AS \"postal_code\", "
        + "\"customer\".\"country\" AS \"country\", "
        + "\"customer\".\"customer_region_id\" AS \"customer_region_id\", "
        + "\"customer\".\"phone1\" AS \"phone1\", "
        + "\"customer\".\"phone2\" AS \"phone2\", "
        + "\"customer\".\"birthdate\" AS \"birthdate\", "
        + "\"customer\".\"marital_status\" AS \"marital_status\", "
        + "\"customer\".\"yearly_income\" AS \"yearly_income\", "
        + "\"customer\".\"gender\" AS \"gender\", "
        + "\"customer\".\"total_children\" AS \"total_children\", "
        + "\"customer\".\"num_children_at_home\" AS \"num_children_at_home\", "
        + "\"customer\".\"education\" AS \"education\", "
        + "\"customer\".\"date_accnt_opened\" AS \"date_accnt_opened\", "
        + "\"customer\".\"member_card\" AS \"member_card\", "
        + "\"customer\".\"occupation\" AS \"occupation\", "
        + "\"customer\".\"houseowner\" AS \"houseowner\", "
        + "\"customer\".\"num_cars_owned\" AS \"num_cars_owned\", "
        + "\"customer\".\"fullname\" AS \"fullname\", "
        + "\"product\".\"product_class_id\" AS \"product_class_id\", "
        + "\"product\".\"product_id\" AS \"product_id0\", "
        + "\"product\".\"brand_name\" AS \"brand_name\", "
        + "\"product\".\"product_name\" AS \"product_name\", "
        + "\"product\".\"SKU\" AS \"SKU\", "
        + "\"product\".\"SRP\" AS \"SRP\", "
        + "\"product\".\"gross_weight\" AS \"gross_weight\", "
        + "\"product\".\"net_weight\" AS \"net_weight\", "
        + "\"product\".\"recyclable_package\" AS \"recyclable_package\", "
        + "\"product\".\"low_fat\" AS \"low_fat\", "
        + "\"product\".\"units_per_case\" AS \"units_per_case\", "
        + "\"product\".\"cases_per_pallet\" AS \"cases_per_pallet\", "
        + "\"product\".\"shelf_width\" AS \"shelf_width\", "
        + "\"product\".\"shelf_height\" AS \"shelf_height\", "
        + "\"product\".\"shelf_depth\" AS \"shelf_depth\", "
        + "\"product_class\".\"product_class_id\" AS \"product_class_id0\", "
        + "\"product_class\".\"product_subcategory\" AS \"product_subcategory\", "
        + "\"product_class\".\"product_category\" AS \"product_category\", "
        + "\"product_class\".\"product_department\" AS \"product_department\", "
        + "\"product_class\".\"product_family\" AS \"product_family\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "INNER JOIN \"foodmart\".\"customer\" "
        + "ON \"sales_fact_1997\".\"customer_id\" = \"customer\".\"customer_id\"\n"
        + "INNER JOIN \"foodmart\".\"product\" "
        + "ON \"sales_fact_1997\".\"product_id\" = \"product\".\"product_id\"\n"
        + "INNER JOIN \"foodmart\".\"product_class\" "
        + "ON \"product\".\"product_class_id\" = \"product_class\".\"product_class_id\"\n"
        + "WHERE \"customer\".\"city\" = 'San Francisco' "
        + "AND \"product_class\".\"product_department\" = 'Snacks') "
        + "MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))\n"
        + "ORDER BY \"net_weight\"";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeDefineClause() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeDefineClause2() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < FIRST(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > LAST(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "FIRST(\"DOWN\".\"net_weight\", 0), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "LAST(\"UP\".\"net_weight\", 0))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeDefineClause3() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\",1),\n"
        + "      up as up.\"net_weight\" > LAST(up.\"net_weight\" + up.\"gross_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "LAST(\"UP\".\"net_weight\", 0) + LAST(\"UP\".\"gross_weight\", 0))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeDefineClause4() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\",1),\n"
        + "      up as up.\"net_weight\" > "
        + "PREV(LAST(up.\"net_weight\" + up.\"gross_weight\"),3)\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(LAST(\"UP\".\"net_weight\", 0) + "
        + "LAST(\"UP\".\"gross_weight\", 0), 3))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures1() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures MATCH_NUMBER() as match_num, "
        + "   CLASSIFIER() as var_match, "
        + "   STRT.\"net_weight\" as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   LAST(up.\"net_weight\") as end_nw"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL MATCH_NUMBER() AS \"MATCH_NUM\", "
        + "FINAL CLASSIFIER() AS \"VAR_MATCH\", "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "FINAL LAST(\"UP\".\"net_weight\", 0) AS \"END_NW\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures2() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   FINAL LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   LAST(up.\"net_weight\") as end_nw"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "FINAL LAST(\"UP\".\"net_weight\", 0) AS \"END_NW\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures3() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   RUNNING LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   LAST(up.\"net_weight\") as end_nw"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL (RUNNING LAST(\"DOWN\".\"net_weight\", 0)) AS \"BOTTOM_NW\", "
        + "FINAL LAST(\"UP\".\"net_weight\", 0) AS \"END_NW\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures4() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   FINAL COUNT(up.\"net_weight\") as up_cnt,"
        + "   FINAL COUNT(\"net_weight\") as down_cnt,"
        + "   RUNNING COUNT(\"net_weight\") as running_cnt"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL COUNT(\"UP\".\"net_weight\") AS \"UP_CNT\", "
        + "FINAL COUNT(\"net_weight\") AS \"DOWN_CNT\", "
        + "FINAL (RUNNING COUNT(\"net_weight\")) AS \"RUNNING_CNT\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures5() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures "
        + "   FIRST(STRT.\"net_weight\") as start_nw,"
        + "   LAST(UP.\"net_weight\") as up_cnt,"
        + "   AVG(DOWN.\"net_weight\") as down_cnt"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL FIRST(\"STRT\".\"net_weight\", 0) AS \"START_NW\", "
        + "FINAL LAST(\"UP\".\"net_weight\", 0) AS \"UP_CNT\", "
        + "FINAL (SUM(\"DOWN\".\"net_weight\") / "
        + "COUNT(\"DOWN\".\"net_weight\")) AS \"DOWN_CNT\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures6() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures "
        + "   FIRST(STRT.\"net_weight\") as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as up_cnt,"
        + "   FINAL SUM(DOWN.\"net_weight\") as down_cnt"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL FIRST(\"STRT\".\"net_weight\", 0) AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"UP_CNT\", "
        + "FINAL SUM(\"DOWN\".\"net_weight\") AS \"DOWN_CNT\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN "
        + "(\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeMeasures7() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures "
        + "   FIRST(STRT.\"net_weight\") as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as up_cnt,"
        + "   FINAL SUM(DOWN.\"net_weight\") as down_cnt"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr order by start_nw, up_cnt";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL FIRST(\"STRT\".\"net_weight\", 0) AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"UP_CNT\", "
        + "FINAL SUM(\"DOWN\".\"net_weight\") AS \"DOWN_CNT\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN "
        + "(\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))\n"
        + "ORDER BY \"START_NW\", \"UP_CNT\"";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternSkip1() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    after match skip to next row\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternSkip2() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    after match skip past last row\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP PAST LAST ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternSkip3() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    after match skip to FIRST down\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO FIRST \"DOWN\"\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE \"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternSkip4() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    after match skip to last down\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO LAST \"DOWN\"\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizePatternSkip5() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    after match skip to down\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO LAST \"DOWN\"\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeSubset1() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    after match skip to down\n"
        + "    pattern (strt down+ up+)\n"
        + "    subset stdn = (strt, down)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > NEXT(up.\"net_weight\")\n"
        + "  ) mr";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO LAST \"DOWN\"\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "SUBSET \"STDN\" = (\"DOWN\", \"STRT\")\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "NEXT(PREV(\"UP\".\"net_weight\", 0), 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeSubset2() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   AVG(STDN.\"net_weight\") as avg_stdn"
        + "    pattern (strt down+ up+)\n"
        + "    subset stdn = (strt, down)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "FINAL (SUM(\"STDN\".\"net_weight\") / "
        + "COUNT(\"STDN\".\"net_weight\")) AS \"AVG_STDN\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "SUBSET \"STDN\" = (\"DOWN\", \"STRT\")\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeSubset3() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   SUM(STDN.\"net_weight\") as avg_stdn"
        + "    pattern (strt down+ up+)\n"
        + "    subset stdn = (strt, down)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "FINAL SUM(\"STDN\".\"net_weight\") AS \"AVG_STDN\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "SUBSET \"STDN\" = (\"DOWN\", \"STRT\")\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeSubset4() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   SUM(STDN.\"net_weight\") as avg_stdn"
        + "    pattern (strt down+ up+)\n"
        + "    subset stdn = (strt, down), stdn2 = (strt, down)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "FINAL SUM(\"STDN\".\"net_weight\") AS \"AVG_STDN\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "SUBSET \"STDN\" = (\"DOWN\", \"STRT\"), \"STDN2\" = (\"DOWN\", \"STRT\")\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeRowsPerMatch1() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   SUM(STDN.\"net_weight\") as avg_stdn"
        + "    ONE ROW PER MATCH\n"
        + "    pattern (strt down+ up+)\n"
        + "    subset stdn = (strt, down), stdn2 = (strt, down)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "FINAL \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "FINAL LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "FINAL SUM(\"STDN\".\"net_weight\") AS \"AVG_STDN\"\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "SUBSET \"STDN\" = (\"DOWN\", \"STRT\"), \"STDN2\" = (\"DOWN\", \"STRT\")\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeRowsPerMatch2() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "   measures STRT.\"net_weight\" as start_nw,"
        + "   LAST(DOWN.\"net_weight\") as bottom_nw,"
        + "   SUM(STDN.\"net_weight\") as avg_stdn"
        + "    ALL ROWS PER MATCH\n"
        + "    pattern (strt down+ up+)\n"
        + "    subset stdn = (strt, down), stdn2 = (strt, down)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" < PREV(down.\"net_weight\"),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") "
        + "MATCH_RECOGNIZE(\n"
        + "MEASURES "
        + "RUNNING \"STRT\".\"net_weight\" AS \"START_NW\", "
        + "RUNNING LAST(\"DOWN\".\"net_weight\", 0) AS \"BOTTOM_NW\", "
        + "RUNNING SUM(\"STDN\".\"net_weight\") AS \"AVG_STDN\"\n"
        + "ALL ROWS PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "SUBSET \"STDN\" = (\"DOWN\", \"STRT\"), \"STDN2\" = (\"DOWN\", \"STRT\")\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) < "
        + "PREV(\"DOWN\".\"net_weight\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeWithin() {
    final String sql = "select *\n"
        + "  from \"employee\" match_recognize\n"
        + "  (\n"
        + "   order by \"hire_date\"\n"
        + "   ALL ROWS PER MATCH\n"
        + "   pattern (strt down+ up+) within interval '3:12:22.123' hour to second\n"
        + "   define\n"
        + "     down as down.\"salary\" < PREV(down.\"salary\"),\n"
        + "     up as up.\"salary\" > prev(up.\"salary\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"employee\") "
        + "MATCH_RECOGNIZE(\n"
        + "ORDER BY \"hire_date\"\n"
        + "ALL ROWS PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +) WITHIN INTERVAL '3:12:22.123' HOUR TO SECOND\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"salary\", 0) < "
        + "PREV(\"DOWN\".\"salary\", 1), "
        + "\"UP\" AS PREV(\"UP\".\"salary\", 0) > "
        + "PREV(\"UP\".\"salary\", 1))";
    sql(sql).ok(expected);
  }

  @Test void testMatchRecognizeIn() {
    final String sql = "select *\n"
        + "  from \"product\" match_recognize\n"
        + "  (\n"
        + "    partition by \"product_class_id\", \"brand_name\"\n"
        + "    order by \"product_class_id\" asc, \"brand_name\" desc\n"
        + "    pattern (strt down+ up+)\n"
        + "    define\n"
        + "      down as down.\"net_weight\" in (0, 1),\n"
        + "      up as up.\"net_weight\" > prev(up.\"net_weight\")\n"
        + "  ) mr";

    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"foodmart\".\"product\") MATCH_RECOGNIZE(\n"
        + "PARTITION BY \"product_class_id\", \"brand_name\"\n"
        + "ORDER BY \"product_class_id\", \"brand_name\" DESC\n"
        + "ONE ROW PER MATCH\n"
        + "AFTER MATCH SKIP TO NEXT ROW\n"
        + "PATTERN (\"STRT\" \"DOWN\" + \"UP\" +)\n"
        + "DEFINE "
        + "\"DOWN\" AS PREV(\"DOWN\".\"net_weight\", 0) = "
        + "CAST(0 AS DOUBLE) OR PREV(\"DOWN\".\"net_weight\", 0) = CAST(1 AS DOUBLE), "
        + "\"UP\" AS PREV(\"UP\".\"net_weight\", 0) > "
        + "PREV(\"UP\".\"net_weight\", 1))";
    sql(sql).ok(expected);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6546">[CALCITE-6546]
   * Hive dialect does not support a sub-query in the FROM clause without alias</a>. */
  @Test void testValues() {
    final String sql = "select \"a\"\n"
        + "from (values (1, 'x'), (2, 'yy')) as t(\"a\", \"b\")";
    final String expectedClickHouse = "SELECT `a`\n"
        + "FROM (SELECT 1 AS `a`, 'x ' AS `b`\n"
        + "UNION ALL\n"
        + "SELECT 2 AS `a`, 'yy' AS `b`)"; // almost the same as MySQL
    final String expectedHsqldb = "SELECT a\n"
        + "FROM (VALUES (1, 'x '),\n"
        + "(2, 'yy')) AS t (a, b)";
    final String expectedMysql = "SELECT `a`\n"
        + "FROM (SELECT 1 AS `a`, 'x ' AS `b`\n"
        + "UNION ALL\n"
        + "SELECT 2 AS `a`, 'yy' AS `b`) AS `t`";
    final String expectedPostgresql = "SELECT \"a\"\n"
        + "FROM (VALUES (1, 'x '),\n"
        + "(2, 'yy')) AS \"t\" (\"a\", \"b\")";
    final String expectedOracle = "SELECT \"a\"\n"
        + "FROM (SELECT 1 \"a\", 'x ' \"b\"\n"
        + "FROM \"DUAL\"\n"
        + "UNION ALL\n"
        + "SELECT 2 \"a\", 'yy' \"b\"\n"
        + "FROM \"DUAL\")";
    final String expectedHive = "SELECT `a`\n"
        + "FROM (SELECT 1 `a`, 'x ' `b`\n"
        + "UNION ALL\n"
        + "SELECT 2 `a`, 'yy' `b`) `t`";
    final String expectedBigQuery = "SELECT a\n"
        + "FROM (SELECT 1 AS a, 'x' AS b\n"
        + "UNION ALL\n"
        + "SELECT 2 AS a, 'yy' AS b)";
    final String expectedFirebolt = expectedPostgresql.replace("\"", "");
    final String expectedSnowflake = expectedPostgresql;
    final String expectedRedshift = "SELECT \"a\"\n"
        + "FROM (SELECT 1 AS \"a\", 'x ' AS \"b\"\n"
        + "UNION ALL\nSELECT 2 AS \"a\", 'yy' AS \"b\")";
    sql(sql)
        .withClickHouse().ok(expectedClickHouse)
        .withFirebolt().ok(expectedFirebolt)
        .withBigQuery().ok(expectedBigQuery)
        .withHive().ok(expectedHive)
        .withHsqldb().ok(expectedHsqldb)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql)
        .withRedshift().ok(expectedRedshift)
        .withSnowflake().ok(expectedSnowflake);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5179">[CALCITE-5179]
   * In RelToSqlConverter, AssertionError for values with more than two items
   * when SqlDialect#supportsAliasedValues is false</a>.
   */
  @Test void testThreeValues() {
    final String sql = "select * from (values (1), (2), (3)) as t(\"a\")\n";
    sql(sql)
        .withRedshift().ok("SELECT *\n"
            + "FROM (SELECT 1 AS \"a\"\n"
            + "UNION ALL\n"
            + "SELECT 2 AS \"a\"\n"
            + "UNION ALL\n"
            + "SELECT 3 AS \"a\")");
  }

  @Test void testValuesEmpty() {
    final String sql = "select *\n"
        + "from (values (1, 'a'), (2, 'bb')) as t(x, y)\n"
        + "limit 0";
    final RuleSet rules =
        RuleSets.ofList(PruneEmptyRules.SORT_FETCH_ZERO_INSTANCE);
    final String expectedMysql = "SELECT *\n"
        + "FROM (SELECT NULL AS `X`, NULL AS `Y`) AS `t`\n"
        + "WHERE 1 = 0";
    final String expectedOracle = "SELECT NULL \"X\", NULL \"Y\"\n"
        + "FROM \"DUAL\"\n"
        + "WHERE 1 = 0";
    final String expectedPostgresql = "SELECT *\n"
        + "FROM (VALUES (NULL, NULL)) AS \"t\" (\"X\", \"Y\")\n"
        + "WHERE 1 = 0";
    final String expectedClickHouse = expectedMysql;
    sql(sql)
        .optimize(rules, null)
        .withClickHouse().ok(expectedClickHouse)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withPostgresql().ok(expectedPostgresql);
  }

  /** Tests SELECT without FROM clause; effectively the same as a VALUES
   * query.
   *
   * <p>Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4724">[CALCITE-4724]
   * In JDBC adapter for ClickHouse, implement Values by generating SELECT
   * without FROM</a>. */
  @Test void testSelectWithoutFrom() {
    final String query = "select 2 + 2";
    final String expectedBigQuery = "SELECT 2 + 2";
    final String expectedClickHouse = expectedBigQuery;
    final String expectedHive = expectedBigQuery;
    final String expectedMysql = expectedBigQuery;
    final String expectedPostgresql = "SELECT 2 + 2\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withClickHouse().ok(expectedClickHouse)
        .withHive().ok(expectedHive)
        .withMysql().ok(expectedMysql)
        .withPostgresql().ok(expectedPostgresql);
  }

  @Test void testSelectOne() {
    final String query = "select 1";
    final String expectedBigQuery = "SELECT 1";
    final String expectedClickHouse = expectedBigQuery;
    final String expectedHive = expectedBigQuery;
    final String expectedMysql = expectedBigQuery;
    final String expectedPostgresql = "SELECT *\n"
        + "FROM (VALUES (1)) AS \"t\" (\"EXPR$0\")";
    sql(query)
        .withBigQuery().ok(expectedBigQuery)
        .withClickHouse().ok(expectedClickHouse)
        .withHive().ok(expectedHive)
        .withMysql().ok(expectedMysql)
        .withPostgresql().ok(expectedPostgresql);
  }

  /** As {@link #testValuesEmpty()} but with extra {@code SUBSTRING}. Before
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4524">[CALCITE-4524]
   * Make some fields non-nullable</a> was fixed, this case would fail with
   * {@code java.lang.IndexOutOfBoundsException}. */
  @Test void testValuesEmpty2() {
    final String sql0 = "select *\n"
        + "from (values (1, 'a'), (2, 'bb')) as t(x, y)\n"
        + "limit 0";
    final String sql = "SELECT SUBSTRING(y, 1, 1) FROM (" + sql0 + ") t";
    final RuleSet rules =
        RuleSets.ofList(PruneEmptyRules.SORT_FETCH_ZERO_INSTANCE);
    final String expected = "SELECT SUBSTRING(`Y`, 1, 1)\n"
        + "FROM (SELECT NULL AS `X`, NULL AS `Y`) AS `t`\n"
        + "WHERE 1 = 0";
    sql(sql).optimize(rules, null).withMysql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3840">[CALCITE-3840]
   * Re-aliasing of VALUES that has column aliases produces wrong SQL in the
   * JDBC adapter</a>. */
  @Test void testValuesReAlias() {
    final RelBuilder builder = relBuilder();
    final RelNode root = builder
        .values(new String[]{ "a", "b" }, 1, "x ", 2, "yy")
        .values(new String[]{ "a", "b" }, 1, "x ", 2, "yy")
        .join(JoinRelType.FULL)
        .project(builder.field("a"))
        .build();
    final String expectedSql = "SELECT \"t\".\"a\"\n"
        + "FROM (VALUES (1, 'x '),\n"
        + "(2, 'yy')) AS \"t\" (\"a\", \"b\")\n"
        + "FULL JOIN (VALUES (1, 'x '),\n"
        + "(2, 'yy')) AS \"t0\" (\"a\", \"b\") ON TRUE";
    assertThat(toSql(root), isLinux(expectedSql));

    // Now with indentation.
    final String expectedSql2 = "SELECT \"t\".\"a\"\n"
        + "FROM (VALUES (1, 'x '),\n"
        + "        (2, 'yy')) AS \"t\" (\"a\", \"b\")\n"
        + "  FULL JOIN (VALUES (1, 'x '),\n"
        + "        (2, 'yy')) AS \"t0\" (\"a\", \"b\") ON TRUE";
    assertThat(
        toSql(root, DatabaseProduct.CALCITE.getDialect(),
            c -> c.withIndentation(2)),
        isLinux(expectedSql2));
  }

  @Test void testTableScanHints() {
    final RelBuilder builder = relBuilder();
    builder.getCluster().setHintStrategies(HintStrategyTable.builder()
        .hintStrategy("PLACEHOLDERS", HintPredicates.TABLE_SCAN)
        .build());
    final RelNode root = builder
        .scan("orders")
        .hints(RelHint.builder("PLACEHOLDERS")
            .hintOption("a", "b")
            .build())
        .project(builder.field("PRODUCT"))
        .build();

    final String expectedSql = "SELECT \"PRODUCT\"\n"
        + "FROM \"scott\".\"orders\"";
    assertThat(
        toSql(root, DatabaseProduct.CALCITE.getDialect()),
        isLinux(expectedSql));
    final String expectedSql2 = "SELECT PRODUCT\n"
        + "FROM scott.orders\n"
        + "/*+ PLACEHOLDERS(a = 'b') */";
    assertThat(
        toSql(root, new AnsiSqlDialect(SqlDialect.EMPTY_CONTEXT)),
        isLinux(expectedSql2));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7905">[CALCITE-7905]
   * AnsiSqlDialect does not check hint names and options for block-comment delimiters</a>. */
  @Test void testTableScanHintsWithCommentDelimiter() {
    final RelBuilder builder = relBuilder();
    builder.getCluster().setHintStrategies(HintStrategyTable.builder()
        .hintStrategy("PLACEHOLDER", HintPredicates.TABLE_SCAN)
        .build());
    // Each entry maps the text expected in the error message to a hint that contains it
    final Map<String, RelHint> hints = ImmutableMap.<String, RelHint>builder()
        // hint name, no options
        .put("PLACE*/HOLDER", RelHint.builder("PLACE*/HOLDER").build())
        // key-value options, in the value and in the key
        .put("f */ g", RelHint.builder("PLACEHOLDER").hintOption("a", "f */ g").build())
        .put("h /* i", RelHint.builder("PLACEHOLDER").hintOption("h /* i", "b").build())
        // list options
        .put("b */ c", RelHint.builder("PLACEHOLDER").hintOption("b */ c").build())
        .put("d /* e", RelHint.builder("PLACEHOLDER").hintOption("a").hintOption("d /* e").build())
        .build();
    for (Map.Entry<String, RelHint> entry : hints.entrySet()) {
      final RelNode root = builder
          .scan("orders")
          .hints(entry.getValue())
          .project(builder.field("PRODUCT"))
          .build();

      final IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () ->
              toSql(root, new AnsiSqlDialect(SqlDialect.EMPTY_CONTEXT)));
      assertThat(e.getMessage(), containsString(entry.getKey()));
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2118">[CALCITE-2118]
   * RelToSqlConverter should only generate "*" if field names match</a>. */
  @Test void testPreserveAlias() {
    final String sql = "select \"warehouse_class_id\" as \"id\",\n"
        + " \"description\"\n"
        + "from \"warehouse_class\"";
    final String expected = ""
        + "SELECT \"warehouse_class_id\" AS \"id\", \"description\"\n"
        + "FROM \"foodmart\".\"warehouse_class\"";
    sql(sql).ok(expected);

    final String sql2 = "select \"warehouse_class_id\", \"description\"\n"
        + "from \"warehouse_class\"";
    final String expected2 = "SELECT *\n"
        + "FROM \"foodmart\".\"warehouse_class\"";
    sql(sql2).ok(expected2);
  }

  @Test void testPreservePermutation() {
    final String sql = "select \"description\", \"warehouse_class_id\"\n"
        + "from \"warehouse_class\"";
    final String expected = "SELECT \"description\", \"warehouse_class_id\"\n"
        + "FROM \"foodmart\".\"warehouse_class\"";
    sql(sql).ok(expected);
  }

  @Test void testFieldNamesWithAggregateSubQuery() {
    final String query = "select mytable.\"city\",\n"
        + "  sum(mytable.\"store_sales\") as \"my-alias\"\n"
        + "from (select c.\"city\", s.\"store_sales\"\n"
        + "  from \"sales_fact_1997\" as s\n"
        + "    join \"customer\" as c using (\"customer_id\")\n"
        + "  group by c.\"city\", s.\"store_sales\") AS mytable\n"
        + "group by mytable.\"city\"";

    final String expected = "SELECT \"t0\".\"city\","
        + " SUM(\"t0\".\"store_sales\") AS \"my-alias\"\n"
        + "FROM (SELECT \"customer\".\"city\","
        + " \"sales_fact_1997\".\"store_sales\"\n"
        + "FROM \"foodmart\".\"sales_fact_1997\"\n"
        + "INNER JOIN \"foodmart\".\"customer\""
        + " ON \"sales_fact_1997\".\"customer_id\""
        + " = \"customer\".\"customer_id\"\n"
        + "GROUP BY \"customer\".\"city\","
        + " \"sales_fact_1997\".\"store_sales\") AS \"t0\"\n"
        + "GROUP BY \"t0\".\"city\"";
    sql(query).ok(expected);
  }

  @Test void testUnparseSelectMustUseDialect() {
    final String query = "select * from \"product\"";
    final String expected = "SELECT *\n"
        + "FROM foodmart.product";

    final boolean[] callsUnparseCallOnSqlSelect = {false};
    final SqlDialect dialect = new SqlDialect(SqlDialect.EMPTY_CONTEXT) {
      @Override public void unparseCall(SqlWriter writer, SqlCall call,
          int leftPrec, int rightPrec) {
        if (call instanceof SqlSelect) {
          callsUnparseCallOnSqlSelect[0] = true;
        }
        super.unparseCall(writer, call, leftPrec, rightPrec);
      }
    };
    sql(query).dialect(dialect).ok(expected);

    assertThat("Dialect must be able to customize unparseCall() for SqlSelect",
        callsUnparseCallOnSqlSelect[0], is(true));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3651">[CALCITE-3651]
   * NullPointerException when convert relational algebra that correlates TableFunctionScan</a>. */
  @Test void testLateralCorrelate() {
    final String query = "select * from \"product\",\n"
        + "lateral table(RAMP(\"product\".\"product_id\"))";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\" AS \"$cor0\",\n"
        + "LATERAL (SELECT *\n"
        + "FROM TABLE(RAMP(\"$cor0\".\"product_id\"))) AS \"t\"";
    sql(query).ok(expected);
  }

  @Test void testUncollectExplicitAlias() {
    final String sql = "select did + 1\n"
        + "from unnest(select collect(\"department_id\") as deptid"
        + "            from \"department\") as t(did)";

    final String expected = "SELECT \"DEPTID\" + 1\n"
        + "FROM UNNEST((SELECT COLLECT(\"department_id\") AS \"DEPTID\"\n"
        + "FROM \"foodmart\".\"department\")) AS \"t0\" (\"DEPTID\")";
    sql(sql).ok(expected);
  }

  @Test void testUncollectImplicitAlias() {
    final String sql = "select did + 1\n"
        + "from unnest(select collect(\"department_id\") "
        + "            from \"department\") as t(did)";

    final String expected = "SELECT \"col_0\" + 1\n"
        + "FROM UNNEST((SELECT COLLECT(\"department_id\")\n"
        + "FROM \"foodmart\".\"department\")) AS \"t0\" (\"col_0\")";
    sql(sql).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6231">[CALCITE-6231]
   * JDBC adapter generates "UNNEST" when it should generate "UNNEST ... WITH ORDINALITY" </a>.
   */
  @Test void testUncollectExplicitAliasWithOrd() {
    final String sql = "select did + 1\n"
        + "from unnest(select collect(\"department_id\") as deptid \n"
        + "from \"department\") with ordinality as t(did, pos)";
    final String expected = "SELECT \"DEPTID\" + 1\n"
        + "FROM UNNEST((SELECT COLLECT(\"department_id\") AS \"DEPTID\"\n"
        + "FROM \"foodmart\".\"department\")) WITH ORDINALITY AS \"t0\" (\"DEPTID\", \"ORDINALITY\")";
    sql(sql).ok(expected);
  }

  @Test void testUnnestArray() {
    final String sql = "select * from UNNEST(array [1, 2, 3])";
    final String expected = "SELECT *\n"
        + "FROM UNNEST((SELECT ARRAY[1, 2, 3]\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\"))) AS \"t0\" (\"col_0\")";
    final String expectedPostgresql = "SELECT *\n"
        + "FROM UNNEST((SELECT ARRAY[1, 2, 3]\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\"))) AS \"t0\" (\"col_0\")";
    final String expectedHsqldb = "SELECT *\n"
        + "FROM UNNEST((SELECT ARRAY[1, 2, 3]\n"
        + "FROM (VALUES (0)) AS t (ZERO))) AS t0 (col_0)";
    sql(sql).ok(expected).
        withPostgresql().ok(expectedPostgresql).
        withHsqldb().ok(expectedHsqldb);
  }

  /** Tests that a generalized {@link org.apache.calcite.rel.core.Uncollect}
   * (pass-through fields) converts to SQL via {@code LATERAL UNNEST}. */
  @Test void testGeneralizedUncollect() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(b.field("DEPTNO"),
            b.call(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
                b.field("ENAME")))
        .uncollect(ImmutableBitSet.of(0), ImmutableBitSet.of(1), false, true, false)
        .build();
    final String expected = "SELECT \"$cor0\".\"DEPTNO\", \"t10\".\"$f1\"\n"
        + "FROM (SELECT \"DEPTNO\", ARRAY[\"ENAME\"] AS \"$f1\"\n"
        + "FROM \"scott\".\"EMP\") AS \"$cor0\",\n"
        + "LATERAL UNNEST((SELECT \"$cor0\".\"$f1\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\"))) AS \"t10\" (\"$f1\")";
    relFn(relFn).ok(expected);
  }

  /** As {@link #testGeneralizedUncollect()}, with outer (LEFT JOIN)
   * semantics. */
  @Test void testGeneralizedUncollectOuter() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(b.field("DEPTNO"),
            b.call(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
                b.field("ENAME")))
        .uncollect(ImmutableBitSet.of(0), ImmutableBitSet.of(1), false, true, true)
        .build();
    final String expected = "SELECT \"$cor0\".\"DEPTNO\", \"t10\".\"$f1\"\n"
        + "FROM (SELECT \"DEPTNO\", ARRAY[\"ENAME\"] AS \"$f1\"\n"
        + "FROM \"scott\".\"EMP\") AS \"$cor0\"\n"
        + "LEFT JOIN LATERAL UNNEST((SELECT \"$cor0\".\"$f1\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\"))) AS \"t10\" (\"$f1\") ON TRUE";
    relFn(relFn).ok(expected);
  }

  /** As {@link #testGeneralizedUncollect()}, with ORDINALITY, using PRESTO conformance. */
  @Test void testGeneralizedUncollectUnexpandedStruct() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(b.field("DEPTNO"),
            b.call(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
                b.call(SqlStdOperatorTable.ROW, b.field("EMPNO"),
                    b.field("ENAME"))))
        .uncollect(ImmutableBitSet.of(0), ImmutableBitSet.of(1), true, false, false)
        .build();
    final String expected = "SELECT \"$cor0\".\"DEPTNO\", \"t10\".\"$f1\","
        + " \"t10\".\"ORDINALITY\"\n"
        + "FROM (SELECT \"DEPTNO\", ARRAY[ROW(\"EMPNO\", \"ENAME\")] AS \"$f1\"\n"
        + "FROM \"scott\".\"EMP\") AS \"$cor0\",\n"
        + "LATERAL UNNEST((SELECT \"$cor0\".\"$f1\"\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\"))) WITH ORDINALITY"
        + " AS \"t10\" (\"$f1\", \"ORDINALITY\")";
    relFn(relFn).ok(expected);
    // Validation fails if the alias list does not have exactly 2 columns
    sql(expected)
        .schema(CalciteAssert.SchemaSpec.SCOTT_WITH_TEMPORAL)
        .parserConfig(
            SqlParser.config().withConformance(SqlConformanceEnum.PRESTO))
        .exec();
  }

  @Test void testWithinGroup1() {
    final String query = "select \"product_class_id\", collect(\"net_weight\") "
        + "within group (order by \"net_weight\" desc) "
        + "from \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", COLLECT(\"net_weight\") "
        + "WITHIN GROUP (ORDER BY \"net_weight\" DESC)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  /** RelToSqlConverter writes a WITHIN GROUP sort key that is an expression
   * as an ordinal, so the generated query sorts by a constant. */
  @Test void testWithinGroupExpression() {
    final String query = "select \"product_class_id\", collect(\"net_weight\") "
        + "within group (order by \"net_weight\" + 1) "
        + "from \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", COLLECT(\"net_weight\") "
        + "WITHIN GROUP (ORDER BY \"net_weight\" + 1)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  /** RelToSqlConverter drops WITHIN DISTINCT. */
  @Test void testWithinDistinct() {
    final String query = "select \"product_class_id\", sum(\"net_weight\") "
        + "within distinct (\"brand_name\") "
        + "from \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", SUM(\"net_weight\") "
        + "WITHIN DISTINCT (\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  /** As {@link #testWithinDistinct()}, with a FILTER. FILTER must be outside
   * WITHIN DISTINCT, so that the parser can read the query back. */
  @Test void testWithinDistinctFilter() {
    final String query = "select \"product_class_id\", sum(\"net_weight\") "
        + "within distinct (\"brand_name\") filter (where \"low_fat\") "
        + "from \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", SUM(\"net_weight\") "
        + "WITHIN DISTINCT (\"brand_name\") FILTER (WHERE \"low_fat\" IS TRUE)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testWithinGroup2() {
    final String query = "select \"product_class_id\", collect(\"net_weight\") "
        + "within group (order by \"low_fat\", \"net_weight\" desc nulls last) "
        + "from \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", COLLECT(\"net_weight\") "
        + "WITHIN GROUP (ORDER BY \"low_fat\", \"net_weight\" DESC NULLS LAST)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  @Test void testWithinGroup3() {
    final String query = "select \"product_class_id\", collect(\"net_weight\") "
        + "within group (order by \"net_weight\" desc), "
        + "min(\"low_fat\")"
        + "from \"product\" group by \"product_class_id\"";
    final String expected = "SELECT \"product_class_id\", COLLECT(\"net_weight\") "
        + "WITHIN GROUP (ORDER BY \"net_weight\" DESC), MIN(\"low_fat\")\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8068">[CALCITE-8068]
   * RelToSqlConverter should emit WITHIN GROUP before FILTER</a>. Tests that
   * {@code WITHIN GROUP} is emitted before {@code FILTER}, so that the
   * generated SQL is valid and can be parsed back. */
  @Test void testWithinGroup4() {
    final String query = "select \"product_class_id\", collect(\"net_weight\") "
        + "within group (order by \"net_weight\" desc) filter (where \"net_weight\" > 0)"
        + "from \"product\" group by \"product_class_id\"";
    // COLLECT is not built into PostgreSQL 17.12 or DuckDB 1.5.6. Both reject
    // the old FILTER ... WITHIN GROUP order with a syntax error and fail on
    // the expected query only because COLLECT is not a built-in function.
    final String expected = "SELECT \"product_class_id\", COLLECT(\"net_weight\") "
        + "WITHIN GROUP (ORDER BY \"net_weight\" DESC) "
        + "FILTER (WHERE \"net_weight\" > 0E0 IS TRUE)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(query).ok(expected);
    sql(expected).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8068">[CALCITE-8068]
   * RelToSqlConverter should emit WITHIN GROUP before FILTER</a>. Tests
   * {@code WITHIN GROUP} with {@code FILTER} across ordered-set aggregates and
   * SQL dialects (including PostgreSQL-dialect validation via Calcite's
   * {@link Planner} and MySQL {@code CASE} lowering). */
  @Test void testWithinGroupFilterDialects() {
    final String percentileQuery = "select \"product_class_id\", "
        + "percentile_disc(0.5) within group (order by \"net_weight\" desc) "
        + "filter (where \"net_weight\" > 0) "
        + "from \"product\" group by \"product_class_id\"";
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, and H2 2.4.240,
    // matching the original query (4 rows on a 14-row sample table). All three
    // reject the old FILTER ... WITHIN GROUP order with a syntax error.
    final String expectedPercentile = "SELECT \"product_class_id\", "
        + "PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY \"net_weight\" DESC) "
        + "FILTER (WHERE \"net_weight\" > 0E0 IS TRUE)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(percentileQuery).ok(expectedPercentile);
    sql(expectedPercentile).ok(expectedPercentile);
    sql(percentileQuery).withPostgresql().ok(expectedPercentile);
    assertPostgresqlSqlValid(expectedPercentile);

    final String listAggQuery = "select \"product_class_id\", "
        + "listagg(\"product_name\", ',') "
        + "within group (order by \"cases_per_pallet\") "
        + "filter (where \"low_fat\") "
        + "from \"product\" group by \"product_class_id\"";
    // Verified verbatim on H2 2.4.240, matching the original query (4 rows),
    // while the old order fails with a syntax error. PostgreSQL 17.12 and
    // DuckDB 1.5.6 lack LISTAGG, rejecting the old order as a syntax error and
    // the expected query only on the unknown function.
    final String expectedListAgg = "SELECT \"product_class_id\", "
        + "LISTAGG(\"product_name\", ',') "
        + "WITHIN GROUP (ORDER BY \"cases_per_pallet\") "
        + "FILTER (WHERE \"low_fat\" IS TRUE)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY \"product_class_id\"";
    sql(listAggQuery).ok(expectedListAgg);
    sql(expectedListAgg).ok(expectedListAgg);
    // Verified verbatim on MySQL 8.4.13 (default sql_mode), matching an
    // equivalent filtered GROUP_CONCAT query (4 rows).
    final String expectedMysql = "SELECT `product_class_id`, "
        + "GROUP_CONCAT(CASE WHEN `low_fat` IS TRUE THEN `product_name` ELSE NULL END "
        + "ORDER BY `cases_per_pallet` IS NULL, `cases_per_pallet` SEPARATOR ',')\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY `product_class_id`";
    sql(listAggQuery).withMysql().ok(expectedMysql);
    // Re-parse, validate, and convert back. Use exec() because re-unparsing
    // simplifies CASE WHEN low_fat IS TRUE and re-applies MySQL NULLS LAST
    // emulation (IS NULL) to the ORDER BY items.
    sql(expectedMysql)
        .parserConfig(
            MysqlSqlDialect.DEFAULT.configureParser(SqlParser.config()))
        .withLibrary(SqlLibrary.MYSQL)
        .withMysql()
        .exec();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8068">[CALCITE-8068]
   * RelToSqlConverter should emit WITHIN GROUP before FILTER</a>. Tests that
   * {@code WITHIN DISTINCT}, {@code WITHIN GROUP}, and {@code FILTER} are
   * emitted in SQL grammar order so the parser accepts the generated SQL. */
  @Test void testWithinDistinctWithinGroupFilter() throws Exception {
    // WITHIN DISTINCT is a Calcite extension (rejected by PostgreSQL 17.12,
    // DuckDB 1.5.6, HSQLDB 2.7.2, H2 2.4.240, and MySQL 8.4.13). We check
    // parsing only because SqlWithinGroupOperator.deriveType checks
    // operand(0).getOperator().isAggregator() without flattening and rejects
    // WITHIN DISTINCT inside WITHIN GROUP during validation.
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(b.groupKey("DEPTNO"),
            b.aggregateCall(SqlStdOperatorTable.COLLECT, b.field("SAL"))
                .unique(b.field("JOB"))
                .sort(b.desc(b.field("SAL")))
                .filter(b.greaterThan(b.field("SAL"), b.literal(0)))
                .as("C"))
        .build();
    final String expected = "SELECT \"DEPTNO\", COLLECT(\"SAL\") "
        + "WITHIN DISTINCT (\"JOB\") "
        + "WITHIN GROUP (ORDER BY \"SAL\" DESC) "
        + "FILTER (WHERE \"SAL\" > 0 IS TRUE) AS \"C\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\"";
    final String generated = relFn(relFn).ok(expected).exec();
    assertThat(SqlParser.create(generated).parseQuery(), notNullValue());

    final Function<RelBuilder, RelNode> withoutFilterFn = b -> b
        .scan("EMP")
        .aggregate(b.groupKey("DEPTNO"),
            b.aggregateCall(SqlStdOperatorTable.COLLECT, b.field("SAL"))
                .unique(b.field("JOB"))
                .sort(b.desc(b.field("SAL")))
                .as("C"))
        .build();
    final String expectedWithoutFilter = "SELECT \"DEPTNO\", COLLECT(\"SAL\") "
        + "WITHIN DISTINCT (\"JOB\") "
        + "WITHIN GROUP (ORDER BY \"SAL\" DESC) AS \"C\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\"";
    final String generatedWithoutFilter =
        relFn(withoutFilterFn).ok(expectedWithoutFilter).exec();
    assertThat(SqlParser.create(generatedWithoutFilter).parseQuery(),
        notNullValue());
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6036">[CALCITE-6036]
   * Support WITHIN GROUP (ORDER BY x) OVER (PARTITION BY y)</a>. Checks that an
   * inverse distribution function used as an analytic function is unparsed with
   * the sort key inside a {@code WITHIN GROUP} clause and the partition inside
   * the {@code OVER} clause. */
  @Test void testWithinGroupOver() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(
            b.aggregateCall(SqlStdOperatorTable.PERCENTILE_CONT, b.literal(0.5))
                .over()
                .partitionBy(b.field("DEPTNO"))
                .orderBy(b.field("SAL"))
                .rowsUnbounded()
                .allowPartial(true)
                .nullWhenCountZero(false)
                .as("c"))
        .build();
    final String expected = "SELECT PERCENTILE_CONT(5E-1) "
        + "WITHIN GROUP (ORDER BY \"SAL\") "
        + "OVER (PARTITION BY \"DEPTNO\") AS \"c\"\n"
        + "FROM \"scott\".\"EMP\"";
    relFn(relFn).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6036">[CALCITE-6036]
   * Support WITHIN GROUP (ORDER BY x) OVER (PARTITION BY y)</a>. Checks that
   * expressions (rather than plain column references) under both the WITHIN
   * GROUP order key and the OVER partition key are unparsed correctly. */
  @Test void testWithinGroupOverWithExpressions() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(
            b.aggregateCall(SqlStdOperatorTable.PERCENTILE_CONT, b.literal(0.5))
                .over()
                .partitionBy(
                    b.call(SqlStdOperatorTable.PLUS, b.field("DEPTNO"),
                        b.literal(1)))
                .orderBy(
                    b.call(SqlStdOperatorTable.MULTIPLY, b.field("SAL"),
                        b.literal(2)))
                .rowsUnbounded()
                .allowPartial(true)
                .nullWhenCountZero(false)
                .as("c"))
        .build();
    final String expected = "SELECT PERCENTILE_CONT(5E-1) "
        + "WITHIN GROUP (ORDER BY \"SAL\" * 2) "
        + "OVER (PARTITION BY \"DEPTNO\" + 1) AS \"c\"\n"
        + "FROM \"scott\".\"EMP\"";
    relFn(relFn).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6036">[CALCITE-6036]
   * Support WITHIN GROUP (ORDER BY x) OVER (PARTITION BY y)</a>. Checks
   * unparsing with multiple partition and sort expressions, including a
   * descending sort key. */
  @Test void testWithinGroupOverWithMultipleExpressions() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(
            b.aggregateCall(SqlStdOperatorTable.PERCENTILE_DISC, b.literal(0.5))
                .over()
                .partitionBy(
                    b.field("DEPTNO"),
                    b.call(SqlStdOperatorTable.PLUS, b.field("MGR"),
                        b.literal(1)))
                .orderBy(
                    b.desc(
                        b.call(SqlStdOperatorTable.MINUS, b.field("SAL"),
                            b.field("COMM"))))
                .rowsUnbounded()
                .allowPartial(true)
                .nullWhenCountZero(false)
                .as("c"))
        .build();
    final String expected = "SELECT PERCENTILE_DISC(5E-1) "
        + "WITHIN GROUP (ORDER BY \"SAL\" - \"COMM\" DESC) "
        + "OVER (PARTITION BY \"DEPTNO\", \"MGR\" + 1) AS \"c\"\n"
        + "FROM \"scott\".\"EMP\"";
    relFn(relFn).ok(expected);
  }

  @Test void testJsonValueExpressionOperator() {
    String query = "select \"product_name\" format json, "
        + "\"product_name\" format json encoding utf8, "
        + "\"product_name\" format json encoding utf16, "
        + "\"product_name\" format json encoding utf32 from \"product\"";
    final String expected = "SELECT \"product_name\" FORMAT JSON, "
        + "\"product_name\" FORMAT JSON, "
        + "\"product_name\" FORMAT JSON, "
        + "\"product_name\" FORMAT JSON\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonExists() {
    String query = "select json_exists(\"product_name\", 'lax $') from \"product\"";
    final String expected = "SELECT JSON_EXISTS(\"product_name\", 'lax $')\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonPretty() {
    String query = "select json_pretty(\"product_name\") from \"product\"";
    final String expected = "SELECT JSON_PRETTY(\"product_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonValue() {
    String query = "select json_value(\"product_name\", 'lax $') from \"product\"";
    final String expected = "SELECT JSON_VALUE(\"product_name\", 'lax $')\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonQuery() {
    String query = "select json_query(\"product_name\", 'lax $') from \"product\"";
    final String expected = "SELECT JSON_QUERY(\"product_name\", 'lax $' "
        + "WITHOUT ARRAY WRAPPER NULL ON EMPTY NULL ON ERROR)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonArray() {
    String query = "select json_array(\"product_name\", \"product_name\") from \"product\"";
    final String expected = "SELECT JSON_ARRAY(\"product_name\", \"product_name\" ABSENT ON NULL)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonArrayAgg() {
    String query = "select json_arrayagg(\"product_name\") from \"product\"";
    final String expected = "SELECT JSON_ARRAYAGG(\"product_name\" ABSENT ON NULL)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonObject() {
    String query = "select json_object(\"product_name\": \"product_id\") from \"product\"";
    final String expected = "SELECT "
        + "JSON_OBJECT(KEY \"product_name\" VALUE \"product_id\" NULL ON NULL)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonObjectAgg() {
    String query = "select json_objectagg(\"product_name\": \"product_id\") from \"product\"";
    final String expected = "SELECT "
        + "JSON_OBJECTAGG(KEY \"product_name\" VALUE \"product_id\" NULL ON NULL)\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonPredicate() {
    String query = "select "
        + "\"product_name\" is json, "
        + "\"product_name\" is json value, "
        + "\"product_name\" is json object, "
        + "\"product_name\" is json array, "
        + "\"product_name\" is json scalar, "
        + "\"product_name\" is not json, "
        + "\"product_name\" is not json value, "
        + "\"product_name\" is not json object, "
        + "\"product_name\" is not json array, "
        + "\"product_name\" is not json scalar "
        + "from \"product\"";
    final String expected = "SELECT "
        + "\"product_name\" IS JSON VALUE, "
        + "\"product_name\" IS JSON VALUE, "
        + "\"product_name\" IS JSON OBJECT, "
        + "\"product_name\" IS JSON ARRAY, "
        + "\"product_name\" IS JSON SCALAR, "
        + "\"product_name\" IS NOT JSON VALUE, "
        + "\"product_name\" IS NOT JSON VALUE, "
        + "\"product_name\" IS NOT JSON OBJECT, "
        + "\"product_name\" IS NOT JSON ARRAY, "
        + "\"product_name\" IS NOT JSON SCALAR\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4485">[CALCITE-4485]
   * JDBC adapter generates invalid SQL when one of the joins is {@code INNER
   * JOIN ... ON TRUE}</a>. */
  @Test void testCommaCrossJoin() {
    final Function<RelBuilder, RelNode> relFn = b ->
        b.scan("tpch", "customer")
            .aggregate(b.groupKey(b.field("nation_name")),
                b.count().as("cnt1"))
            .project(b.field("nation_name"), b.field("cnt1"))
            .as("cust")
            .scan("tpch", "lineitem")
            .aggregate(b.groupKey(),
                b.count().as("cnt2"))
            .project(b.field("cnt2"))
            .as("lineitem")
            .join(JoinRelType.INNER)
            .scan("tpch", "part")
            .join(JoinRelType.LEFT,
                b.equals(b.field(2, "cust", "nation_name"),
                    b.field(2, "part", "p_brand")))
            .project(b.field("cust", "nation_name"),
                b.alias(
                    b.call(SqlStdOperatorTable.MINUS,
                        b.field("cnt1"),
                        b.field("cnt2")),
                    "f1"))
            .build();

    // For documentation purposes, here is the query that was generated before
    // [CALCITE-4485] was fixed.
    final String previousPostgresql = ""
        + "SELECT \"t\".\"nation_name\", \"t\".\"cnt1\" - \"t0\".\"cnt2\" AS \"f1\"\n"
        + "FROM (SELECT \"nation_name\", COUNT(*) AS \"cnt1\"\n"
        + "FROM \"tpch\".\"customer\"\n"
        + "GROUP BY \"nation_name\") AS \"t\",\n"
        + "(SELECT COUNT(*) AS \"cnt2\"\n"
        + "FROM \"tpch\".\"lineitem\") AS \"t0\"\n"
        + "LEFT JOIN \"tpch\".\"part\" ON \"t\".\"nation_name\" = \"part\".\"p_brand\"";
    final String expectedPostgresql = ""
        + "SELECT \"t\".\"nation_name\", \"t\".\"cnt1\" - \"t0\".\"cnt2\" AS \"f1\"\n"
        + "FROM (SELECT \"nation_name\", COUNT(*) AS \"cnt1\"\n"
        + "FROM \"tpch\".\"customer\"\n"
        + "GROUP BY \"nation_name\") AS \"t\"\n"
        + "CROSS JOIN (SELECT COUNT(*) AS \"cnt2\"\n"
        + "FROM \"tpch\".\"lineitem\") AS \"t0\"\n"
        + "LEFT JOIN \"tpch\".\"part\" ON \"t\".\"nation_name\" = \"part\".\"p_brand\"";
    relFn(relFn)
        .schema(CalciteAssert.SchemaSpec.TPCH)
        .withPostgresql().ok(expectedPostgresql);
  }

  /** A cartesian product is unparsed as a CROSS JOIN on Spark,
   * comma join on other DBs.
   *
   * @see SqlDialect#emulateJoinTypeForCrossJoin()
   */
  @Test void testCrossJoinEmulation() {
    final String expectedSpark = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "CROSS JOIN `foodmart`.`department`";
    final String expectedMysql = "SELECT *\n"
        + "FROM `foodmart`.`employee`,\n"
        + "`foodmart`.`department`";
    Consumer<String> fn = sql ->
        sql(sql)
            .withSpark().ok(expectedSpark)
            .withMysql().ok(expectedMysql);
    fn.accept("select * from \"employee\", \"department\"");
    fn.accept("select * from \"employee\" cross join \"department\"");
    fn.accept("select * from \"employee\" join \"department\" on true");
  }

  /** Similar to {@link #testCommaCrossJoin()} (but uses SQL)
   * and {@link #testCrossJoinEmulation()} (but is 3 way). We generate a comma
   * join if the only joins are {@code CROSS JOIN} or
   * {@code INNER JOIN ... ON TRUE}, and if we're not on Spark. */
  @Test void testCommaCrossJoin3way() {
    String sql = "select *\n"
        + "from \"store\" as s\n"
        + "inner join \"employee\" as e on true\n"
        + "cross join \"department\" as d";
    final String expectedMysql = "SELECT *\n"
        + "FROM `foodmart`.`store`,\n"
        + "`foodmart`.`employee`,\n"
        + "`foodmart`.`department`";
    final String expectedSpark = "SELECT *\n"
        + "FROM `foodmart`.`store`\n"
        + "CROSS JOIN `foodmart`.`employee`\n"
        + "CROSS JOIN `foodmart`.`department`";
    final String expectedStarRocks = "SELECT *\n"
        + "FROM `foodmart`.`store`,\n"
        + "`foodmart`.`employee`,\n"
        + "`foodmart`.`department`";
    sql(sql)
        .withMysql().ok(expectedMysql)
        .withSpark().ok(expectedSpark)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7537">[CALCITE-7537]
   * Invalid Postgres SQL generated for right-deep comma join trees</a>.
   *
   * <p>As {@link #testCommaCrossJoin3way()}, but with a right-deep join tree.
   * The SQL parser produces left-deep trees, so we use {@link RelBuilder}
   * to construct: {@code Join(DEPT, Join(BONUS, SALGRADE))}.
   *
   * <p>A right-deep cross join should produce the same flat comma-separated
   * FROM list as a left-deep one. */
  @Test void testCommaCrossJoin3wayRightDeep() {
    // Use tables with no overlapping column names to avoid SELECT * expansion
    final Function<RelBuilder, RelNode> relFn = b ->
        b.scan("DEPT")
            .scan("BONUS")
            .scan("SALGRADE")
            .join(JoinRelType.INNER) // Join(BONUS, SALGRADE)
            .join(JoinRelType.INNER) // Join(DEPT, Join(BONUS, SALGRADE))
            .build();
    final String expectedMysql = "SELECT *\n"
        + "FROM `scott`.`DEPT`,\n"
        + "`scott`.`BONUS`,\n"
        + "`scott`.`SALGRADE`";
    final String expectedPostgresql = "SELECT *\n"
        + "FROM \"scott\".\"DEPT\",\n"
        + "\"scott\".\"BONUS\",\n"
        + "\"scott\".\"SALGRADE\"";
    relFn(relFn)
        .withMysql().ok(expectedMysql)
        .withPostgresql().ok(expectedPostgresql);
  }

  /** As {@link #testCommaCrossJoin3way()}, but shows that if there is a
   * {@code LEFT JOIN} in the FROM clause, we can't use comma-join. */
  @Test void testLeftJoinPreventsCommaJoin() {
    String sql = "select *\n"
        + "from \"store\" as s\n"
        + "left join \"employee\" as e on true\n"
        + "cross join \"department\" as d";
    final String expectedMysql = "SELECT *\n"
        + "FROM `foodmart`.`store`\n"
        + "LEFT JOIN `foodmart`.`employee` ON TRUE\n"
        + "CROSS JOIN `foodmart`.`department`";
    sql(sql).withMysql().ok(expectedMysql);
  }

  /** As {@link #testLeftJoinPreventsCommaJoin()}, but the non-cross-join
   * occurs later in the FROM clause. */
  @Test void testRightJoinPreventsCommaJoin() {
    String sql = "select *\n"
        + "from \"store\" as s\n"
        + "cross join \"employee\" as e\n"
        + "right join \"department\" as d on true";
    final String expectedMysql = "SELECT *\n"
        + "FROM `foodmart`.`store`\n"
        + "CROSS JOIN `foodmart`.`employee`\n"
        + "RIGHT JOIN `foodmart`.`department` ON TRUE";
    sql(sql).withMysql().ok(expectedMysql);
  }

  /** As {@link #testLeftJoinPreventsCommaJoin()}, but the impediment is a
   * {@code JOIN} whose condition is not {@code TRUE}. */
  @Test void testOnConditionPreventsCommaJoin() {
    String sql = "select *\n"
        + "from \"store\" as s\n"
        + "join \"employee\" as e on s.\"store_id\" = e.\"store_id\"\n"
        + "cross join \"department\" as d";
    final String expectedMysql = "SELECT *\n"
        + "FROM `foodmart`.`store`\n"
        + "INNER JOIN `foodmart`.`employee`"
        + " ON `store`.`store_id` = `employee`.`store_id`\n"
        + "CROSS JOIN `foodmart`.`department`";
    sql(sql).withMysql().ok(expectedMysql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6205">[CALCITE-6205]
   * Add BITAND_AGG, BITOR_AGG functions (enabled in Snowflake library)</a>. */
  @Test void testBitAndAgg() {
    final String query = "select bit_and(\"product_id\")\n"
        + "from \"product\"";
    final String expectedSnowflake = "SELECT BITAND_AGG(\"product_id\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withSnowflake().ok(expectedSnowflake);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6205">[CALCITE-6205]
   * Add BITAND_AGG, BITOR_AGG functions (enabled in Snowflake library)</a>. */
  @Test void testBitOrAgg() {
    final String query = "select bit_or(\"product_id\")\n"
        + "from \"product\"";
    final String expectedSnowflake = "SELECT BITOR_AGG(\"product_id\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withSnowflake().ok(expectedSnowflake);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6220">[CALCITE-6220]
   * Rewrite MIN/MAX(bool) as BOOL_AND/BOOL_OR for Postgres, Redshift</a>. */
  @Test void testMaxMinOnBooleanColumn() {
    final String query = "select max(\"brand_name\" = 'a'), "
        + "min(\"brand_name\" = 'a'), "
        + "min(\"brand_name\")\n"
        + "from \"product\"";
    final String expected = "SELECT MAX(\"brand_name\" = 'a'), "
        + "MIN(\"brand_name\" = 'a'), "
        + "MIN(\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedBigQuery = "SELECT MAX(brand_name = 'a'), "
        + "MIN(brand_name = 'a'), "
        + "MIN(brand_name)\n"
        + "FROM foodmart.product";
    final String expectedPostgres = "SELECT BOOL_OR(\"brand_name\" = 'a'), "
        + "BOOL_AND(\"brand_name\" = 'a'), "
        + "MIN(\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedRedshift = "SELECT BOOL_OR(\"brand_name\" = 'a'), "
        + "BOOL_AND(\"brand_name\" = 'a'), "
        + "MIN(\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSnowflake = "SELECT BOOLOR_AGG(\"brand_name\" = 'a'), "
        + "BOOLAND_AGG(\"brand_name\" = 'a'), "
        + "MIN(\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
      .ok(expected)
      .withBigQuery().ok(expectedBigQuery)
      .withPostgresql().ok(expectedPostgres)
      .withSnowflake().ok(expectedSnowflake)
      .withRedshift().ok(expectedPostgres);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6156">[CALCITE-6156]
   * Add ENDSWITH, STARTSWITH functions (enabled in Postgres, Snowflake libraries)</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6931">[CALCITE-6931]
   * STARTSWITH/ENDSWITH in SPARK should not convert to STARTS_WITH/ENDS_WITH</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6967">[CALCITE-6967]
   * Unparsing STARTS_WITH/ENDS_WITH/BIT functions is incorrect for the Clickhouse dialect</a>.*/
  @Test void testStartsWith() {
    final String query = "select startswith(\"brand_name\", 'a')\n"
        + "from \"product\"";
    final String expectedBigQuery = "SELECT STARTS_WITH(brand_name, 'a')\n"
        + "FROM foodmart.product";
    final String expectedPostgres = "SELECT STARTS_WITH(\"brand_name\", 'a')\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSnowflake = "SELECT STARTSWITH(\"brand_name\", 'a')\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSpark = "SELECT STARTSWITH(`brand_name`, 'a')\n"
        + "FROM `foodmart`.`product`";
    final String expectedClickHouse = "SELECT startsWith(`brand_name`, 'a')\n"
        + "FROM `foodmart`.`product`";
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withBigQuery().ok(expectedBigQuery);
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withPostgresql().ok(expectedPostgres);
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withSnowflake().ok(expectedSnowflake);
    sql(query).withLibrary(SqlLibrary.SPARK).withSpark().ok(expectedSpark);
    sql(query).withLibrary(SqlLibrary.CLICKHOUSE).withClickHouse().ok(expectedClickHouse);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6967">[CALCITE-6967]
   * Unparsing STARTS_WITH/ENDS_WITH/BIT functions is incorrect for the Clickhouse dialect</a>.*/
  @Test void testClickHouseBitFunctions() {
    final String bitQuery = "select bitand(\"product_id\", \"product_id\"),\n"
        + "bitor(\"product_id\", \"product_id\"),\n"
        + "bitxor(\"product_id\", \"product_id\"),\n"
        + "bitnot(\"product_id\")\n"
        + "from \"product\"";
    final String clickHouseExpected = "SELECT bitAnd(`product_id`, `product_id`),"
        + " bitOr(`product_id`, `product_id`),"
        + " bitXor(`product_id`, `product_id`),"
        + " bitNot(`product_id`)\n"
        + "FROM `foodmart`.`product`";

    sql(bitQuery).withClickHouse().ok(clickHouseExpected);
  }

  /** ClickHouse applies the same backslash escape sequences inside
   * back-tick-quoted identifiers as inside string literals, so
   * {@link SqlDialect#quoteIdentifier(StringBuilder, String)} must double it. */
  @Test void testClickHouseQuoteIdentifierWithBackslash() {
    final SqlDialect dialect = DatabaseProduct.CLICKHOUSE.getDialect();
    assertThat(dialect.quoteIdentifier("x\\"), is("`x\\\\`"));
    assertThat(dialect.quoteIdentifier("\\x"), is("`\\\\x`"));
    assertThat(dialect.quoteIdentifier("x\\y"), is("`x\\\\y`"));
    assertThat(dialect.quoteIdentifier("x\\\\"), is("`x\\\\\\\\`"));
    // A back-tick is still escaped as `` after backslashes are doubled
    assertThat(dialect.quoteIdentifier("x`y"), is("`x``y`"));
    assertThat(dialect.quoteIdentifier("x\\`y"), is("`x\\\\``y`"));
  }

  @Test void testClickHouseArrayFunctions() {

  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6156">[CALCITE-6156]
   * Add ENDSWITH, STARTSWITH functions (enabled in Postgres, Snowflake libraries)</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6931">[CALCITE-6931]
   * STARTSWITH/ENDSWITH in SPARK should not convert to STARTS_WITH/ENDS_WITH</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6967">[CALCITE-6967]
   * STARTSWITH/ENDSWITH can not parse correctly in ClickHouse</a>.*/
  @Test void testEndsWith() {
    final String query = "select endswith(\"brand_name\", 'a')\n"
        + "from \"product\"";
    final String expectedBigQuery = "SELECT ENDS_WITH(brand_name, 'a')\n"
        + "FROM foodmart.product";
    final String expectedPostgres = "SELECT ENDS_WITH(\"brand_name\", 'a')\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSnowflake = "SELECT ENDSWITH(\"brand_name\", 'a')\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSpark = "SELECT ENDSWITH(`brand_name`, 'a')\n"
        + "FROM `foodmart`.`product`";
    final String expectedClickHouse = "SELECT endsWith(`brand_name`, 'a')\n"
        + "FROM `foodmart`.`product`";
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withBigQuery().ok(expectedBigQuery);
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withPostgresql().ok(expectedPostgres);
    sql(query).withLibrary(SqlLibrary.SNOWFLAKE).withSnowflake().ok(expectedSnowflake);
    sql(query).withLibrary(SqlLibrary.SPARK).withSpark().ok(expectedSpark);
    sql(query).withLibrary(SqlLibrary.CLICKHOUSE).withClickHouse().ok(expectedClickHouse);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6182">[CALCITE-6182]
   * Add LENGTH/LEN functions (enabled in Snowflake library)</a>. */
  @Test void testSnowflakeLength() {
    final String query = "select CHAR_LENGTH(\"brand_name\")\n"
        + "from \"product\"";
    final String expectedBigQuery = "SELECT CHAR_LENGTH(brand_name)\n"
        + "FROM foodmart.product";
    // Snowflake would accept either LEN or LENGTH, but we currently unparse into "LENGTH"
    // since it seems to be used across more dialects.
    final String expectedSnowflake = "SELECT LENGTH(\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedDuckDB = expectedSnowflake;
    final String expectedSqlite = expectedDuckDB;
    Sql sql = sql(query).withLibrary(SqlLibrary.BIG_QUERY);
    sql.withBigQuery().ok(expectedBigQuery);
    sql.withSnowflake().ok(expectedSnowflake);
    sql.withDuckDB().ok(expectedDuckDB);
    sql.withSQLite().ok(expectedSqlite);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6643">[CALCITE-6643]
   *  Char_Length Function is not recognized in PrestoSql.
   *  Add LENGTH function in PrestoSqlDialect</a>. */
  @Test void testPrestoSqlLength() {
    final String query = "select CHAR_LENGTH(\"brand_name\")\n"
        + "from \"product\"";
    final String expected = "SELECT LENGTH(\"brand_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6892">[CALCITE-6892]
   *  CHAR_LENGTH Function is not recognized in DerbySQL</a>. */
  @Test void testDerbySqlLength() {
    final String query = "select CHAR_LENGTH(\"brand_name\")\n"
        + "from \"product\"";
    final String expected = "SELECT LENGTH(brand_name)\n"
        + "FROM foodmart.product";
    sql(query).withDerby().ok(expected);

    final String query1 = "select CHARACTER_LENGTH(\"brand_name\")\n"
        + "from \"product\"";
    sql(query1).withDerby().ok(expected);
  }

  @Test void testSubstringInSpark() {
    final String query = "select substring(\"brand_name\" from 2) "
        + "from \"product\"\n";
    final String expected = "SELECT SUBSTRING(`brand_name`, 2)\n"
        + "FROM `foodmart`.`product`";
    sql(query).withSpark().ok(expected);
  }

  @Test void testSubstringWithForInSpark() {
    final String query = "select substring(\"brand_name\" from 2 for 3) "
        + "from \"product\"\n";
    final String expected = "SELECT SUBSTRING(`brand_name`, 2, 3)\n"
        + "FROM `foodmart`.`product`";
    sql(query).withSpark().ok(expected);
  }

  @Test void testFloorInSpark() {
    final String query = "select floor(\"hire_date\" TO MINUTE) "
        + "from \"employee\"";
    final String expected = "SELECT DATE_TRUNC('MINUTE', `hire_date`)\n"
        + "FROM `foodmart`.`employee`";
    sql(query).withSpark().ok(expected);
  }

  @Test void testNumericFloorInSpark() {
    final String query = "select floor(\"salary\") "
        + "from \"employee\"";
    final String expected = "SELECT FLOOR(`salary`)\n"
        + "FROM `foodmart`.`employee`";
    sql(query).withSpark().ok(expected);
  }

  @Test void testJsonStorageSize() {
    String query = "select json_storage_size(\"product_name\") from \"product\"";
    final String expected = "SELECT JSON_STORAGE_SIZE(\"product_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testCubeWithGroupBy() {
    final String query = "select count(*) "
        + "from \"foodmart\".\"product\" "
        + "group by cube(\"product_id\",\"product_class_id\")";
    final String expected = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY CUBE(\"product_id\", \"product_class_id\")";
    final String expectedSpark = "SELECT COUNT(*)\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY CUBE(`product_id`, `product_class_id`)";
    sql(query)
        .ok(expected)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(expectedSpark);
  }

  @Test void testRollupWithGroupBy() {
    final String query = "select count(*) "
        + "from \"foodmart\".\"product\" "
        + "group by rollup(\"product_id\",\"product_class_id\")";
    final String expected = "SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "GROUP BY ROLLUP(\"product_id\", \"product_class_id\")";
    final String expectedSpark = "SELECT COUNT(*)\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_id`, `product_class_id`)";
    final String expectedStarRocks = "SELECT COUNT(*)\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_id`, `product_class_id`)";
    sql(query)
        .ok(expected)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(expectedSpark)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testJsonType() {
    String query = "select json_type(\"product_name\") from \"product\"";
    final String expected = "SELECT "
        + "JSON_TYPE(\"product_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonDepth() {
    String query = "select json_depth(\"product_name\") from \"product\"";
    final String expected = "SELECT "
        + "JSON_DEPTH(\"product_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonLength() {
    String query = "select json_length(\"product_name\", 'lax $'), "
        + "json_length(\"product_name\") from \"product\"";
    final String expected = "SELECT JSON_LENGTH(\"product_name\", 'lax $'), "
        + "JSON_LENGTH(\"product_name\")\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonKeys() {
    String query = "select json_keys(\"product_name\", 'lax $') from \"product\"";
    final String expected = "SELECT JSON_KEYS(\"product_name\", 'lax $')\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testJsonRemove() {
    String query = "select json_remove(\"product_name\", '$[0]') from \"product\"";
    final String expected = "SELECT JSON_REMOVE(\"product_name\", '$[0]')\n"
           + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test public void testJsonInsert() {
    String query0 = "select json_insert(\"product_name\", '$', 10) from \"product\"";
    String query1 = "select json_insert(cast(null as varchar), '$', 10, '$', null, '$',"
        + " '\n\t\n') from \"product\"";
    final String expected0 = "SELECT JSON_INSERT(\"product_name\", '$', 10)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expected1 = "SELECT JSON_INSERT(NULL, '$', 10, '$', NULL, '$', "
        + "'\n\t\n')\nFROM \"foodmart\".\"product\"";
    sql(query0).ok(expected0);
    sql(query1).ok(expected1);
  }

  @Test public void testJsonReplace() {
    String query = "select json_replace(\"product_name\", '$', 10) from \"product\"";
    String query1 = "select json_replace(cast(null as varchar), '$', 10, '$', null, '$',"
        + " '\n\t\n') from \"product\"";
    final String expected = "SELECT JSON_REPLACE(\"product_name\", '$', 10)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expected1 = "SELECT JSON_REPLACE(NULL, '$', 10, '$', NULL, '$', "
        + "'\n\t\n')\nFROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
    sql(query1).ok(expected1);
  }

  @Test public void testJsonSet() {
    String query = "select json_set(\"product_name\", '$', 10) from \"product\"";
    String query1 = "select json_set(cast(null as varchar), '$', 10, '$', null, '$',"
        + " '\n\t\n') from \"product\"";
    final String expected = "SELECT JSON_SET(\"product_name\", '$', 10)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expected1 = "SELECT JSON_SET(NULL, '$', 10, '$', NULL, '$', "
        + "'\n\t\n')\nFROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
    sql(query1).ok(expected1);
  }

  @Test void testUnionAll() {
    String query = "select A.\"department_id\" "
        + "from \"foodmart\".\"employee\" A "
        + " where A.\"department_id\" = ( select min( A.\"department_id\") from \"foodmart\".\"department\" B where 1=2 )";
    final String expectedOracle = "SELECT \"employee\".\"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "INNER JOIN (SELECT \"t1\".\"department_id\" \"department_id0\", MIN(\"t1\".\"department_id\") \"EXPR$0\"\n"
        + "FROM (SELECT NULL \"department_id\", NULL \"department_description\"\n"
        + "FROM \"DUAL\"\n"
        + "WHERE 1 = 0) \"t\",\n"
        + "(SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "GROUP BY \"department_id\") \"t1\"\n"
        + "GROUP BY \"t1\".\"department_id\"\n"
        + "HAVING \"t1\".\"department_id\" = MIN(\"t1\".\"department_id\")) \"t4\" ON \"employee\".\"department_id\" = \"t4\".\"department_id0\"";
    final String expectedNoExpand = "SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\" AS \"employee\"\n"
        + "WHERE \"department_id\" = (SELECT MIN(\"employee\".\"department_id\")\n"
        + "FROM \"foodmart\".\"department\"\n"
        + "WHERE 1 = 2)";
    final String expected = "SELECT \"employee\".\"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "INNER JOIN (SELECT \"t1\".\"department_id\" AS \"department_id0\", MIN(\"t1\".\"department_id\") AS \"EXPR$0\"\n"
        + "FROM (SELECT *\n"
        + "FROM (VALUES (NULL, NULL)) AS \"t\" (\"department_id\", \"department_description\")\n"
        + "WHERE 1 = 0) AS \"t\",\n"
        + "(SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "GROUP BY \"department_id\") AS \"t1\"\n"
        + "GROUP BY \"t1\".\"department_id\"\n"
        + "HAVING \"t1\".\"department_id\" = MIN(\"t1\".\"department_id\")) AS \"t4\" ON \"employee\".\"department_id\" = \"t4\".\"department_id0\"";
    sql(query)
        .ok(expectedNoExpand)
        .withConfig(c -> c.withExpand(true)).ok(expected)
        .withOracle().ok(expectedOracle);
  }

  @Test void testSmallintOracle() {
    String query = "SELECT CAST(\"department_id\" AS SMALLINT) FROM \"employee\"";
    String expected = "SELECT CAST(\"department_id\" AS NUMBER(5))\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withOracle().ok(expected);
  }

  @Test void testBigintOracle() {
    String query = "SELECT CAST(\"department_id\" AS BIGINT) FROM \"employee\"";
    String expected = "SELECT CAST(\"department_id\" AS NUMBER(19))\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withOracle().ok(expected);
  }

  @Test void testDoubleOracle() {
    String query = "SELECT CAST(\"department_id\" AS DOUBLE) FROM \"employee\"";
    String expected = "SELECT CAST(\"department_id\" AS DOUBLE PRECISION)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withOracle().ok(expected);
  }

  @Test void testRedshiftCastToTinyint() {
    String query = "SELECT CAST(\"department_id\" AS tinyint) FROM \"employee\"";
    String expected = "SELECT CAST(\"department_id\" AS \"int2\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withRedshift().ok(expected);
  }

  @Test void testRedshiftCastToDouble() {
    String query = "SELECT CAST(\"department_id\" AS double) FROM \"employee\"";
    String expected = "SELECT CAST(\"department_id\" AS \"float8\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withRedshift().ok(expected);
  }

  @Test void testIndexOperatorsBigQuery() {
    Consumer<String> consumer = operator -> {
      String query = "SELECT SPLIT('h,e,l,l,o')[" + operator + "(1)] FROM \"employee\"";
      String expected = "SELECT SPLIT('h,e,l,l,o')[" + operator + "(1)]\nFROM foodmart.employee";
      sql(query).withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).ok(expected);
    };
    consumer.accept("OFFSET");
    consumer.accept("ORDINAL");
    consumer.accept("SAFE_OFFSET");
    consumer.accept("SAFE_ORDINAL");
  }

  @Test void testIndexWithoutOperatorBigQuery() {
    String query = "SELECT SPLIT('h,e,l,l,o')[1] FROM \"employee\"";
    String error = "BigQuery requires an array subscript operator to index an array";
    sql(query).withBigQuery().withLibrary(SqlLibrary.BIG_QUERY).throws_(error);
  }

  @Test void testDateLiteralOracle() {
    String query = "SELECT DATE '1978-05-02' FROM \"employee\"";
    String expected = "SELECT TO_DATE('1978-05-02', 'YYYY-MM-DD')\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withOracle().ok(expected);
  }

  @Test void testTimestampLiteralOracle() {
    String query = "SELECT TIMESTAMP '1978-05-02 12:34:56.78' FROM \"employee\"";
    String expected = "SELECT TO_TIMESTAMP('1978-05-02 12:34:56.78',"
        + " 'YYYY-MM-DD HH24:MI:SS.FF')\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withOracle().ok(expected);
  }

  @Test void testTimeLiteralOracle() {
    String query = "SELECT TIME '12:34:56.78' FROM \"employee\"";
    String expected = "SELECT TO_TIME('12:34:56.78', 'HH24:MI:SS.FF')\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withOracle().ok(expected);
  }

  @Test void testSupportsDataType() {
    final RelDataTypeFactory typeFactory =
        new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    final RelDataType booleanDataType = typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType integerDataType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final SqlDialect oracleDialect = DatabaseProduct.ORACLE.getDialect();
    assertFalse(oracleDialect.supportsDataType(booleanDataType));
    assertTrue(oracleDialect.supportsDataType(integerDataType));
    final SqlDialect postgresqlDialect = DatabaseProduct.POSTGRESQL.getDialect();
    assertTrue(postgresqlDialect.supportsDataType(booleanDataType));
    assertTrue(postgresqlDialect.supportsDataType(integerDataType));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4150">[CALCITE-4150]
   * JDBC adapter throws UnsupportedOperationException when generating SQL
   * for untyped NULL literal</a>. */
  @Test void testSelectRawNull() {
    final String query = "SELECT NULL FROM \"product\"";
    final String expected = "SELECT NULL\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testSelectRawNullWithAlias() {
    final String query = "SELECT NULL AS DUMMY FROM \"product\"";
    final String expected = "SELECT NULL AS \"DUMMY\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);
  }

  @Test void testSelectNullWithCast() {
    final String query = "SELECT CAST(NULL AS INT)";
    final String expected = "SELECT *\n"
        + "FROM (VALUES (NULL)) AS \"t\" (\"EXPR$0\")";
    sql(query).ok(expected);
    // validate
    sql(expected).exec();
  }

  @Test void testSelectNullWithCount() {
    final String query = "SELECT COUNT(CAST(NULL AS INT))";
    final String expected = "SELECT COUNT(\"$f0\")\n"
        + "FROM (VALUES (NULL)) AS \"t\" (\"$f0\")";
    sql(query).ok(expected);
    // validate
    sql(expected).exec();
  }

  @Test void testSelectNullWithGroupByNull() {
    final String query = "SELECT COUNT(CAST(NULL AS INT))\n"
        + "FROM (VALUES  (0))AS \"t\"\n"
        + "GROUP BY CAST(NULL AS VARCHAR CHARACTER SET \"ISO-8859-1\")";
    final String expected = "SELECT COUNT(\"$f1\")\n"
        + "FROM (VALUES (NULL, NULL)) AS \"t\" (\"$f0\", \"$f1\")\n"
        + "GROUP BY \"$f0\"";
    sql(query).ok(expected);
    // validate
    sql(expected).exec();
  }

  @Test void testSelectNullWithGroupByVar() {
    final String query = "SELECT COUNT(CAST(NULL AS INT))\n"
        + "FROM \"account\" AS \"t\"\n"
        + "GROUP BY \"account_type\"";
    final String expected = "SELECT COUNT(CAST(NULL AS INTEGER))\n"
        + "FROM \"foodmart\".\"account\"\n"
        + "GROUP BY \"account_type\"";
    sql(query).ok(expected);
    // validate
    sql(expected).exec();
  }

  @Test void testSelectNullWithInsert() {
    final String query = "insert into\n"
        + "\"account\"(\"account_id\",\"account_parent\",\"account_type\",\"account_rollup\")\n"
        + "select 1, cast(NULL AS INT), cast(123 as varchar), cast(123 as varchar)";
    final String expected = "INSERT INTO \"foodmart\".\"account\" ("
        + "\"account_id\", \"account_parent\", \"account_description\", "
        + "\"account_type\", \"account_rollup\", \"Custom_Members\")\n"
        + "SELECT \"EXPR$0\" AS \"account_id\","
        + " \"EXPR$1\" AS \"account_parent\","
        + " CAST(NULL AS VARCHAR(30) CHARACTER SET \"ISO-8859-1\") "
        + "AS \"account_description\","
        + " \"EXPR$2\" AS \"account_type\","
        + " \"EXPR$3\" AS \"account_rollup\","
        + " CAST(NULL AS VARCHAR(255) CHARACTER SET \"ISO-8859-1\") "
        + "AS \"Custom_Members\"\n"
        + "FROM (VALUES (1, NULL, '123', '123')) "
        + "AS \"t\" (\"EXPR$0\", \"EXPR$1\", \"EXPR$2\", \"EXPR$3\")";
    sql(query).ok(expected);
    // validate
    sql(expected).exec();
  }

  @Test void testSelectNullWithInsertFromJoin() {
    final String query = "insert into\n"
        + "\"account\"(\"account_id\",\"account_parent\",\n"
        + "\"account_type\",\"account_rollup\")\n"
        + "select \"product\".\"product_id\",\n"
        + "cast(NULL AS INT),\n"
        + "cast(\"product\".\"product_id\" as varchar),\n"
        + "cast(\"sales_fact_1997\".\"store_id\" as varchar)\n"
        + "from \"product\"\n"
        + "inner join \"sales_fact_1997\"\n"
        + "on \"product\".\"product_id\" = \"sales_fact_1997\".\"product_id\"";
    final String expected = "INSERT INTO \"foodmart\".\"account\" "
        + "(\"account_id\", \"account_parent\", \"account_description\", "
        + "\"account_type\", \"account_rollup\", \"Custom_Members\")\n"
        + "SELECT \"product\".\"product_id\" AS \"account_id\", "
        + "CAST(NULL AS INTEGER) AS \"account_parent\", CAST(NULL AS VARCHAR"
        + "(30) CHARACTER SET \"ISO-8859-1\") AS \"account_description\", "
        + "CAST(\"product\".\"product_id\" AS VARCHAR CHARACTER SET "
        + "\"ISO-8859-1\") AS \"account_type\", "
        + "CAST(\"sales_fact_1997\".\"store_id\" AS VARCHAR CHARACTER SET \"ISO-8859-1\") AS "
        + "\"account_rollup\", "
        + "CAST(NULL AS VARCHAR(255) CHARACTER SET \"ISO-8859-1\") AS \"Custom_Members\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "INNER JOIN \"foodmart\".\"sales_fact_1997\" "
        + "ON \"product\".\"product_id\" = \"sales_fact_1997\".\"product_id\"";
    sql(query).ok(expected);
    // validate
    sql(expected).exec();
  }

  @Test void testCastDecimalOverflow() {
    final String query =
        "SELECT CAST('11111111111111111111111111111111.111111' AS DECIMAL(38,6)) AS \"num\" from \"product\"";
    final String expected =
        "SELECT CAST('11111111111111111111111111111111.111111' AS DECIMAL(19, 6)) AS \"num\"\n"
            + "FROM \"foodmart\".\"product\"";
    sql(query).ok(expected);

    final String query2 =
        "SELECT CAST(1111111 AS DECIMAL(5,2)) AS \"num\" from \"product\"";
    final String expected2 = "SELECT CAST(1111111 AS DECIMAL(5, 2)) AS \"num\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(query2).ok(expected2);
  }

  @Test void testCastInStringIntegerComparison() {
    final String query = "select \"employee_id\" "
        + "from \"foodmart\".\"employee\" "
        + "where 10 = cast('10' as int) and \"birth_date\" = cast('1914-02-02' as date) or "
        + "\"hire_date\" = cast('1996-01-01 '||'00:00:00' as timestamp)";
    final String expected = "SELECT \"employee_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE 10 = '10' AND \"birth_date\" = '1914-02-02' OR \"hire_date\" = '1996-01-01 ' || "
        + "'00:00:00'";
    final String expectedBiqquery = "SELECT employee_id\n"
        + "FROM foodmart.employee\n"
        + "WHERE 10 = CAST('10' AS INT64) AND birth_date = '1914-02-02' OR hire_date = "
        + "CAST('1996-01-01 ' || '00:00:00' AS TIMESTAMP)";
    sql(query)
        .ok(expected)
        .withBigQuery().ok(expectedBiqquery);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6756">[CALCITE-6756]
   * Preserving CAST of STRING operand in binary comparison for PostgreSQL</a>. */
  @Test void testImplicitTypeCoercionPostgreSQL() {
    final String query = "select \"employee_id\" "
        + "from \"foodmart\".\"employee\" "
        + "where 10 = cast(\"full_name\" as int) and "
        + "  \"first_name\" > cast(10 as varchar) and "
        + "\"birth_date\" = cast('1914-02-02' as date) or "
        + "\"hire_date\" = cast('1996-01-01 '||'00:00:00' as timestamp) or "
        + "\"hire_date\" = '1996-01-01 00:00:00' or "
        + "cast(\"full_name\" as timestamp) = \"hire_date\" or "
        + "cast('10' as varchar) = 1";
    final String expectedPostgresql = "SELECT \"employee_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE 10 = CAST(\"full_name\" AS INTEGER) AND "
        + "\"first_name\" > CAST(10 AS VARCHAR) AND "
        + "\"birth_date\" = '1914-02-02' OR "
        + "\"hire_date\" = CAST('1996-01-01 ' || '00:00:00' AS TIMESTAMP(0)) OR "
        + "\"hire_date\" = '1996-01-01 00:00:00' OR "
        + "CAST(\"full_name\" AS TIMESTAMP(0)) = \"hire_date\" OR "
        + "CAST('10' AS INTEGER) = 1";
    sql(query)
        .withPostgresql().ok(expectedPostgresql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6149">[CALCITE-6149]
   * Unparse for CAST Nullable with ClickHouseSqlDialect</a>. */
  @Test void testCastToNullableInClickhouse() {
    final String query = ""
        + "SELECT CASE WHEN \"product_id\" IS NULL "
        + "THEN CAST(\"product_id\" AS TINYINT) END, CAST(\"product_id\" AS TINYINT)\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSql = ""
        + "SELECT CAST(NULL AS `Nullable(Int8)`), CAST(`product_id` AS `Int8`)\n"
        + "FROM `foodmart`.`product`";

    sql(query).withClickHouse().ok(expectedSql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6762">[CALCITE-6762]
   * Preserving the CAST conversion for operands in Presto</a>. */
  @Test void testImplicitTypeCoercion() {
    final String query = "select \"employee_id\" "
        + "from \"foodmart\".\"employee\" "
        + "where 10 = cast('10' as int) and \"birth_date\" = cast('1914-02-02' as date) or "
        + "\"hire_date\" = cast('1996-01-01 '||'00:00:00' as timestamp)";
    final String expected = "SELECT \"employee_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE 10 = '10' AND \"birth_date\" = '1914-02-02' OR \"hire_date\" = '1996-01-01 ' || "
        + "'00:00:00'";
    final String expectedPresto = "SELECT \"employee_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE 10 = CAST('10' AS INTEGER) AND \"birth_date\" = CAST('1914-02-02' AS DATE) OR "
        + "\"hire_date\" = CAST('1996-01-01 ' || '00:00:00' AS TIMESTAMP)";
    final String expectedTrino  = expectedPresto;
    sql(query)
        .ok(expected)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino);
  }

  @Test void testDialectQuoteStringLiteral() {
    dialects().forEach((dialect, databaseProduct) -> {
      assertThat(dialect.quoteStringLiteral(""), is("''"));
      assertThat(dialect.quoteStringLiteral("can't run"),
          databaseProduct == DatabaseProduct.BIG_QUERY
              ? is("'can\\'t run'")
              : is("'can''t run'"));

      assertThat(dialect.unquoteStringLiteral("''"), is(""));
      if (databaseProduct == DatabaseProduct.BIG_QUERY) {
        assertThat(dialect.unquoteStringLiteral("'can\\'t run'"),
            is("can't run"));
      } else {
        assertThat(dialect.unquoteStringLiteral("'can't run'"),
            is("can't run"));
      }
    });
  }

  /** Dialects whose backend treats {@code \} as an in-string escape
   * character must double it in
   * {@link SqlDialect#quoteStringLiteral(StringBuilder, String, String)},
   * so that a value ending in a backslash cannot terminate the emitted
   * literal early. */
  @Test void testDialectQuoteStringLiteralWithBackslash() {
    dialects().forEach((dialect, databaseProduct) -> {
      final boolean escapesBackslash =
          databaseProduct == DatabaseProduct.BIG_QUERY
              || databaseProduct == DatabaseProduct.MYSQL
              || databaseProduct == DatabaseProduct.STARROCKS
              || databaseProduct == DatabaseProduct.DORIS
              || databaseProduct == DatabaseProduct.HIVE
              || databaseProduct == DatabaseProduct.SPARK
              || databaseProduct == DatabaseProduct.SNOWFLAKE
              || databaseProduct == DatabaseProduct.FIREBOLT
              || databaseProduct == DatabaseProduct.CLICKHOUSE
              || databaseProduct == DatabaseProduct.NETEZZA
              || databaseProduct == DatabaseProduct.INFOBRIGHT;

      // Trailing backslash
      assertThat(dialect.quoteStringLiteral("x\\"),
          escapesBackslash ? is("'x\\\\'") : is("'x\\'"));

      // Leading backslash
      assertThat(dialect.quoteStringLiteral("\\x"),
          escapesBackslash ? is("'\\\\x'") : is("'\\x'"));

      // Backslash followed by content
      assertThat(dialect.quoteStringLiteral("x\\y"),
          escapesBackslash ? is("'x\\\\y'") : is("'x\\y'"));

      // Two consecutive backslashes must both be doubled
      assertThat(dialect.quoteStringLiteral("x\\\\"),
          escapesBackslash ? is("'x\\\\\\\\'") : is("'x\\\\'"));
    });
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7921">[CALCITE-7921]
   * BigQuery string literals should decode backslash escape sequences</a>.
   *
   * <p>A BigQuery quoted literal cannot contain a line break, and the literal
   * that is generated must have the original value when it is parsed. */
  @Test void testBigQueryStringLiteralRoundTrip() throws SqlParseException {
    final SqlDialect dialect = DatabaseProduct.BIG_QUERY.getDialect();
    assertThat(dialect.quoteStringLiteral("a\nb\r\n"), is("'a\\nb\\r\\n'"));
    assertThat(dialect.quoteStringLiteral("a\\n"), is("'a\\\\n'"));
    final SqlParser.Config config =
        SqlParser.config().withLex(Lex.BIG_QUERY);
    for (String value
        : new String[] {"a\nb\r\n", "a\\nb", "\\", "\\'\"`", "\t\u0007\u00e9"}) {
      final String sql = dialect.quoteStringLiteral(value);
      final SqlNode node = SqlParser.create(sql, config).parseExpression();
      assertThat(((SqlLiteral) node).getValueAs(String.class), is(value));
      assertThat(node.toSqlString(dialect).getSql(), is(sql));
    }
  }

  /** BigQuery applies the same backslash escape sequences inside
   * back-tick-quoted identifiers as inside string literals, so
   * {@link SqlDialect#quoteIdentifier(StringBuilder, String)} must double it. */
  @Test void testBigQueryQuoteIdentifierWithBackslash() {
    final SqlDialect dialect = DatabaseProduct.BIG_QUERY.getDialect();
    assertThat(dialect.quoteIdentifier("x\\"), is("`x\\\\`"));
    assertThat(dialect.quoteIdentifier("\\x"), is("`\\\\x`"));
    assertThat(dialect.quoteIdentifier("x\\y"), is("`x\\\\y`"));
    assertThat(dialect.quoteIdentifier("x\\\\"), is("`x\\\\\\\\`"));
    // A back-tick is still escaped as \` after backslashes are doubled
    assertThat(dialect.quoteIdentifier("x`y"), is("`x\\`y`"));
    assertThat(dialect.quoteIdentifier("x\\`y"), is("`x\\\\\\`y`"));
  }

  @Test void testSelectCountStar() {
    final String query = "select count(*) from \"product\"";
    final String expected = "SELECT COUNT(*)\n"
            + "FROM \"foodmart\".\"product\"";
    Sql sql = sql(query);
    sql.ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6943">[CALCITE-6943]
   * Calcite JDBC adapter for Hive should translate APPROX_COUNT_DISTINCT to COUNT DISTINCT</a>.*/
  @Test void testSelectApproxCountDistinct() {
    final String query = "select approx_count_distinct(\"product_id\") from \"product\"";
    final String expectedExact = "SELECT COUNT(DISTINCT \"product_id\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedApprox = "SELECT APPROX_COUNT_DISTINCT(`product_id`)\n"
        + "FROM `foodmart`.`product`";
    final String expectedBigQuery = "SELECT APPROX_COUNT_DISTINCT(product_id)\n"
        + "FROM foodmart.product";
    final String expectedApproxQuota = "SELECT APPROX_COUNT_DISTINCT(\"product_id\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedPrestoSql = "SELECT APPROX_DISTINCT(\"product_id\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedTrino = expectedPrestoSql;
    final String expectedStarRocksSql = expectedApprox;
    final String expectedMssql = "SELECT APPROX_COUNT_DISTINCT([product_id])\n"
        + "FROM [foodmart].[product]";
    final String expectedPhoenix = expectedApproxQuota;
    final String expectedClickhouse = "SELECT UNIQ(`product_id`)\n"
        + "FROM `foodmart`.`product`";
    final String expectedHive = "SELECT COUNT(DISTINCT `product_id`)\nFROM `foodmart`.`product`";
    final String expectedDuckDB = "SELECT APPROX_COUNT_DISTINCT(\"product_id\")\n"
        + "FROM \"foodmart\".\"product\"";

    sql(query).ok(expectedExact)
        .withHive().ok(expectedHive)
        .withSpark().ok(expectedApprox)
        .withBigQuery().ok(expectedBigQuery)
        .withOracle().ok(expectedApproxQuota)
        .withSnowflake().ok(expectedApproxQuota)
        .withPresto().ok(expectedPrestoSql)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocksSql)
        .withMssql().ok(expectedMssql)
        .withPhoenix().ok(expectedPhoenix)
        .withClickHouse().ok(expectedClickhouse)
        .withDuckDB().ok(expectedDuckDB);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8068">[CALCITE-8068]
   * RelToSqlConverter should emit WITHIN GROUP before FILTER</a>. Tests that
   * {@code APPROX_COUNT_DISTINCT} preserves its {@code FILTER} clause across
   * dialects. */
  @Test void testSelectApproxCountDistinctFilter() throws Exception {
    final String query = "select approx_count_distinct(\"product_id\") "
        + "filter (where \"low_fat\") from \"product\"";
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (returns 5 vs. 12 unfiltered on a 14-row sample table).
    final String expectedExact = "SELECT COUNT(DISTINCT \"product_id\") "
        + "FILTER (WHERE \"low_fat\" IS TRUE)\n"
        + "FROM \"foodmart\".\"product\"";
    // Verified verbatim on DuckDB 1.5.6 (returns 5 matching the original query
    // on a 14-row sample table with 5 filtered and 12 total distinct IDs,
    // while the old unfiltered query returned 13).
    final String expectedDuckDb = "SELECT APPROX_COUNT_DISTINCT(\"product_id\") "
        + "FILTER (WHERE \"low_fat\" IS TRUE)\n"
        + "FROM \"foodmart\".\"product\"";
    // Presto, Trino, Spark SQL, and BigQuery were not executed locally. Their
    // syntax was checked against upstream grammars and documentation.
    final String expectedPresto = "SELECT APPROX_DISTINCT(\"product_id\") "
        + "FILTER (WHERE \"low_fat\" IS NOT NULL AND \"low_fat\")\n"
        + "FROM \"foodmart\".\"product\"";
    final String expectedSpark = "SELECT APPROX_COUNT_DISTINCT(`product_id`) "
        + "FILTER (WHERE `low_fat` IS TRUE)\n"
        + "FROM `foodmart`.`product`";
    final String expectedBigQuery = "SELECT APPROX_COUNT_DISTINCT("
        + "CASE WHEN low_fat IS TRUE THEN product_id ELSE NULL END)\n"
        + "FROM foodmart.product";
    sql(query).ok(expectedExact)
        .withDuckDB().ok(expectedDuckDb)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedPresto)
        .withSpark().ok(expectedSpark)
        .withBigQuery().ok(expectedBigQuery);
    sql(expectedExact).ok(expectedExact);
    sql(expectedDuckDb)
        .parserConfig(
            DuckDBSqlDialect.DEFAULT.configureParser(SqlParser.config()))
        .withDuckDB()
        .ok(expectedDuckDb);
    // Calcite has no APPROX_DISTINCT operator, so check parsing only.
    assertThat(
        SqlParser.create(expectedPresto,
            PrestoSqlDialect.DEFAULT.configureParser(SqlParser.config()))
            .parseQuery(),
        notNullValue());
    sql(expectedSpark)
        .parserConfig(
            SparkSqlDialect.DEFAULT.configureParser(SqlParser.config()))
        .withSpark()
        .ok(expectedSpark);
    // Re-converting simplifies CASE WHEN low_fat IS TRUE to CASE WHEN low_fat.
    sql(expectedBigQuery)
        .parserConfig(
            BigQuerySqlDialect.DEFAULT.configureParser(SqlParser.config()))
        .withBigQuery()
        .ok("SELECT APPROX_COUNT_DISTINCT("
            + "CASE WHEN low_fat THEN product_id ELSE NULL END)\n"
            + "FROM foodmart.product");
  }

  @Test void testRowValueExpression() {
    String sql = "insert into \"DEPT\"\n"
        + "values ROW(1,'Fred', 'San Francisco'),\n"
        + "  ROW(2, 'Eric', 'Washington')";
    final String expectedDefault = "INSERT INTO \"SCOTT\".\"DEPT\""
        + " (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "VALUES (1, 'Fred', 'San Francisco'),\n"
        + "(2, 'Eric', 'Washington')";
    final String expectedDefaultX = "INSERT INTO \"SCOTT\".\"DEPT\""
        + " (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT 1, 'Fred', 'San Francisco'\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")\n"
        + "UNION ALL\n"
        + "SELECT 2, 'Eric', 'Washington'\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedHive = "INSERT INTO `SCOTT`.`DEPT` (`DEPTNO`, `DNAME`, `LOC`)\n"
        + "VALUES (1, 'Fred', 'San Francisco'),\n"
        + "(2, 'Eric', 'Washington')";
    final String expectedHiveX = "INSERT INTO `SCOTT`.`DEPT` (`DEPTNO`, `DNAME`, `LOC`)\n"
        + "SELECT 1, 'Fred', 'San Francisco'\n"
        + "UNION ALL\n"
        + "SELECT 2, 'Eric', 'Washington'";
    final String expectedMysql = "INSERT INTO `SCOTT`.`DEPT`"
        + " (`DEPTNO`, `DNAME`, `LOC`)\n"
        + "VALUES (1, 'Fred', 'San Francisco'),\n"
        + "(2, 'Eric', 'Washington')";
    final String expectedMysqlX = "INSERT INTO `SCOTT`.`DEPT`"
        + " (`DEPTNO`, `DNAME`, `LOC`)\n"
        + "SELECT 1, 'Fred', 'San Francisco'\n"
        + "UNION ALL\n"
        + "SELECT 2, 'Eric', 'Washington'";
    final String expectedOracle = "INSERT INTO \"SCOTT\".\"DEPT\""
        + " (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "VALUES (1, 'Fred', 'San Francisco'),\n"
        + "(2, 'Eric', 'Washington')";
    final String expectedOracleX = "INSERT INTO \"SCOTT\".\"DEPT\""
        + " (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT 1, 'Fred', 'San Francisco'\n"
        + "FROM \"DUAL\"\n"
        + "UNION ALL\n"
        + "SELECT 2, 'Eric', 'Washington'\n"
        + "FROM \"DUAL\"";
    final String expectedMssql = "INSERT INTO [SCOTT].[DEPT]"
        + " ([DEPTNO], [DNAME], [LOC])\n"
        + "VALUES (1, 'Fred', 'San Francisco'),\n"
        + "(2, 'Eric', 'Washington')";
    final String expectedMssqlX = "INSERT INTO [SCOTT].[DEPT]"
        + " ([DEPTNO], [DNAME], [LOC])\n"
        + "SELECT 1, 'Fred', 'San Francisco'\n"
        + "FROM (VALUES (0)) AS [t] ([ZERO])\n"
        + "UNION ALL\n"
        + "SELECT 2, 'Eric', 'Washington'\n"
        + "FROM (VALUES (0)) AS [t] ([ZERO])";
    final String expectedCalcite = "INSERT INTO \"SCOTT\".\"DEPT\""
        + " (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "VALUES (1, 'Fred', 'San Francisco'),\n"
        + "(2, 'Eric', 'Washington')";
    final String expectedCalciteX = "INSERT INTO \"SCOTT\".\"DEPT\""
        + " (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT 1, 'Fred', 'San Francisco'\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")\n"
        + "UNION ALL\n"
        + "SELECT 2, 'Eric', 'Washington'\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expectedDefault)
        .withHive().ok(expectedHive)
        .withMysql().ok(expectedMysql)
        .withOracle().ok(expectedOracle)
        .withMssql().ok(expectedMssql)
        .withCalcite().ok(expectedCalcite)
        .withConfig(c ->
            c.withRelBuilderConfigTransform(b ->
                b.withSimplifyValues(false)))
        .withCalcite().ok(expectedDefaultX)
        .withHive().ok(expectedHiveX)
        .withMysql().ok(expectedMysqlX)
        .withOracle().ok(expectedOracleX)
        .withMssql().ok(expectedMssqlX)
        .withCalcite().ok(expectedCalciteX);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5723">[CALCITE-5723]
   * Oracle dialect generates SQL that cannot be recognized by lower version
   * Oracle Server(<12) when unparsing OffsetFetch</a>. */
  @Test void testFetchOffsetOracle() {
    String query = "SELECT \"department_id\" FROM \"employee\" LIMIT 2 OFFSET 1";
    String expected = "SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "OFFSET 1 ROWS\n"
        + "FETCH NEXT 2 ROWS ONLY";
    sql(query)
        .withOracle().ok(expected)
        .withOracle(19).ok(expected)
        .withOracle(11).throws_("Lower Oracle version(<12) doesn't support offset/fetch syntax!");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6482">[CALCITE-6482]
   * Oracle dialect convert boolean literal when version < 23</a>. */
  @Test void testBoolLiteralOracle() {
    String query = "SELECT \"e1\".\"department_id\" "
        + "FROM \"employee\" \"e1\""
        + "LEFT JOIN \"employee\" \"e2\""
        + "ON TRUE";
    String expectedVersionLow = "SELECT \"employee\".\"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "LEFT JOIN \"foodmart\".\"employee\" \"employee0\" "
        + "ON (1 = 1)";
    String expectedVersionHigh = "SELECT \"employee\".\"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "LEFT JOIN \"foodmart\".\"employee\" \"employee0\" "
        + "ON TRUE";
    sql(query)
        .withOracle(23).ok(expectedVersionHigh)
        .withOracle(11).ok(expectedVersionLow);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6847">[CALCITE-6847]
   * ClickHouse doesn't support TRUE/FALSE keywords in its Join predicate</a>. */
  @Test void testJoinBoolLiteral() {
    final String queryTrue = "SELECT \"hire_date\", \"department_description\" FROM \"employee\" "
        + "LEFT JOIN \"department\" ON TRUE";
    final String queryFalse = "SELECT \"hire_date\", \"department_description\" FROM \"employee\" "
        + "LEFT JOIN \"department\" ON False";

    final String queryTrue1 = "SELECT \"hire_date\", \"department_description\" FROM \"employee\" "
        + "LEFT JOIN \"department\" ON 1 = 1";
    final String queryFalse1 = "SELECT \"hire_date\", \"department_description\" FROM \"employee\" "
        + "LEFT JOIN \"department\" ON 1 = 0";

    final String queryTrue2 = "select true from \"employee\"";
    final String queryFalse2 = "select false from \"employee\"";

    // mssql test
    final String mssqlExpected1 = "SELECT [employee].[hire_date],"
        + " [department].[department_description]\nFROM [foodmart].[employee]\nLEFT JOIN"
        + " [foodmart].[department] ON (1 = 1)";
    sql(queryTrue)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected1);
    sql(queryTrue1)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected1);


    final String mssqlExpected2 = "SELECT [employee].[hire_date],"
        + " [department].[department_description]\nFROM [foodmart].[employee]\nLEFT JOIN"
        + " [foodmart].[department] ON (1 = 0)";
    sql(queryFalse)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected2);
    sql(queryFalse1)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected2);

    // clickhouse test
    final String clickhouseExpected1 = "SELECT `employee`.`hire_date`,"
        + " `department`.`department_description`\nFROM `foodmart`"
        + ".`employee`\nLEFT JOIN"
        + " `foodmart`.`department` ON (1 = 1)";
    sql(queryTrue)
        .dialect(ClickHouseSqlDialect.DEFAULT).ok(clickhouseExpected1);
    sql(queryTrue1)
        .dialect(ClickHouseSqlDialect.DEFAULT).ok(clickhouseExpected1);

    final String clickhouseExpected2 = "SELECT `employee`.`hire_date`,"
        + " `department`.`department_description`\nFROM `foodmart`"
        + ".`employee`\nLEFT JOIN"
        + " `foodmart`.`department` ON (1 = 0)";
    sql(queryFalse)
        .dialect(ClickHouseSqlDialect.DEFAULT).ok(clickhouseExpected2);
    sql(queryFalse1)
        .dialect(ClickHouseSqlDialect.DEFAULT).ok(clickhouseExpected2);

    sql(queryTrue2).dialect(ClickHouseSqlDialect.DEFAULT)
        .ok("SELECT (1 = 1)\nFROM `foodmart`.`employee`");
    sql(queryFalse2).dialect(ClickHouseSqlDialect.DEFAULT)
        .ok("SELECT (1 = 0)\nFROM `foodmart`.`employee`");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6480">[CALCITE-6480]
   * OracleDialect does not support CASE WHEN returning boolean</a>. */
  @Test void testBooleanCaseWhenOracle() {
    String query0 = "SELECT \"e1\".\"department_id\" "
        + "FROM \"employee\" \"e1\""
        + "LEFT JOIN \"employee\" \"e2\""
        + "ON CASE WHEN \"e2\".\"employee_id\" = 'a' "
        + "THEN \"e1\".\"department_id\" > 10 "
        + "WHEN \"e2\".\"employee_id\" = 'b' "
        + "THEN \"e1\".\"department_id\" > 20 "
        + "ELSE \"e2\".\"employee_id\" = 'c' END";
    String expectedVersionLow0 = "SELECT \"employee\".\"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "LEFT JOIN \"foodmart\".\"employee\" \"employee0\" "
        + "ON CASE WHEN \"employee0\".\"employee_id\" = 'a' "
        + "THEN CASE WHEN \"employee\".\"department_id\" > 10 "
        + "THEN 1 ELSE 0 END WHEN \"employee0\".\"employee_id\" = 'b' "
        + "THEN CASE WHEN \"employee\".\"department_id\" > 20 "
        + "THEN 1 ELSE 0 END ELSE CASE WHEN \"employee0\".\"employee_id\" = 'c' "
        + "THEN 1 ELSE 0 END END = 1";
    String expectedVersionHigh0 = "SELECT \"employee\".\"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "LEFT JOIN \"foodmart\".\"employee\" \"employee0\" "
        + "ON CASE WHEN \"employee0\".\"employee_id\" = 'a' "
        + "THEN \"employee\".\"department_id\" > 10 "
        + "WHEN \"employee0\".\"employee_id\" = 'b' "
        + "THEN \"employee\".\"department_id\" > 20"
        + " ELSE \"employee0\".\"employee_id\" = 'c' END";

    String query1 = "SELECT \"department_id\" "
        + "FROM \"employee\""
        + "WHERE CASE \"employee_id\" "
        + "WHEN 'a' THEN \"department_id\" > 10 "
        + "WHEN 'b' THEN \"department_id\" > 20 "
        + "ELSE TRUE END";
    String expectedVersionLow1 = "SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE CASE WHEN \"employee_id\" = 'a' THEN CASE WHEN \"department_id\" > 10 THEN 1 ELSE 0 END "
        + "WHEN \"employee_id\" = 'b' THEN CASE WHEN \"department_id\" > 20 THEN 1 ELSE 0 END ELSE "
        + "CASE WHEN (1 = 1) THEN 1 ELSE 0 END END = 1";
    String expectedVersionHigh1 = "SELECT \"department_id\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE CASE WHEN \"employee_id\" = 'a' THEN \"department_id\" > 10 "
        + "WHEN \"employee_id\" = 'b' THEN \"department_id\" > 20 "
        + "ELSE TRUE END";

    sql(query0)
        .withOracle(23).ok(expectedVersionHigh0)
        .withOracle(11).ok(expectedVersionLow0);

    sql(query1)
        .withOracle(23).ok(expectedVersionHigh1)
        .withOracle(11).ok(expectedVersionLow1);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5583">[CALCITE-5583]
   * JDBC adapter does not generate 'SELECT *' when duplicate field names</a>. */
  @Test void testSelectStarWithJoinOn() {
    final String sql = "SELECT * FROM \"DEPT\" t1 "
        + "LEFT JOIN (SELECT * FROM (SELECT DEPTNO AS c0 FROM \"DEPT\") t "
        + "INNER JOIN (SELECT DEPTNO AS c0 FROM \"DEPT\") t0 ON t.c0 = t0.c0) t2 "
        + "ON t1.DEPTNO = t2.c0";
    final String expectedPostgres = "SELECT *\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "LEFT JOIN (SELECT \"t\".\"C0\", \"t0\".\"C0\" AS \"C00\"\n"
        + "FROM (SELECT \"DEPTNO\" AS \"C0\"\n"
        + "FROM \"SCOTT\".\"DEPT\") AS \"t\"\n"
        + "INNER JOIN (SELECT \"DEPTNO\" AS \"C0\"\n"
        + "FROM \"SCOTT\".\"DEPT\") AS \"t0\""
        + " ON \"t\".\"C0\" = \"t0\".\"C0\") AS \"t1\""
        + " ON \"DEPT\".\"DEPTNO\" = \"t1\".\"C0\"";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withPostgresql().ok(expectedPostgres);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5583">[CALCITE-5583]
   * JDBC adapter does not generate 'SELECT *' when duplicate field names</a>. */
  @Test void testSelectStarWithJoinUsing() {
    final String sql = "select * from EMP JOIN DEPT USING (DEPTNO)";
    final String expectedPostgres = ""
        + "SELECT COALESCE(\"EMP\".\"DEPTNO\", \"DEPT\".\"DEPTNO\") AS \"DEPTNO\", "
        + "\"EMP\".\"EMPNO\", \"EMP\".\"ENAME\", \"EMP\".\"JOB\", \"EMP\".\"MGR\", "
        + "\"EMP\".\"HIREDATE\", \"EMP\".\"SAL\", \"EMP\".\"COMM\", \"DEPT\".\"DNAME\", "
        + "\"DEPT\".\"LOC\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "INNER JOIN \"SCOTT\".\"DEPT\" "
        + "ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withPostgresql().ok(expectedPostgres);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5583">[CALCITE-5583]
   * JDBC adapter does not generate 'SELECT *' when duplicate field names</a>. */
  @Test void testSelectStarWithJoinNatural() {
    final String sql = "select * from EMP NATURAL JOIN DEPT";
    final String expectedPostgres = ""
        + "SELECT COALESCE(\"EMP\".\"DEPTNO\", \"DEPT\".\"DEPTNO\") AS \"DEPTNO\", "
        + "\"EMP\".\"EMPNO\", \"EMP\".\"ENAME\", \"EMP\".\"JOB\", \"EMP\".\"MGR\", "
        + "\"EMP\".\"HIREDATE\", \"EMP\".\"SAL\", \"EMP\".\"COMM\", \"DEPT\".\"DNAME\", "
        + "\"DEPT\".\"LOC\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "INNER JOIN \"SCOTT\".\"DEPT\" "
        + "ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withPostgresql().ok(expectedPostgres);
  }

  private static final SqlDialect NO_STAR_DIALECT =
      new PostgresqlSqlDialect(PostgresqlSqlDialect.DEFAULT_CONTEXT) {
        @Override public boolean supportGenerateSelectStar(RelNode relNode) {
          return false;
        }
      };

  /** Test cases for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7642">[CALCITE-7642]
   * RelToSqlConverter may generate duplicate aliases for internal derived relations
   * in case-insensitive dialects</a>. */
  @Test void testCaseInsensitiveRootAliases() {
    final SqlDialect mysqlDialect =
        new MysqlSqlDialect(
            MysqlSqlDialect.DEFAULT_CONTEXT.withCaseSensitive(false));
    relFn(b -> b.values(new String[]{"id", "ID"}, 1, 2).build())
        .dialect(mysqlDialect)
        .ok("SELECT 1 AS `id`, 2 AS `ID`");
  }

  @Test void testCaseInsensitiveDerivedValuesAliases() {
    final SqlDialect postgresqlDialect =
        new PostgresqlSqlDialect(
            PostgresqlSqlDialect.DEFAULT_CONTEXT.withCaseSensitive(false));
    relFn(b -> b.values(new String[]{"id", "ID"}, 1, 2)
        .filter(b.equals(b.field(1), b.literal(2)))
        .build())
        .dialect(postgresqlDialect)
        .ok("SELECT \"id\", \"ID0\" AS \"ID\"\n"
            + "FROM (VALUES (1, 2)) AS \"t\" (\"id\", \"ID0\")\n"
            + "WHERE \"ID0\" = 2");
  }

  @Test void testCaseInsensitiveJoinAliases() {
    final SqlDialect mysqlDialect =
        new MysqlSqlDialect(
            MysqlSqlDialect.DEFAULT_CONTEXT.withCaseSensitive(false));
    relFn(b -> {
      b.values(new String[]{"id"}, 1);
      b.values(new String[]{"ID"}, 2);
      final RelNode left = b.join(JoinRelType.INNER)
          .project(b.fields(), ImmutableList.of(), true)
          .build();
      return b.push(left)
          .values(new String[]{"x"}, 3)
          .join(JoinRelType.INNER)
          .project(ImmutableList.of(b.field(0), b.field(1)),
              ImmutableList.of(), true)
          .build();
    }).dialect(mysqlDialect).ok("SELECT `t1`.`id`, `t1`.`ID0` AS `ID`\n"
        + "FROM (SELECT `t`.`id`, `t0`.`ID` AS `ID0`\n"
        + "FROM (SELECT 1 AS `id`) AS `t`,\n"
        + "(SELECT 2 AS `ID`) AS `t0`) AS `t1`,\n"
        + "(SELECT 3 AS `x`) AS `t2`");
  }

  @Test void testCaseInsensitiveCorrelateAliases() {
    final SqlDialect postgresqlDialect =
        new PostgresqlSqlDialect(
            PostgresqlSqlDialect.DEFAULT_CONTEXT.withCaseSensitive(false));
    relFn(b -> {
      final Holder<RexCorrelVariable> v = Holder.empty();
      return b.values(new String[]{"id", "ID"}, 1, 2)
          .variable(v::set)
          .values(new String[]{"x"}, 2)
          .filter(
              b.equals(b.field("x"),
              b.getRexBuilder().makeFieldAccess(v.get(), 1)))
          .correlate(JoinRelType.INNER, v.get().id, b.field(2, 0, 1))
          .build();
    }).dialect(postgresqlDialect).ok("SELECT *\n"
        + "FROM (VALUES (1, 2)) AS \"$cor0\" (\"id\", \"ID0\"),\n"
        + "LATERAL (SELECT *\n"
        + "FROM (VALUES (2)) AS \"t0\" (\"x\")\n"
        + "WHERE \"x\" = \"$cor0\".\"ID0\") AS \"t1\"");
  }

  @Test void testCaseInsensitiveCorrelatedProjectAliases() {
    final SqlDialect postgresqlDialect =
        new PostgresqlSqlDialect(
            PostgresqlSqlDialect.DEFAULT_CONTEXT.withCaseSensitive(false));
    relFn(b -> {
      final Holder<RexCorrelVariable> v = Holder.empty();
      return b.values(new String[]{"id", "ID"}, 1, 2)
          .variable(v::set)
          .project(
              ImmutableList.of(
                  b.field(0),
                  b.scalarQuery(unused ->
                      b.values(new String[]{"x"}, 2)
                          .filter(
                              b.equals(b.field("x"),
                              b.getRexBuilder().makeFieldAccess(v.get(), 1)))
                          .project(b.field("x"))
                          .build())),
              ImmutableList.of(), false, ImmutableList.of(v.get().id))
          .build();
    }).dialect(postgresqlDialect).ok("SELECT \"id\", (SELECT *\n"
        + "FROM (VALUES (2)) AS \"t0\" (\"x\")\n"
        + "WHERE \"x\" = \"t\".\"ID0\") AS \"$f1\"\n"
        + "FROM (VALUES (1, 2)) AS \"t\" (\"id\", \"ID0\")");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Bare TableScan. */
  @Test void testNoSelectStarWithBareTableScan() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .build();
    final String expected = "SELECT \"EMPNO\", \"ENAME\", \"JOB\", \"MGR\","
        + " \"HIREDATE\", \"SAL\", \"COMM\", \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Filter without Project. */
  @Test void testNoSelectStarWithFilterOnly() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(
            b.equals(b.field("DEPTNO"), b.literal(10)))
        .build();
    final String expected = "SELECT \"EMPNO\", \"ENAME\", \"JOB\", \"MGR\","
        + " \"HIREDATE\", \"SAL\", \"COMM\", \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"DEPTNO\" = 10";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Sort without Project. */
  @Test void testNoSelectStarWithSortOnly() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .sort(b.field("EMPNO"))
        .build();
    final String expected = "SELECT \"EMPNO\", \"ENAME\", \"JOB\", \"MGR\","
        + " \"HIREDATE\", \"SAL\", \"COMM\", \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "ORDER BY \"EMPNO\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Aggregate without Project. */
  @Test void testNoSelectStarWithAggregateOnly() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .aggregate(b.groupKey("DEPTNO"),
            b.count(false, "CNT"))
        .build();
    final String expected = "SELECT \"DEPTNO\", COUNT(*) AS \"CNT\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Sort over Filter. */
  @Test void testNoSelectStarWithSortAndFilter() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .filter(b.equals(b.field("DEPTNO"), b.literal(10)))
        .sort(b.field("EMPNO"))
        .build();
    final String expected = "SELECT \"EMPNO\", \"ENAME\", \"JOB\", \"MGR\","
        + " \"HIREDATE\", \"SAL\", \"COMM\", \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "WHERE \"DEPTNO\" = 10\n"
        + "ORDER BY \"EMPNO\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Limit (fetch). */
  @Test void testNoSelectStarWithLimit() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .limit(0, 5)
        .build();
    final String expected = "SELECT \"EMPNO\", \"ENAME\", \"JOB\", \"MGR\","
        + " \"HIREDATE\", \"SAL\", \"COMM\", \"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "FETCH NEXT 5 ROWS ONLY";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Sort over Union. */
  @Test void testNoSelectStarWithUnion() {
    final Function<RelBuilder, RelNode> relFn = b -> {
      b.scan("EMP").project(b.field("EMPNO"), b.field("ENAME"));
      b.scan("EMP").project(b.field("EMPNO"), b.field("ENAME"));
      return b.union(true).sort(b.field("EMPNO")).build();
    };
    final String expected = "SELECT \"EMPNO\", \"ENAME\"\n"
        + "FROM (SELECT \"EMPNO\", \"ENAME\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "UNION ALL\n"
        + "SELECT \"EMPNO\", \"ENAME\"\n"
        + "FROM \"scott\".\"EMP\") AS \"t\"\n"
        + "ORDER BY \"EMPNO\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Join. */
  @Test void testNoSelectStarWithJoin() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .scan("DEPT")
        .join(JoinRelType.INNER,
            b.equals(b.field(2, 0, "DEPTNO"),
                b.field(2, 1, "DEPTNO")))
        .build();
    // The join has two columns named DEPTNO; the second is aliased to its
    // unique row-type field name (DEPTNO0) so the result never exposes two
    // identically named columns (CALCITE-7663).
    final String expected = "SELECT"
        + " \"EMP\".\"EMPNO\", \"EMP\".\"ENAME\", \"EMP\".\"JOB\","
        + " \"EMP\".\"MGR\", \"EMP\".\"HIREDATE\", \"EMP\".\"SAL\","
        + " \"EMP\".\"COMM\", \"EMP\".\"DEPTNO\","
        + " \"DEPT\".\"DEPTNO\" AS \"DEPTNO0\","
        + " \"DEPT\".\"DNAME\", \"DEPT\".\"LOC\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\""
        + " ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7663">[CALCITE-7663]</a>.
   * A join with duplicate field names (two DEPTNO) wrapped by a FETCH becomes a
   * sub-query; when it is joined again, the sub-query must not expose two
   * columns with the same name, otherwise the outer references to them are
   * ambiguous (e.g. PostgreSQL: {@code column reference "deptno" is ambiguous}).
   * Each expanded column is aliased to its unique row-type field name. */
  @Test void testNoSelectStarJoinWithDuplicateNamesAndFetchIsNotAmbiguous() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .scan("DEPT")
        .join(JoinRelType.INNER,
            b.equals(b.field(2, 0, "DEPTNO"), b.field(2, 1, "DEPTNO")))
        .limit(0, 10)
        .scan("DEPT")
        .join(JoinRelType.INNER,
            b.equals(b.field(2, 0, "EMPNO"), b.field(2, 1, "DEPTNO")))
        .limit(0, 5)
        .build();
    final String expected = "SELECT \"t\".\"EMPNO\", \"t\".\"ENAME\","
        + " \"t\".\"JOB\", \"t\".\"MGR\", \"t\".\"HIREDATE\", \"t\".\"SAL\","
        + " \"t\".\"COMM\", \"t\".\"DEPTNO\", \"t\".\"DEPTNO0\","
        + " \"t\".\"DNAME\", \"t\".\"LOC\","
        + " \"DEPT0\".\"DEPTNO\" AS \"DEPTNO1\","
        + " \"DEPT0\".\"DNAME\" AS \"DNAME0\", \"DEPT0\".\"LOC\" AS \"LOC0\"\n"
        + "FROM (SELECT \"EMP\".\"EMPNO\", \"EMP\".\"ENAME\", \"EMP\".\"JOB\","
        + " \"EMP\".\"MGR\", \"EMP\".\"HIREDATE\", \"EMP\".\"SAL\","
        + " \"EMP\".\"COMM\", \"EMP\".\"DEPTNO\","
        + " \"DEPT\".\"DEPTNO\" AS \"DEPTNO0\", \"DEPT\".\"DNAME\", \"DEPT\".\"LOC\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"\n"
        + "FETCH NEXT 10 ROWS ONLY) AS \"t\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" AS \"DEPT0\""
        + " ON \"t\".\"EMPNO\" = \"DEPT0\".\"DEPTNO\"\n"
        + "FETCH NEXT 5 ROWS ONLY";
    relFn(relFn).withPostgresql().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7483">[CALCITE-7483]
   * RelToSqlConverter generates SELECT * despite supportGenerateSelectStar</a>.
   * Project (regression test for the original visit(Project) path). */
  @Test void testNoSelectStarWithProject() {
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("EMP")
        .project(b.field("EMPNO"), b.field("ENAME"))
        .build();
    final String expected = "SELECT \"EMPNO\", \"ENAME\"\n"
        + "FROM \"scott\".\"EMP\"";
    relFn(relFn).dialect(NO_STAR_DIALECT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5265">[CALCITE-5265]
   * JDBC adapter sometimes adds unnecessary parentheses around SELECT in INSERT</a>. */
  @Test void testInsertSelect() {
    final String sql = "insert into \"DEPT\" select * from \"DEPT\"";
    final String expected = ""
        + "INSERT INTO \"SCOTT\".\"DEPT\" (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT *\n"
        + "FROM \"SCOTT\".\"DEPT\"";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6835">[CALCITE-6835]
   * Invalid unparse for IS TRUE,IS FALSE,IS NOT TRUE and IS NOT FALSE
   * in StarRocksDialect</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6979">[CALCITE-6979]
   * Invalid unparse for IS TRUE,IS FALSE,IS NOT TRUE and IS NOT FALSE
   * in ClickHouseDialect</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7005">[CALCITE-7005]
   * Invalid unparse for IS TRUE,IS FALSE,IS NOT TRUE and IS NOT FALSE
   * in Hive/Presto Dialect</a>. */
  @Test void testIsTrue() {
    final String sql = "SELECT * FROM \"EMP\" WHERE \"COMM\" > 0 IS TRUE";
    final String expected = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00 IS TRUE";
    String expectedStarRocks = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NOT NULL AND CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedClickHouse = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NOT NULL AND CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedHive = expectedClickHouse;
    String expectedPresto = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE (CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00) IS NOT NULL AND CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected)
        .withHive().ok(expectedHive)
        .withPresto().ok(expectedPresto)
        .withStarRocks().ok(expectedStarRocks)
        .withClickHouse().ok(expectedClickHouse);

    final String sqlNoDeterministic =
        "SELECT * FROM \"EMP\" WHERE \"COMM\" > RAND_INTEGER(10) IS TRUE";
    sql(sqlNoDeterministic)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withHive()
        .throws_("Unsupported unparse: IS TRUE")
        .withPresto()
        .throws_("Unsupported unparse: IS TRUE")
        .withStarRocks()
        .throws_("Unsupported unparse: IS TRUE")
        .withClickHouse()
        .throws_("Unsupported unparse: IS TRUE");
  }

  @Test void testIsNotTrue() {
    final String sql = "SELECT * FROM \"EMP\" WHERE \"COMM\" > 0 IS NOT TRUE";
    final String expected = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00 IS NOT TRUE";
    String expectedStarRocks = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NULL OR NOT CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedClickHouse = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NULL OR NOT CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedHive = expectedClickHouse;
    String expectedPresto = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE (CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00) IS NULL OR NOT CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected)
        .withHive().ok(expectedHive)
        .withPresto().ok(expectedPresto)
        .withStarRocks().ok(expectedStarRocks)
        .withClickHouse().ok(expectedClickHouse);

    final String sqlNoDeterministic = "SELECT * \n"
        + "FROM \"EMP\" WHERE \"COMM\" > RAND_INTEGER(10) IS NOT TRUE";
    sql(sqlNoDeterministic)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withHive()
        .throws_("Unsupported unparse: IS NOT TRUE")
        .withPresto()
        .throws_("Unsupported unparse: IS NOT TRUE")
        .withStarRocks()
        .throws_("Unsupported unparse: IS NOT TRUE")
        .withClickHouse()
        .throws_("Unsupported unparse: IS NOT TRUE");
  }

  @Test void testIsFalse() {
    final String sql = "SELECT * FROM \"EMP\" WHERE \"COMM\" > 0 IS FALSE";
    final String expected = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00 IS FALSE";
    String expectedStarRocks = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NOT NULL AND NOT CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedClickHouse = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NOT NULL AND NOT CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedHive = expectedClickHouse;
    String expectedPresto = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE (CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00) IS NOT NULL AND NOT CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected)
        .withHive().ok(expectedHive)
        .withPresto().ok(expectedPresto)
        .withStarRocks().ok(expectedStarRocks)
        .withClickHouse().ok(expectedClickHouse);

    final String sqlNoDeterministic = "SELECT * \n"
        + "FROM \"EMP\" WHERE \"COMM\" > RAND_INTEGER(10) IS FALSE";
    sql(sqlNoDeterministic)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withHive()
        .throws_("Unsupported unparse: IS FALSE")
        .withPresto()
        .throws_("Unsupported unparse: IS FALSE")
        .withStarRocks()
        .throws_("Unsupported unparse: IS FALSE")
        .withClickHouse()
        .throws_("Unsupported unparse: IS FALSE");
  }

  @Test void testIsNotFalse() {
    final String sql = "SELECT * FROM \"EMP\" WHERE \"COMM\" > 0 IS NOT FALSE";
    final String expected = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00 IS NOT FALSE";
    String expectedStarRocks = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NULL OR CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedClickHouse = "SELECT *\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "WHERE CAST(`COMM` AS DECIMAL(12, 2)) > 0.00 IS NULL OR CAST(`COMM` AS DECIMAL(12, 2)) > 0.00";
    String expectedHive = expectedClickHouse;
    String expectedPresto = "SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE (CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00) IS NULL OR CAST(\"COMM\" AS DECIMAL(12, 2)) > 0.00";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected)
        .withHive().ok(expectedHive)
        .withPresto().ok(expectedPresto)
        .withStarRocks().ok(expectedStarRocks)
        .withClickHouse().ok(expectedClickHouse);

    final String sqlNoDeterministic = "SELECT * \n"
        + "FROM \"EMP\" WHERE \"COMM\" > RAND_INTEGER(10) IS NOT FALSE";
    sql(sqlNoDeterministic)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withHive()
        .throws_("Unsupported unparse: IS NOT FALSE")
        .withPresto()
        .throws_("Unsupported unparse: IS NOT FALSE")
        .withStarRocks()
        .throws_("Unsupported unparse: IS NOT FALSE")
        .withClickHouse()
        .throws_("Unsupported unparse: IS NOT FALSE");
  }

  @Test void testMerge() {
    final String sql1 = "merge into \"DEPT\" as \"t\"\n"
        + "using \"DEPT\" as \"s\"\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"DEPTNO\"\n"
        + "when matched then\n"
        + "update set \"DNAME\" = \"s\".\"DNAME\"\n"
        + "when not matched then\n"
        + "insert (DEPTNO, DNAME, LOC)\n"
        + "values (\"s\".\"DEPTNO\" + 1, lower(\"s\".\"DNAME\"), upper(\"s\".\"LOC\"))";
    final String expected1 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "USING \"SCOTT\".\"DEPT\"\n"
        + "ON \"DEPT\".\"DEPTNO\" = \"DEPT0\".\"DEPTNO\"\n"
        + "WHEN MATCHED THEN UPDATE SET \"DNAME\" = \"DEPT\".\"DNAME\"\n"
        + "WHEN NOT MATCHED THEN INSERT (\"DEPTNO\", \"DNAME\", \"LOC\") "
        + "VALUES \"DEPT\".\"DEPTNO\" + 1,\n"
        + "LOWER(\"DEPT\".\"DNAME\"),\n"
        + "UPPER(\"DEPT\".\"LOC\")";
    sql(sql1)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected1);

    // without insert columns
    final String sql2 = "merge into \"DEPT\" as \"t\"\n"
        + "using \"DEPT\" as \"s\"\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"DEPTNO\"\n"
        + "when matched then\n"
        + "update set \"DNAME\" = \"s\".\"DNAME\"\n"
        + "when not matched then insert\n"
        + "values (\"s\".\"DEPTNO\" + 1, lower(\"s\".\"DNAME\"), upper(\"s\".\"LOC\"))";
    final String expected2 = expected1;
    sql(sql2)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected2);

    // reorder insert columns
    final String sql3 = "merge into \"DEPT\" as \"t\"\n"
        + "using \"DEPT\" as \"s\"\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"DEPTNO\"\n"
        + "when matched then\n"
        + "update set \"DNAME\" = \"s\".\"DNAME\"\n"
        + "when not matched then\n"
        + "insert (DEPTNO, LOC, DNAME)\n"
        + "values (\"s\".\"DEPTNO\" + 1, lower(\"s\".\"DNAME\"), 'abc')";
    final String expected3 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "USING \"SCOTT\".\"DEPT\"\n"
        + "ON \"DEPT\".\"DEPTNO\" = \"DEPT0\".\"DEPTNO\"\n"
        + "WHEN MATCHED THEN UPDATE SET \"DNAME\" = \"DEPT\".\"DNAME\"\n"
        + "WHEN NOT MATCHED THEN INSERT (\"DEPTNO\", \"DNAME\", \"LOC\") "
        + "VALUES \"DEPT\".\"DEPTNO\" + 1,\n"
        + "'abc',\n"
        + "LOWER(\"DEPT\".\"DNAME\")";
    sql(sql3)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected3);

    // without WHEN NOT MATCHED THEN
    final String sql4 = "merge into \"DEPT\" as \"t\"\n"
        + "using \"DEPT\" as \"s\"\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"DEPTNO\"\n"
        + "when matched then\n"
        + "update set \"DNAME\" = \"s\".\"DNAME\"";
    final String expected4 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "USING \"SCOTT\".\"DEPT\"\n"
        + "ON \"DEPT\".\"DEPTNO\" = \"DEPT0\".\"DEPTNO\"\n"
        + "WHEN MATCHED THEN UPDATE SET \"DNAME\" = \"DEPT\".\"DNAME\"";
    sql(sql4)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected4);

    // without WHEN MATCHED THEN
    final String sql5 = "merge into \"DEPT\" as \"t\"\n"
        + "using \"DEPT\" as \"s\"\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"DEPTNO\"\n"
        + "when not matched then\n"
        + "insert (DEPTNO, DNAME, LOC)\n"
        + "values (\"s\".\"DEPTNO\" + 1, lower(\"s\".\"DNAME\"), upper(\"s\".\"LOC\"))";
    final String expected5 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "USING \"SCOTT\".\"DEPT\"\n"
        + "ON \"DEPT\".\"DEPTNO\" = \"DEPT0\".\"DEPTNO\"\n"
        + "WHEN NOT MATCHED THEN INSERT (\"DEPTNO\", \"DNAME\", \"LOC\") "
        + "VALUES \"DEPT\".\"DEPTNO\" + 1,\n"
        + "LOWER(\"DEPT\".\"DNAME\"),\n"
        + "UPPER(\"DEPT\".\"LOC\")";
    sql(sql5)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected5);

    // using query
    final String sql6 = "merge into \"DEPT\" as \"t\"\n"
        + "using (select * from \"DEPT\" where \"DEPTNO\" <> 5) as \"s\"\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"DEPTNO\"\n"
        + "when not matched then\n"
        + "insert (DEPTNO, DNAME, LOC)\n"
        + "values (\"s\".\"DEPTNO\" + 1, lower(\"s\".\"DNAME\"), upper(\"s\".\"LOC\"))";
    final String expected6 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "USING (SELECT *\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "WHERE CAST(\"DEPTNO\" AS INTEGER) <> 5) AS \"t0\"\n"
        + "ON \"t0\".\"DEPTNO\" = \"DEPT0\".\"DEPTNO\"\n"
        + "WHEN NOT MATCHED THEN INSERT (\"DEPTNO\", \"DNAME\", \"LOC\") "
        + "VALUES \"t0\".\"DEPTNO\" + 1,\n"
        + "LOWER(\"t0\".\"DNAME\"),\n"
        + "UPPER(\"t0\".\"LOC\")";
    sql(sql6)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected6);

    final String sql7 = "merge into \"DEPT\" as \"t\"\n"
        + "using (select * from (values (1, 'name', 'loc'))) as \"s\"(\"a\", \"b\", \"c\")\n"
        + "on \"t\".\"DEPTNO\" = \"s\".\"a\"\n"
        + "when matched then\n"
        + "update set \"DNAME\" = 'abc'"
        + "when not matched then\n"
        + "insert (DEPTNO, DNAME, LOC)\n"
        + "values (\"s\".\"a\" + 1, lower(\"s\".\"b\"), upper(\"s\".\"c\"))";
    final String expected7 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"t1\"\n"
        + "USING (SELECT *\n"
        + "FROM (VALUES (1, 'name', 'loc')) "
        + "AS \"t\" (\"EXPR$0\", \"EXPR$1\", \"EXPR$2\")) AS \"t0\"\n"
        + "ON \"t0\".\"EXPR$0\" = \"t1\".\"DEPTNO0\"\n"
        + "WHEN MATCHED THEN UPDATE SET \"DNAME\" = 'abc'\n"
        + "WHEN NOT MATCHED THEN INSERT (\"DEPTNO\", \"DNAME\", \"LOC\") "
        + "VALUES \"t0\".\"EXPR$0\" + 1,\n"
        + "CAST(LOWER(\"t0\".\"EXPR$1\") AS VARCHAR(14) CHARACTER SET \"ISO-8859-1\"),\n"
        + "CAST(UPPER(\"t0\".\"EXPR$2\") AS VARCHAR(13) CHARACTER SET \"ISO-8859-1\")";
    sql(sql7)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected7);

    // [CALCITE-7585] SqlMerge unparse EXISTS predicates in ON clause
    // without parentheses.
    final String sql8 = "merge into \"DEPT\" as \"t\"\n"
        + "using \"DEPT\" as \"s\"\n"
        + "on exists (select 1 from \"EMP\" as \"e\" where \"e\".\"DEPTNO\" = \"s\".\"DEPTNO\")\n"
        + "when matched then\n"
        + "update set \"DNAME\" = \"s\".\"DNAME\"";
    final String expected8 = "MERGE INTO \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "USING \"SCOTT\".\"DEPT\"\n"
        + "ON EXISTS (SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE \"DEPTNO\" = \"DEPT\".\"DEPTNO\")\n"
        + "WHEN MATCHED THEN UPDATE SET \"DNAME\" = \"DEPT\".\"DNAME\"";
    sql(sql8)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected8);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3679">[CALCITE-3679]
   * Allow lambda expressions in SQL queries</a>. */
  @Test void testHigherOrderFunction() {
    final String sql1 = "select higher_order_function(1, (x, y) -> char_length(x) + 1)";
    final String expected1 = "SELECT HIGHER_ORDER_FUNCTION("
        + "1, (\"X\", \"Y\") -> CHAR_LENGTH(\"X\") + 1)\nFROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql1).ok(expected1);

    final String sql2 = "select higher_order_function2(1, () -> abs(-1))";
    final String expected2 = "SELECT HIGHER_ORDER_FUNCTION2("
        + "1, () -> ABS(-1))\nFROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql2).ok(expected2);

    final String sql3 = "select \"department_id\", "
        + "higher_order_function(1, (department_id, y) -> department_id + 1) from \"employee\"";
    final String expected3 = "SELECT \"department_id\", HIGHER_ORDER_FUNCTION(1, "
        + "(\"DEPARTMENT_ID\", \"Y\") -> CAST(\"DEPARTMENT_ID\" AS INTEGER) + 1)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(sql3).ok(expected3);

    final String sql4 = "select higher_order_function2(1, () -> cast(null as integer))";
    final String expected4 = "SELECT HIGHER_ORDER_FUNCTION2("
        + "1, () -> NULL)\nFROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql4).ok(expected4);

    final String sql5 = "select \"employee_id\", "
        + "higher_order_function("
        + "\"employee_id\", (product_id, employee_id) -> char_length(product_id) + employee_id"
        + ") from \"employee\"";
    final String expected5 = "SELECT \"employee_id\", HIGHER_ORDER_FUNCTION("
        + "\"employee_id\", (\"PRODUCT_ID\", \"EMPLOYEE_ID\") -> "
        + "CHAR_LENGTH(\"PRODUCT_ID\") + \"EMPLOYEE_ID\")\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(sql5).ok(expected5);

    final String sql6 = "select higher_order_function(1, (y, x) -> x + char_length(y) + 1)";
    final String expected6 = "SELECT HIGHER_ORDER_FUNCTION("
        + "1, (\"Y\", \"X\") -> \"X\" + CHAR_LENGTH(\"Y\") + 1)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql6).ok(expected6);
  }

  /** Test cases for <a href="https://issues.apache.org/jira/browse/CALCITE-7131">[CALCITE-7131]
   * SqlImplementor.toSql does not handle GEOMETRY literals</a>. */
  @Test void testGeometry() {
    final String sql = "SELECT ST_AsWKB('POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))')";
    final String expected = "SELECT \"ST_ASWKB\"('POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))')\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected);

    final String sql1 = "SELECT ST_MakePoint(1, 2, 3)";
    final String expected1 = "SELECT \"ST_MAKEPOINT\"(1, 2, 3)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql1)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected1);

    final String sql2 =
        "SELECT ST_MakePolygon('LINESTRING(100 250, 100 350, 200 350, 200 250, 100 250)')";
    final String expected2 =
        "SELECT \"ST_MAKEPOLYGON\"('LINESTRING (100 250, 100 350, 200 350, 200 250, 100 250)')\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql2)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected2);

    final String sql3 = "SELECT ST_MakeLine(ST_Point(1, 2), ST_Point(3, 4))";
    final String expected3 =
        "SELECT \"ST_MAKELINE\"(\"ST_POINT\"(1, 2), \"ST_POINT\"(3, 4))\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql3)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected3);

    final String sql4 = "SELECT ST_AsBinary('LINESTRING (1 2, 3 4)')";
    final String expected4 =
        "SELECT \"ST_ASBINARY\"('LINESTRING (1 2, 3 4)')\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql4)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected4);

    final String sql5 = "SELECT ST_AsEWKT(ST_PointFromText('POINT(-71.064544 42.28787)', 4326))";
    final String expected5 =
        "SELECT \"ST_ASEWKT\"(\"ST_POINTFROMTEXT\"('POINT(-71.064544 42.28787)', 4326))\n"
            + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql5)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected5);

    final String sql6 = "SELECT ST_MakePoint(NULL, 2)";
    final String expected6 = "SELECT \"ST_MAKEPOINT\"(NULL, 2)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql6)
        .withLibrary(SqlLibrary.SPATIAL)
        .ok(expected6);
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7128">[CALCITE-7128]
   * SqlImplementor.toSql does not handle UUID literals</a>. */
  @Test void testUuid() {
    final String sql = "SELECT UUID '123e4567-e89b-12d3-a456-426655440000' AS x";
    final String expected = "SELECT *\n"
        + "FROM (VALUES (UUID '123e4567-e89b-12d3-a456-426655440000')) AS \"t\" (\"X\")";
    sql(sql).ok(expected);
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7768">[CALCITE-7768]
   * SqlDialect has no way to unparse a UUID literal</a>. */
  @Test void testUuidMssql() {
    final String sql = "SELECT UUID '123e4567-e89b-12d3-a456-426655440000' AS x";
    final String expected = "SELECT *\n"
        + "FROM (VALUES ('123e4567-e89b-12d3-a456-426655440000')) AS [t] ([X])";
    sql(sql).withMssql().ok(expected);
  }

  @Test void testUpdate() {
    final String sql0 = "update \"foodmart\".\"product\"\n"
        + "set \"product_name\" = 'calcite'";
    final String expected0 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = "
        + "'calcite'";
    sql(sql0).ok(expected0);

    final String sql1 = "update \"foodmart\".\"product\"\n"
        + "set \"product_name\" = 'calcite'\n"
        + "where \"product_id\" = 1";
    final String expected1 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = "
        + "'calcite'\nWHERE \"product_id\" = 1";
    sql(sql1).ok(expected1);

    final String sql2 = "update \"foodmart\".\"product\"\n"
        + "set \"product_name\" = 'calcite', \"product_id\" = 10\n"
        + "where \"product_id\" = 1";
    final String expected2 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = 'calcite', "
        + "\"product_id\" = 10\nWHERE \"product_id\" = 1";
    sql(sql2).ok(expected2);

    final String sql3 = "update \"foodmart\".\"product\"\n"
        + "set \"product_name\" = 'calcite'\n"
        + "where exists (\n"
        + "   select 1 from \"foodmart\".\"product_class\")";
    final String expected3 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = "
        + "'calcite'\nWHERE EXISTS (SELECT *\nFROM \"foodmart\".\"product_class\")";
    sql(sql3).ok(expected3);
  }

  @Test void testDelete() {
    final String sql0 = "delete from \"foodmart\".\"product\"\n"
        + "where exists (\n"
        + "   select 1 from \"foodmart\".\"product_class\")";
    final String expected0 = "DELETE FROM \"foodmart\".\"product\"\n"
        + "WHERE EXISTS (SELECT *\nFROM \"foodmart\".\"product_class\")";
    sql(sql0).ok(expected0);

    final String sql1 = "delete from \"foodmart\".\"product\"\n"
        + "where not exists (\n"
        + "   select 1 from \"foodmart\".\"product_class\")";
    final String expected1 = "DELETE FROM \"foodmart\".\"product\"\n"
        + "WHERE NOT EXISTS (SELECT *\nFROM \"foodmart\".\"product_class\")";
    sql(sql1).ok(expected1);
  }

  /**
   * Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7220">[CALCITE-7220]
   * RelToSqlConverter throws exception for UPDATE with self-referencing column in SET</a>.
   */
  @Test void testUpdateSetWithColumnReference() {
    final String sql0 = "update \"foodmart\".\"product\" "
        + "set \"product_name\" = \"product_name\" || '_'\n"
        + "where \"product_id\" > 10";
    final String expected0 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = "
        + "\"product_name\" || '_'\nWHERE \"product_id\" > 10";
    sql(sql0).ok(expected0);

    final String sql1 = "update \"foodmart\".\"product\""
        + "set \"product_id\" = \"product_id\" + char_length(\"product_name\")"
        + "where \"product_id\" > 10";
    final String expected1 = "UPDATE \"foodmart\".\"product\" SET \"product_id\" = \"product_id\""
        + " + CHAR_LENGTH(\"product_name\")\nWHERE \"product_id\" > 10";
    sql(sql1).ok(expected1);

    final String sql2 = "update \"foodmart\".\"product\""
        + "set\n"
        + "   \"product_id\" = \"product_id\" + char_length(\"product_name\"),\n"
        + "   \"product_name\" = \"product_name\" || '_' \n"
        + "where \"product_id\" > 10";
    final String expected2 = "UPDATE \"foodmart\".\"product\" SET \"product_id\" = \"product_id\""
        + " + CHAR_LENGTH(\"product_name\"), \"product_name\" = \"product_name\" || '_'"
        + "\nWHERE \"product_id\" > 10";
    sql(sql2).ok(expected2);

    final String sql3 = "update \"foodmart\".\"product\"\n"
        + "set \"product_name\" = 'calcite'\n"
        + "where \"product_id\" in (\n"
        + "   select \"product_id\" from \"foodmart\".\"product\" where \"product_id\" < 10"
        + ")";
    final String expected3 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = "
        + "'calcite'\nWHERE \"product_id\" IN (SELECT \"product_id\"\nFROM \"foodmart\""
        + ".\"product\"\nWHERE \"product_id\" < 10)";
    sql(sql3).ok(expected3);
  }

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5122">[CALCITE-5122]
   * Update query with correlated throws AssertionError "field ordinal 0 out of range"</a>.
   */
  @Test void testUpdateWithCorrelatedInSet() {
    final String sql0 = "update \"foodmart\".\"product\" a set \"product_id\" = "
        + "(select \"product_class_id\" from \"foodmart\".\"product_class\" b "
        + "where a.\"product_class_id\" = b.\"product_class_id\")";
    final String expected0 = "UPDATE \"foodmart\".\"product\" SET \"product_id\" = (SELECT "
        + "\"product_class_id\"\nFROM \"foodmart\".\"product_class\"\nWHERE \"product\""
        + ".\"product_class_id\" = \"product_class_id\")";
    sql(sql0).ok(expected0);

    final String sql1 = "update \"foodmart\".\"product\" a set \"brand_name\" = "
        + "(select cast(\"product_category\" as varchar(60)) from \"foodmart\".\"product_class\" b "
        + "where a.\"product_class_id\" = b.\"product_class_id\")";
    final String expected1 = "UPDATE \"foodmart\".\"product\" SET \"brand_name\" = (SELECT CAST"
        + "(\"product_category\" AS VARCHAR(60) CHARACTER SET \"ISO-8859-1\")\nFROM \"foodmart\""
        + ".\"product_class\"\nWHERE \"product\".\"product_class_id\" = \"product_class_id\")";
    sql(sql1).ok(expected1);

    final String sql2 = "update \"foodmart\".\"product\"\n"
        + "set \"product_name\" = 'calcite'\n"
        + "where \"product_id\" in (\n"
        + "   select \"product_id\" from \"foodmart\".\"product\" where \"product_id\" < 10"
        + ")";
    final String expected2 = "UPDATE \"foodmart\".\"product\" SET \"product_name\" = "
        + "'calcite'\nWHERE \"product_id\" IN (SELECT \"product_id\"\nFROM \"foodmart\""
        + ".\"product\"\nWHERE \"product_id\" < 10)";
    sql(sql2).ok(expected2);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6116">[CALCITE-6116]
   * Add EXISTS function (enabled in Spark library)</a>. */
  @Test void testExistsFunctionInSpark() {
    final String sql = "select \"EXISTS\"(array[1,2,3], x -> x > 2)";
    final String expected = "SELECT EXISTS(ARRAY[1, 2, 3], \"X\" -> \"X\" > 2)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected);

    final String sql2 = "select \"EXISTS\"(array[1,2,3], (x) -> false)";
    final String expected2 = "SELECT EXISTS(ARRAY[1, 2, 3], \"X\" -> FALSE)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql2)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected2);

    // empty array
    final String sql3 = "select \"EXISTS\"(array(), (x) -> false)";
    final String expected3 = "SELECT EXISTS(ARRAY(), \"X\" -> FALSE)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql3)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected3);

    final String sql4 = "select \"EXISTS\"('string', (x) -> false)";
    final String error4 = "org.apache.calcite.runtime.CalciteContextException: "
        + "From line 1, column 8 to line 1, column 39: "
        + "Cannot apply 'EXISTS' to arguments of type "
        + "'EXISTS(<CHAR(6)>, <FUNCTION(ANY) -> BOOLEAN>)'. "
        + "Supported form(s): EXISTS(<ARRAY>, <FUNCTION(ARRAY_ELEMENT_TYPE)->BOOLEAN>)";
    sql(sql4)
        .withLibrary(SqlLibrary.SPARK)
        .throws_(error4);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7996">[CALCITE-7996]
   * Lambda parameter names leak in generated code</a>. */
  @Test void testLambdaParameterNameClash() {
    // The lambda parameter has the name of the column that the lambda body
    // reads. In the generated SQL, the parameter must have another name, else
    // the body reads the parameter instead of the column.
    final String sql = "select \"EXISTS\"(array[1, 2],\n"
        + "  \"product_id\" -> \"product_id\" > p.\"product_id\") as r\n"
        + "from \"foodmart\".\"product\" as p";
    final String expected = "SELECT EXISTS(ARRAY[1, 2], "
        + "\"product_id0\" -> \"product_id0\" > \"product_id\") AS \"R\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(sql)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected);

    // The lambda of D moves into the body of the lambda of R, and both
    // lambdas have a parameter X. In the generated SQL, the parameters must
    // have different names, else the SQL is not valid.
    final String sql2 = "select \"EXISTS\"(array[1], x -> x > 0 and d) as r\n"
        + "from (select \"EXISTS\"(array[2], x -> x > 1) as d\n"
        + "  from \"foodmart\".\"product\")";
    final String expected2 = "SELECT EXISTS(ARRAY[1], \"X\" -> \"X\" > 0 AND "
        + "EXISTS(ARRAY[2], \"X0\" -> \"X0\" > 1)) AS \"R\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(sql2)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected2);

    // As in the first query, the outer parameter "product_id" must have
    // another name. The new name may not be "product_id0", the name of the
    // parameter of the inner lambda, else in "product_id0" > "product_id",
    // the inner lambda would read its own parameter twice.
    final String sql3 = "select \"EXISTS\"(array[1, 2],\n"
        + "  \"product_id\" -> \"EXISTS\"(array[3],\n"
        + "    \"product_id0\" -> \"product_id0\" > \"product_id\")\n"
        + "  and \"product_id\" > p.\"product_id\") as r\n"
        + "from \"foodmart\".\"product\" as p";
    final String expected3 = "SELECT EXISTS(ARRAY[1, 2], \"product_id1\" -> "
        + "EXISTS(ARRAY[3], \"product_id0\" -> \"product_id0\" > \"product_id1\") "
        + "AND \"product_id1\" > \"product_id\") AS \"R\"\n"
        + "FROM \"foodmart\".\"product\"";
    sql(sql3)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected3);

    // The lambda parameter has the name of a table alias that the generated
    // SQL uses in a qualified column name, such as "product0"."product_id".
    // In the generated SQL, the parameter must have another name, else the
    // qualified name would read a field of the parameter.
    final String sql4 = "select \"EXISTS\"(array[1, 2],\n"
        + "  \"product0\" -> \"product0\" > p2.\"product_id\") as r\n"
        + "from \"foodmart\".\"product\" as p1\n"
        + "join \"foodmart\".\"product\" as p2 on true";
    final String expected4 = "SELECT EXISTS(ARRAY[1, 2], "
        + "\"product00\" -> \"product00\" > \"product0\".\"product_id\") AS \"R\"\n"
        + "FROM \"foodmart\".\"product\",\n"
        + "\"foodmart\".\"product\" AS \"product0\"";
    sql(sql4)
        .withLibrary(SqlLibrary.SPARK)
        .ok(expected4);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5265">[CALCITE-5265]
   * JDBC adapter sometimes adds unnecessary parentheses around SELECT in INSERT</a>. */
  @Test void testInsertUnionThenIntersect() {
    final String sql = ""
        + "insert into \"DEPT\"\n"
        + "(select * from \"DEPT\" union select * from \"DEPT\")\n"
        + "intersect select * from \"DEPT\"";
    final String expected = ""
        + "INSERT INTO \"SCOTT\".\"DEPT\" (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "UNION\n"
        + "SELECT *\n"
        + "FROM \"SCOTT\".\"DEPT\")\n"
        + "INTERSECT\n"
        + "SELECT *\n"
        + "FROM \"SCOTT\".\"DEPT\"";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  @Test void testInsertValuesWithDynamicParams() {
    final String sql = "insert into \"DEPT\" values (?,?,?), (?,?,?)";
    final String expected = ""
        + "INSERT INTO \"SCOTT\".\"DEPT\" (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT ?, ?, ?\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")\n"
        + "UNION ALL\n"
        + "SELECT ?, ?, ?\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  @Test void testInsertValuesWithExplicitColumnsAndDynamicParams() {
    final String sql = ""
        + "insert into \"DEPT\" (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "values (?,?,?), (?,?,?)";
    final String expected = ""
        + "INSERT INTO \"SCOTT\".\"DEPT\" (\"DEPTNO\", \"DNAME\", \"LOC\")\n"
        + "SELECT ?, ?, ?\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")\n"
        + "UNION ALL\n"
        + "SELECT ?, ?, ?\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected);
  }

  @Test void testTableFunctionScan() {
    final String query = "SELECT *\n"
        + "FROM TABLE(DEDUP(CURSOR(select \"product_id\", \"product_name\"\n"
        + "from \"product\"), CURSOR(select  \"employee_id\", \"full_name\"\n"
        + "from \"employee\"), 'NAME'))";

    final String expected = "SELECT *\n"
        + "FROM TABLE(DEDUP(CURSOR ((SELECT \"product_id\", \"product_name\"\n"
        + "FROM \"foodmart\".\"product\")), CURSOR ((SELECT \"employee_id\", \"full_name\"\n"
        + "FROM \"foodmart\".\"employee\")), 'NAME'))";
    sql(query).ok(expected);

    final String query2 = "select * from table(ramp(3))";
    sql(query2).ok("SELECT *\n"
        + "FROM TABLE(RAMP(3))");
  }

  @Test void testTableFunctionScanWithComplexQuery() {
    final String query = "SELECT *\n"
        + "FROM TABLE(DEDUP(CURSOR(select \"product_id\", \"product_name\"\n"
        + "from \"product\"\n"
        + "where \"net_weight\" > 100 and \"product_name\" = 'Hello World')\n"
        + ",CURSOR(select  \"employee_id\", \"full_name\"\n"
        + "from \"employee\"\n"
        + "group by \"employee_id\", \"full_name\"), 'NAME'))";

    final String expected = "SELECT *\n"
        + "FROM TABLE(DEDUP(CURSOR ((SELECT \"product_id\", \"product_name\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"net_weight\" > CAST(100 AS DOUBLE) AND \"product_name\" = 'Hello World')), "
        + "CURSOR ((SELECT \"employee_id\", \"full_name\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "GROUP BY \"employee_id\", \"full_name\")), 'NAME'))";
    sql(query).ok(expected);
  }

   /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6604">[CALCITE-6604]
   * Add support for SqlWindowTableFunction in RelToSql Converter </a>. */
  @Test void testWindowTableFunctionScan() {
    final String query = "SELECT *\n"
            + "FROM TABLE(TUMBLE(TABLE \"employee\", DESCRIPTOR(\"hire_date\"), INTERVAL '1' MINUTE))";
    final String expected = "SELECT *\n"
            + "FROM TABLE(TUMBLE((SELECT *\n"
            + "FROM \"foodmart\".\"employee\"), DESCRIPTOR(\"hire_date\"), INTERVAL '1' MINUTE))";
    sql(query).ok(expected);
  }

  @Test void testWindowTableFunctionScanWithSubQuery() {
    final String query = "SELECT * \n"
        + "FROM TABLE(TUMBLE((SELECT \"employee_id\", \"hire_date\" FROM \"employee\"), DESCRIPTOR(\"hire_date\"), INTERVAL '1' MINUTE))";
    final String expected = "SELECT *\n"
        + "FROM TABLE(TUMBLE((SELECT \"employee_id\", \"hire_date\"\n"
        + "FROM \"foodmart\".\"employee\"), DESCRIPTOR(\"hire_date\"), INTERVAL '1' MINUTE))";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3593">[CALCITE-3593]
   * RelToSqlConverter changes target of ambiguous HAVING clause with a Project
   * on Filter on Aggregate</a>. */
  @Test void testBigQueryHaving() {
    final String sql = ""
        + "SELECT \"DEPTNO\" - 10 \"DEPTNO\"\n"
        + "FROM \"EMP\"\n"
        + "GROUP BY \"DEPTNO\"\n"
        + "HAVING \"DEPTNO\" > 0";
    final String expected = ""
        + "SELECT DEPTNO - 10 AS DEPTNO\n"
        + "FROM (SELECT DEPTNO\n"
        + "FROM SCOTT.EMP\n"
        + "GROUP BY DEPTNO\n"
        + "HAVING CAST(DEPTNO AS INT64) > 0) AS t1";

    // Parse the input SQL with PostgreSQL dialect,
    // in which "isHavingAlias" is false.
    final SqlParser.Config parserConfig =
        PostgresqlSqlDialect.DEFAULT.configureParser(SqlParser.config());

    // Convert rel node to SQL with BigQuery dialect,
    // in which "isHavingAlias" is true.
    sql(sql)
        .parserConfig(parserConfig)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withBigQuery().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4740">[CALCITE-4740]
   * JDBC adapter generates incorrect HAVING clause in BigQuery dialect</a>. */
  @Test void testBigQueryHavingWithoutGeneratedAlias() {
    final String sql = ""
        + "SELECT \"DEPTNO\", COUNT(DISTINCT \"EMPNO\")\n"
        + "FROM \"EMP\"\n"
        + "GROUP BY \"DEPTNO\"\n"
        + "HAVING COUNT(DISTINCT \"EMPNO\") > 0\n"
        + "ORDER BY COUNT(DISTINCT \"EMPNO\") DESC";
    final String expected = ""
        + "SELECT DEPTNO, COUNT(DISTINCT EMPNO)\n"
        + "FROM SCOTT.EMP\n"
        + "GROUP BY DEPTNO\n"
        + "HAVING COUNT(DISTINCT EMPNO) > 0\n"
        + "ORDER BY 2 DESC NULLS FIRST";

    // Convert rel node to SQL with BigQuery dialect,
    // in which "isHavingAlias" is true.
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withBigQuery().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5767">[CALCITE-5767]
   * JDBC adapter for MSSQL adds GROUPING to ORDER BY clause twice when
   * emulating NULLS LAST</a>.
   *
   * <p>Calcite's MSSQL dialect should not give GROUPING special treatment when
   * emulating NULL direction.
   */
  @Test void testSortByGroupingInMssql() {
    final String query = "select \"product_class_id\", \"brand_name\", GROUPING(\"brand_name\")\n"
        + "from \"product\"\n"
        + "group by GROUPING SETS ((\"product_class_id\", \"brand_name\"),"
        + " (\"product_class_id\"))\n"
        + "order by 3, 2, 1";
    final String expectedMssql = "SELECT [product_class_id], [brand_name], GROUPING([brand_name])\n"
        + "FROM [foodmart].[product]\n"
        + "GROUP BY GROUPING SETS(([product_class_id], [brand_name]), [product_class_id])\n"
        + "ORDER BY CASE WHEN GROUPING([brand_name]) IS NULL THEN 1 ELSE 0 END, 3,"
        + " CASE WHEN [brand_name] IS NULL THEN 1 ELSE 0 END, [brand_name],"
        + " CASE WHEN [product_class_id] IS NULL THEN 1 ELSE 0 END, [product_class_id]";

    sql(query).withMssql().ok(expectedMssql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5831">[CALCITE-5831]
   * Add SOUNDEX function(enabled in Spark library) </a>.
   *
   * <p>Calcite's Spark dialect SOUNDEX function should be SOUNDEX instead of SOUNDEX_SPARK
   * when unparsing it.
   */
  @Test void testSparkSoundexFunction() {
    final String query = "select soundex('Miller') from \"product\"\n";
    final String expectedSql = "SELECT SOUNDEX('Miller')\n"
        + "FROM `foodmart`.`product`";

    sql(query).withSpark().withLibrary(SqlLibrary.SPARK).ok(expectedSql);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6213">[CALCITE-6213]
   * The default behavior of NullCollation in Presto is LAST </a>.
   */
  @Test void testNullCollation() {
    final String query = "select * from \"product\" order by \"brand_name\"";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\"";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name` NULLS LAST";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  @Test void testNullCollationAsc() {
    final String query = "select * from \"product\" order by \"brand_name\" asc";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\"";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name` NULLS LAST";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  @Test void testNullCollationAscNullLast() {
    final String query = "select * from \"product\" order by \"brand_name\" asc nulls last";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\"";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name` NULLS LAST";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6748">[CALCITE-6748]
   * RelToSqlConverter returns the wrong result when Aggregate is on Sort</a>. */
  @Test void testAggregateOnSort() {
    final String query0 = "select max(\"product_class_id\") "
        + "from (select * from \"product\" order by \"brand_name\" asc limit 10) t";
    final String expected0 = "SELECT MAX(\"product_class_id\")\n"
        + "FROM (SELECT \"product_class_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\"\n"
        + "FETCH NEXT 10 ROWS ONLY) AS \"t1\"";
    sql(query0).ok(expected0);

    final String query1 = "select max(\"product_class_id\") "
        + "from (select * from \"product\" offset 10 ) t";
    final String expected1 = "SELECT MAX(\"product_class_id\")\n"
        + "FROM (SELECT \"product_class_id\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "OFFSET 10 ROWS) AS \"t1\"";
    sql(query1).ok(expected1);
  }

  @Test void testNullCollationAscNullFirst() {
    final String query = "select * from \"product\" order by \"brand_name\" asc nulls first";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\" IS NULL DESC, \"brand_name\"";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name`";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  @Test void testNullCollationDesc() {
    final String query = "select * from \"product\" order by \"brand_name\" desc";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\" IS NULL DESC, \"brand_name\" DESC";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name` DESC NULLS FIRST";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  @Test void testNullCollationDescLast() {
    final String query = "select * from \"product\" order by \"brand_name\" desc nulls last";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\" DESC";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name` DESC";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  @Test void testNullCollationDescFirst() {
    final String query = "select * from \"product\" order by \"brand_name\" desc nulls first";
    final String expected = "SELECT *\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "ORDER BY \"brand_name\" IS NULL DESC, \"brand_name\" DESC";
    final String sparkExpected = "SELECT *\n"
        + "FROM `foodmart`.`product`\n"
        + "ORDER BY `brand_name` DESC NULLS FIRST";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected)
        .withSpark().ok(sparkExpected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6258">[CALCITE-6258]
   * Map value constructor is unparsed incorrectly for PrestoSqlDialect</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6941">[CALCITE-6941]
   * Array/Map value constructor is unparsed incorrectly in ClickHouse</a>.
   * */
  @Test void testMapValueConstructor() {
    final String query = "SELECT MAP['k1', 'v1', 'k2', 'v2']";
    final String expectedPresto = "SELECT MAP (ARRAY['k1', 'k2'], ARRAY['v1', 'v2'])\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedTrino = expectedPresto;
    final String expectedStarRocks = "SELECT MAP { 'k1' : 'v1', 'k2' : 'v2' }";
    final String expectedSpark = "SELECT MAP ('k1', 'v1', 'k2', 'v2')\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    final String expectedHive = "SELECT MAP ('k1', 'v1', 'k2', 'v2')";
    final String expectedDoris = "SELECT MAP ('k1', 'v1', 'k2', 'v2')";
    final String expectedClickHouse = "SELECT map('k1', 'v1', 'k2', 'v2')";
    final String expectedDuckDB = "SELECT MAP { 'k1' : 'v1', 'k2' : 'v2' }";
    sql(query)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedDoris)
        .withSpark().ok(expectedSpark)
        .withHive().ok(expectedHive)
        .withClickHouse().ok(expectedClickHouse)
        .withDuckDB().ok(expectedDuckDB);
  }

  @Test void testMapValueConstructorWithArray() {
    final String query = "SELECT MAP[ARRAY['k1', 'k2'], ARRAY['v1', 'v2']]";
    final String expectedPresto = "SELECT MAP (ARRAY['k1', 'k2'], ARRAY['v1', 'v2'])\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    final String expectedTrino = expectedPresto;
    final String expectedSpark = "SELECT MAP (ARRAY ('k1', 'k2'), ARRAY ('v1', 'v2'))\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    final String expectedClickHouse = "SELECT map(array('k1', 'k2'), array('v1', 'v2'))";
    sql(query)
        .withPresto().ok(expectedPresto)
        .withTrino().ok(expectedTrino)
        .withSpark().ok(expectedSpark)
        .withClickHouse().ok(expectedClickHouse);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6417">[CALCITE-6417]
   * Map value constructor and Array value constructor unparsed incorrectly for HiveSqlDialect</a>.
   *
   * <p>According to
   * <a href="https://cwiki.apache.org/confluence/display/Hive/LanguageManual+Types#
   * LanguageManualTypes-ComplexTypes">
   * Hive Complex Types : MAP< primitive_type, data_type > Key only support primitive type</a>.
   * We test HiveSqlDialect by extra independent unit test.
   * */
  @Test void testHiveMapValueConstructorWithArray() {
    final String query = "SELECT MAP[1, ARRAY['v1', 'v2']]";
    final String expectedHive = "SELECT MAP (1, ARRAY ('v1', 'v2'))";
    final String expectedClickHouse = "SELECT map(1, array('v1', 'v2'))";
    sql(query).withHive().ok(expectedHive)
        .withClickHouse().ok(expectedClickHouse);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6257">[CALCITE-6257]
   * StarRocks dialect implementation </a>.
   */
  @Test void testCastToTimestamp() {
    final String query = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > cast(\"hire_date\" as TIMESTAMP) ";
    final String expectedStarRocks = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND) > CAST(`hire_date` AS DATETIME)";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5504">[CALCITE-5504]
   * Array literals are unparsed incorrectly for the spark dialect</a>.*/
  @Test void testArrayValueConstructor() {
    final String query = "SELECT ARRAY[1, 2, 3]";
    final String expectedStarRocks = "SELECT[1, 2, 3]";
    final String expectedSpark = "SELECT ARRAY (1, 2, 3)\n"
        + "FROM (VALUES (0)) `t` (`ZERO`)";
    final String expectedHive = "SELECT ARRAY (1, 2, 3)";
    final String expectedClickHouse = "SELECT array(1, 2, 3)";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withSpark().ok(expectedSpark)
        .withHive().ok(expectedHive)
        .withClickHouse().ok(expectedClickHouse);
  }

  @Test void testTrimWithBothSpecialCharacter() {
    final String query = "SELECT TRIM(BOTH '$@*A' from '$@*AABC$@*AADCAA$@*A')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT REGEXP_REPLACE('$@*AABC$@*AADCAA$@*A',"
        + " '^(\\\\$\\\\@\\\\*A)*|(\\\\$\\\\@\\\\*A)*$', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testUnparseSqlIntervalQualifier() {
    final String sql0 = "select  * from \"employee\" where  \"hire_date\" - "
        + "INTERVAL '19800' SECOND(5) > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect0 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` - INTERVAL '19800' SECOND) > DATETIME '2005-10-17 00:00:00'";
    sql(sql0).withStarRocks().ok(expect0);

    final String sql1 = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '10' HOUR > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect1 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` + INTERVAL '10' HOUR) > DATETIME '2005-10-17 00:00:00'";
    sql(sql1).withStarRocks().ok(expect1);

    final String sql2 = "select  * from \"employee\" where  \"hire_date\" + "
        + "INTERVAL '1' YEAR > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect2 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` + INTERVAL '1' YEAR) > DATETIME '2005-10-17 00:00:00'";
    sql(sql2).withStarRocks().ok(expect2);

    final String sql3 = "select  * from \"employee\" "
        + "where  \"hire_date\" + INTERVAL '39' MINUTE"
        + " > TIMESTAMP '2005-10-17 00:00:00' ";
    final String expect3 = "SELECT *\n"
        + "FROM `foodmart`.`employee`\n"
        + "WHERE (`hire_date` + INTERVAL '39' MINUTE) > DATETIME '2005-10-17 00:00:00'";
    sql(sql3).withStarRocks().ok(expect3);
  }

  @Test void testTrim() {
    final String query = "SELECT TRIM(' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT TRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedPresto = "SELECT TRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    final String expectedSqlite = "SELECT TRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";

    sql(query).withStarRocks().ok(expectedStarRocks)
        .withSQLite().ok(expectedSqlite)
        .withDoris().ok(expectedStarRocks)
        .withPresto().ok(expectedPresto);
  }

  @Test void testTrimWithBoth() {
    final String query = "SELECT TRIM(both ' ' from ' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT TRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedPresto = "SELECT TRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withPresto().ok(expectedPresto);
  }

  @Test void testTrimWithLeading() {
    final String query = "SELECT TRIM(LEADING ' ' from ' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT LTRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedPresto = "SELECT LTRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withPresto().ok(expectedPresto);
  }

  @Test void testTrimWithTailing() {
    final String query = "SELECT TRIM(TRAILING ' ' from ' str ')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT RTRIM(' str ')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedPresto = "SELECT RTRIM(' str ')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withPresto().ok(expectedPresto);
  }

  @Test void testTrimWithBothChar() {
    final String query = "SELECT TRIM(both 'a' from 'abcda')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT REGEXP_REPLACE('abcda', '^(a)*|(a)*$', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedPresto = "SELECT TRIM('abcda', 'a')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withPresto().ok(expectedPresto);
  }

  @Test void testTrimWithTailingChar() {
    final String query = "SELECT TRIM(TRAILING 'a' from 'abcd')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT REGEXP_REPLACE('abcd', '(a)*$', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  @Test void testTrimWithLeadingChar() {
    final String query = "SELECT TRIM(LEADING 'a' from 'abcd')\n"
        + "from \"foodmart\".\"reserve_employee\"";
    final String expectedStarRocks = "SELECT REGEXP_REPLACE('abcd', '^(a)*', '')\n"
        + "FROM `foodmart`.`reserve_employee`";
    final String expectedPresto = "SELECT LTRIM('abcd', 'a')\n"
        + "FROM \"foodmart\".\"reserve_employee\"";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks)
        .withPresto().ok(expectedPresto);
  }

  @Test void testSelectQueryWithRollup() {
    final String query = "select \"product_class_id\", \"product_id\", count(*) "
        + "from \"product\" group by rollup(\"product_class_id\", \"product_id\")";
    final String expectedStarRocks = "SELECT `product_class_id`, `product_id`, COUNT(*)\n"
        + "FROM `foodmart`.`product`\n"
        + "GROUP BY ROLLUP(`product_class_id`, `product_id`)";
    sql(query).withStarRocks().ok(expectedStarRocks)
        .withDoris().ok(expectedStarRocks);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6370">[CALCITE-6370]
   * AS operator problems with USING clause</a>.
   */
  @Test void testUsingClauseWithAsInProjection() {
    String query = "select \"product_id\" AS \"x\" from \"foodmart\".\"product\" p0 join "
        + " \"foodmart\".\"product\" p1 using (\"product_id\")";
    String expectedQuery = "SELECT \"product\".\"product_id\" AS \"x\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "INNER JOIN \"foodmart\".\"product\" AS \"product0\" ON "
        + "\"product\".\"product_id\" = \"product0\".\"product_id\"";
    sql(query)
        .withPostgresql().ok(expectedQuery);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6369">[CALCITE-6369]
   * Expanding "star" gives ArrayIndexOutOfBoundsException with redundant columns and USING</a>.
   */
  @Test void testUsingClauseWithStarInProjection() {
    final String query = "select \"employee_id\", * from \"employee\" e0 join "
        + "\"employee\" e1 using (\"employee_id\")";
    final String expectedQuery = "SELECT \"employee\".\"employee_id\", "
        + "\"employee\".\"employee_id\" AS \"employee_id0\", \"employee\".\"full_name\", "
        + "\"employee\".\"first_name\", \"employee\".\"last_name\", \"employee\".\"position_id\", "
        + "\"employee\".\"position_title\", \"employee\".\"store_id\", "
        + "\"employee\".\"department_id\", \"employee\".\"birth_date\", "
        + "\"employee\".\"hire_date\", \"employee\".\"end_date\", \"employee\".\"salary\", "
        + "\"employee\".\"supervisor_id\", \"employee\".\"education_level\", "
        + "\"employee\".\"marital_status\", \"employee\".\"gender\", "
        + "\"employee\".\"management_role\", \"employee0\".\"full_name\" AS \"full_name0\", "
        + "\"employee0\".\"first_name\" AS \"first_name0\", "
        + "\"employee0\".\"last_name\" AS \"last_name0\", "
        + "\"employee0\".\"position_id\" AS \"position_id0\", "
        + "\"employee0\".\"position_title\" AS \"position_title0\", "
        + "\"employee0\".\"store_id\" AS \"store_id0\", "
        + "\"employee0\".\"department_id\" AS \"department_id0\", "
        + "\"employee0\".\"birth_date\" AS \"birth_date0\", "
        + "\"employee0\".\"hire_date\" AS \"hire_date0\", "
        + "\"employee0\".\"end_date\" AS \"end_date0\", \"employee0\".\"salary\" AS \"salary0\", "
        + "\"employee0\".\"supervisor_id\" AS \"supervisor_id0\", "
        + "\"employee0\".\"education_level\" AS \"education_level0\", "
        + "\"employee0\".\"marital_status\" AS \"marital_status0\", "
        + "\"employee0\".\"gender\" AS \"gender0\", "
        + "\"employee0\".\"management_role\" AS \"management_role0\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "INNER JOIN \"foodmart\".\"employee\" AS \"employee0\" ON "
        + "\"employee\".\"employee_id\" = \"employee0\".\"employee_id\"";
    sql(query).withPostgresql().ok(expectedQuery);
  }

  @Test void testUsingClauseWithStarAndAsInProjection() {
    final String query = "select \"employee_id\" as \"eid\", * from \"employee\" e0 join "
        + "\"employee\" e1 using (\"employee_id\")";
    final String expectedQuery = "SELECT \"employee\".\"employee_id\" AS \"eid\", "
        + "\"employee\".\"employee_id\", \"employee\".\"full_name\", \"employee\".\"first_name\", "
        + "\"employee\".\"last_name\", \"employee\".\"position_id\", "
        + "\"employee\".\"position_title\", \"employee\".\"store_id\", "
        + "\"employee\".\"department_id\", \"employee\".\"birth_date\", "
        + "\"employee\".\"hire_date\", \"employee\".\"end_date\", \"employee\".\"salary\", "
        + "\"employee\".\"supervisor_id\", \"employee\".\"education_level\", "
        + "\"employee\".\"marital_status\", \"employee\".\"gender\", "
        + "\"employee\".\"management_role\", \"employee0\".\"full_name\" AS \"full_name0\", "
        + "\"employee0\".\"first_name\" AS \"first_name0\", "
        + "\"employee0\".\"last_name\" AS \"last_name0\", "
        + "\"employee0\".\"position_id\" AS \"position_id0\", "
        + "\"employee0\".\"position_title\" AS \"position_title0\", "
        + "\"employee0\".\"store_id\" AS \"store_id0\", "
        + "\"employee0\".\"department_id\" AS \"department_id0\", "
        + "\"employee0\".\"birth_date\" AS \"birth_date0\", "
        + "\"employee0\".\"hire_date\" AS \"hire_date0\", "
        + "\"employee0\".\"end_date\" AS \"end_date0\", \"employee0\".\"salary\" AS \"salary0\", "
        + "\"employee0\".\"supervisor_id\" AS \"supervisor_id0\", "
        + "\"employee0\".\"education_level\" AS \"education_level0\", "
        + "\"employee0\".\"marital_status\" AS \"marital_status0\", "
        + "\"employee0\".\"gender\" AS \"gender0\", "
        + "\"employee0\".\"management_role\" AS \"management_role0\"\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "INNER JOIN \"foodmart\".\"employee\" AS \"employee0\" ON "
        + "\"employee\".\"employee_id\" = \"employee0\".\"employee_id\"";
    sql(query).withPostgresql().ok(expectedQuery);
  }

 /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6633">[CALCITE-6633]
   * MSSQL Dialect does not generate CEILING function</a>.
   */
  @Test void testMSSQLCeiling() {
    final String query = "select 1.24, FLOOR(1.24), CEILING(1.24)";
    final String mssqlExpected = "SELECT 1.24, FLOOR(1.24), CEILING(1.24)\n"
        + "FROM (VALUES (0)) AS [t] ([ZERO])";
    sql(query)
        .dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected);
  }

 /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6726">[CALCITE-6726]
   * Add translation for MOD operator in MSSQL</a>.
   */
  @Test public void testModFunctionEmulationForMSSQL() {
    final String query = "select mod(11,3)";
    final String mssqlExpected = "SELECT 11 % 3\nFROM (VALUES (0)) AS [t] ([ZERO])";
    sql(query).dialect(MssqlSqlDialect.DEFAULT).ok(mssqlExpected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7777">[CALCITE-7777]
   * JDBC adapter generates || for concatenation, which SQL Server rejects</a>. */
  @Test void testConcatOperatorEmulationForMSSQL() {
    final String query = "select \"brand_name\" || \"product_name\" from \"product\"";
    final String mssqlExpected = "SELECT [brand_name] + [product_name]\n"
        + "FROM [foodmart].[product]";
    sql(query).withMssql().ok(mssqlExpected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6655">[CALCITE-6655]
   * Aggregation of deeply nested window not detected when unparsing</a>.
   */
  @Test void testAggregatedDeeplyNested() {
    // The CASE statement makes the inner sum deep enough to test we're
    // recursively looking for it
    final String query =
        "with cte as\n"
        + "(select\n"
        + "  case when count(\"salary\") over (partition by \"first_name\") > 0 then\n"
        + "    sum(\"salary\") over (partition by \"first_name\")"
        + "  else 0.0\n"
        + "  end\n"
        + "as inner_sum from \"employee\"\n"
        + ")\n"
        + "select sum(inner_sum) from cte\n";

    // Spark does not support nested aggregations
    String spark =
        "SELECT SUM(`INNER_SUM`)\n"
        + "FROM ("
        + "SELECT CASE WHEN (COUNT(`salary`) OVER "
        + "(PARTITION BY `first_name` RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) > 0 "
        + "THEN SUM(`salary`) OVER "
        + "(PARTITION BY `first_name` RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
        + "ELSE 0.0000 END `INNER_SUM`\n"
        + "FROM `foodmart`.`employee`"
        + ") `t`";
    sql(query).withSpark().ok(spark);

    // Oracle does support nested aggregations
    String oracle =
        "SELECT SUM(CASE WHEN (COUNT(\"salary\") OVER "
        + "(PARTITION BY \"first_name\" RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) > 0 "
        + "THEN SUM(\"salary\") OVER "
        + "(PARTITION BY \"first_name\" RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
        + "ELSE 0.0000 END)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query).withOracle().ok(oracle);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6796">[CALCITE-6796]
   * Convert Type from BINARY to VARBINARY in PrestoDialect</a>. */
  @Test void testPrestoBinaryCast() {
    String query = "SELECT cast(cast(\"employee_id\" as varchar) as binary)"
        + "from \"foodmart\".\"reserve_employee\" ";
    String expected = "SELECT CAST(CAST(\"employee_id\" AS VARCHAR) AS VARBINARY)"
        + "\nFROM \"foodmart\".\"reserve_employee\"";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6771">[CALCITE-6771]
   * Convert Type from FLOAT to DOUBLE in PrestoDialect</a>. */
  @Test void testPrestoFloatingPointTypesCast() {
    String query = "SELECT CAST(\"department_id\" AS float), "
        + "CAST(\"department_id\" AS double), "
        + "CAST(\"department_id\" AS real) FROM \"employee\"";
    String expected = "SELECT CAST(\"department_id\" AS DOUBLE), "
        + "CAST(\"department_id\" AS DOUBLE), "
        + "CAST(\"department_id\" AS REAL)\nFROM \"foodmart\".\"employee\"";
    sql(query)
        .withPresto().ok(expected)
        .withTrino().ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7048">[CALCITE-7048]
   * Derived types with FLOAT type arguments are handled incorrectly in Presto</a>. */
  @Test void testPrestoFloatingPointNestedTypesCast() {
    // Map test
    String query = "SELECT CAST(MAP[1.0,MAP[3.0,4.0]]"
        + " AS MAP<FLOAT, MAP<FLOAT, FLOAT>>)"
        + " FROM \"employee\"";
    String expectedPresto = "SELECT CAST(MAP (ARRAY[1.0], ARRAY[MAP (ARRAY[3.0], ARRAY[4.0])])"
        + " AS MAP< DOUBLE, MAP< DOUBLE, DOUBLE > >)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query)
        .withPresto()
        .ok(expectedPresto);

    String query1 = "SELECT CAST(MAP[1.0,2.0]"
        + " AS MAP<FLOAT, FLOAT>)"
        + " FROM \"employee\"";
    String expectedPresto1 = "SELECT CAST(MAP (ARRAY[1.0], ARRAY[2.0])"
        + " AS MAP< DOUBLE, DOUBLE >)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query1)
        .withPresto()
        .ok(expectedPresto1);

    String query2 = "SELECT CAST(MAP[1.0,\"department_id\"]"
        + " AS MAP<FLOAT, BINARY>)"
        + " FROM \"employee\"";
    String expectedPresto2 = "SELECT CAST(MAP (ARRAY[1.0], ARRAY[\"department_id\"])"
        + " AS MAP< DOUBLE, VARBINARY >)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query2)
        .withPresto()
        .ok(expectedPresto2);

    String query3 = "SELECT CAST(MAP[MAP[3.0,4.0],1.0]"
        + " AS MAP<MAP<FLOAT, FLOAT>, FLOAT>)"
        + " FROM \"employee\"";
    String expectedPresto3 = "SELECT CAST(MAP (ARRAY[MAP (ARRAY[3.0], ARRAY[4.0])], ARRAY[1.0])"
        + " AS MAP< MAP< DOUBLE, DOUBLE >, DOUBLE >)\nFROM \"foodmart\".\"employee\"";
    sql(query3)
        .withPresto()
        .ok(expectedPresto3);

    // Array test
    String query4 = "SELECT CAST(ARRAY[1.0,2.0,3.0]"
        + " AS FLOAT ARRAY)"
        + " FROM \"employee\"";
    String expectedPresto4 = "SELECT CAST(ARRAY[1.0, 2.0, 3.0] AS DOUBLE ARRAY)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query4)
        .withPresto()
        .ok(expectedPresto4);

    String query5 = "SELECT CAST(ARRAY[ARRAY[1.0],ARRAY[2.0],ARRAY[3.0]]"
        + " AS FLOAT ARRAY ARRAY)"
        + " FROM \"employee\"";
    String expectedPresto5 = "SELECT CAST(ARRAY[ARRAY[1.0], ARRAY[2.0], ARRAY[3.0]]"
        + " AS DOUBLE ARRAY ARRAY)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query5)
        .withPresto()
        .ok(expectedPresto5);

    String query6 = "SELECT CAST(ARRAY[MAP[1.0,2.0],MAP[2.0,2.0],MAP[3.0,3.0]]"
        + " AS MAP<REAL,FLOAT> ARRAY)"
        + " FROM \"employee\"";
    String expectedPresto6 = "SELECT CAST(ARRAY["
        + "MAP (ARRAY[1.0], ARRAY[2.0]), MAP (ARRAY[2.0], ARRAY[2.0]), MAP (ARRAY[3.0], ARRAY[3.0])"
        + "] AS MAP< REAL, DOUBLE > ARRAY)\n"
        + "FROM \"foodmart\".\"employee\"";
    sql(query6)
        .withPresto()
        .ok(expectedPresto6);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6804">[CALCITE-6804]
   * Ensures that alias for the left side of anti join is being propagated.</a>. */
  @Test void testAntiJoinWithComplexInput() {
    final String sql = "SELECT * FROM "
        + "(select * from ("
        + "select e1.\"product_id\" FROM \"foodmart\".\"product\" e1 "
        + "LEFT JOIN \"foodmart\".\"product\" e3 "
        + "on e1.\"product_id\" = e3.\"product_id\""
        + ")"
        + ") selected where not exists\n"
        + "(select 1 from \"foodmart\".\"product\" e2 "
        + "where selected.\"product_id\" = e2.\"product_id\")";
    final String expected =
        "SELECT *\nFROM (SELECT \"product\".\"product_id\"\nFROM \"foodmart\".\"product\"\n"
            + "LEFT JOIN \"foodmart\".\"product\" AS \"product0\" "
            + "ON \"product\".\"product_id\" = \"product0\".\"product_id\") AS \"t\"\n"
            + "WHERE NOT EXISTS ("
            + "SELECT *\nFROM \"foodmart\".\"product\"\nWHERE \"t\".\"product_id\" = \"product_id\""
            + ")";
    sql(sql).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7050">[CALCITE-7050]
   * Invalid unparse for FULL JOIN in MySQLDialect</a>. */
  @Test void testUnsupportedFullJoin() {
    // MySQL full join would transform to left join union right join
    String sql = "select e1.\"salary\",e2.\"department_id\" from\n"
        + "(select \"salary\", \"department_id\" from \"employee\") as e1\n"
        + " full join "
        + "(select \"salary\", \"department_id\" from \"employee\") as e2\n"
        + "on e1.\"department_id\"=e2.\"department_id\"";
    String query = "SELECT `salary`, `department_id0` AS `department_id`\n"
        + "FROM (SELECT *\n"
        + "FROM (SELECT `salary`, `department_id`\n"
        + "FROM `foodmart`.`employee`) AS `t`\n"
        + "LEFT JOIN (SELECT `salary`, `department_id`\n"
        + "FROM `foodmart`.`employee`) AS `t0` ON `t`.`department_id` = `t0`.`department_id`\n"
        + "UNION ALL\n"
        + "SELECT `t1`.`salary` AS `salary`, `t1`.`department_id` AS `department_id`, "
        + "`t2`.`salary` AS `salary0`, `t2`.`department_id` AS `department_id0`\n"
        + "FROM (SELECT `salary`, `department_id`\n"
        + "FROM `foodmart`.`employee`) AS `t1`\n"
        + "RIGHT JOIN (SELECT `salary`, `department_id`\n"
        + "FROM `foodmart`.`employee`) AS `t2`"
        + " ON `t1`.`department_id` = `t2`.`department_id`\n"
        + "WHERE `t1`.`department_id` <> `t2`.`department_id`) AS `t4`";
    sql(sql).withMysql().ok(query);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6940">[CALCITE-6940]
   * Hive/Phoenix Dialect should not cast to REAL type directly</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6952">[CALCITE-6952]
   * JDBC adapter for StarRocks generates incorrect SQL for REAL datatype</a>. */
  @Test void testRealTypesCast() {
    String query = "SELECT CAST(\"department_id\" AS float), "
        + "CAST(\"department_id\" AS double), "
        + "CAST(\"department_id\" AS real) FROM \"employee\"";
    String expectedPhoenix = "SELECT CAST(\"department_id\" AS FLOAT), "
        + "CAST(\"department_id\" AS DOUBLE), "
        + "CAST(\"department_id\" AS FLOAT)\nFROM \"foodmart\".\"employee\"";
    String expectedHive = "SELECT CAST(`department_id` AS FLOAT), "
        + "CAST(`department_id` AS DOUBLE), "
        + "CAST(`department_id` AS FLOAT)\nFROM `foodmart`.`employee`";

    sql(query)
        .withPhoenix().ok(expectedPhoenix)
        .withStarRocks().ok(expectedHive)
        .withHive().ok(expectedHive);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6940">[CALCITE-6940]
   * Hive/Phoenix Dialect should not cast to REAL type directly</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6952">[CALCITE-6952]
   * JDBC adapter for StarRocks generates incorrect SQL for REAL datatype</a>. */
  @Test void testRealNestedTypesCast() {
    String query = "SELECT CAST(array[1,2,3] AS real array) FROM \"employee\"";
    sql(query)
        .withPhoenix().throws_("Phoenix dialect does not support cast to ARRAY")
        .withHive().throws_("Hive dialect does not support cast to ARRAY");

    String query1 = "SELECT CAST(MAP[1.0,2.0,3.0,4.0] AS MAP<FLOAT, REAL>) FROM \"employee\"";
    sql(query1)
        .withPhoenix().throws_("Phoenix dialect does not support cast to MAP")
        .withHive().throws_("Hive dialect does not support cast to MAP");

    String query2 = "SELECT CAST(array[1,2,3] AS real multiset) FROM \"employee\"";
    sql(query2)
        .withPhoenix().throws_("Phoenix dialect does not support cast to MULTISET")
        .withStarRocks().throws_("StarRocks dialect does not support cast to MULTISET")
        .withClickHouse().throws_("ClickHouse dialect does not support cast to MULTISET")
        .withSpark().throws_("Spark dialect does not support cast to MULTISET")
        .withHive().throws_("Hive dialect does not support cast to MULTISET");

    String query3 = "SELECT CAST(MAP[1.0,2.0,3.0,4.0] AS MAP<FLOAT, REAL>) FROM \"employee\"";
    String expectedStarRocks = "SELECT CAST(MAP { 1.0 : 2.0, 3.0 : 4.0 } AS MAP< FLOAT, FLOAT >)\n"
        + "FROM `foodmart`.`employee`";
    sql(query3)
        .withStarRocks()
        .ok(expectedStarRocks);

    String query4 = "SELECT CAST(MAP[1.0,MAP[3.0,4.0]]"
        + " AS MAP<FLOAT, MAP<REAL, REAL>>)"
        + " FROM \"employee\"";
    String expectedStarRocks1 = "SELECT CAST(MAP { 1.0 : MAP { 3.0 : 4.0 } }"
        + " AS MAP< FLOAT, MAP< FLOAT, FLOAT > >)\n"
        + "FROM `foodmart`.`employee`";
    sql(query4)
        .withStarRocks()
        .ok(expectedStarRocks1);

    String query5 = "SELECT CAST(\"department_id\" AS float), "
        + "CAST(\"department_id\" AS double), "
        + "CAST(\"department_id\" AS real) FROM \"employee\"";
    String expectedStarRocks2 = "SELECT CAST(`department_id` AS FLOAT), "
        + "CAST(`department_id` AS DOUBLE), "
        + "CAST(`department_id` AS FLOAT)\nFROM `foodmart`.`employee`";
    sql(query5)
        .withStarRocks()
        .ok(expectedStarRocks2);
  }

  @Test void testAntiJoinWithComplexInput2() {
    final String sql = "SELECT * FROM "
        + "(select * from ("
        + "select e1.\"product_id\" FROM \"foodmart\".\"product\" e1 "
        + "LEFT JOIN \"foodmart\".\"product\" e3 "
        + "on e1.\"product_id\" = e3.\"product_id\""
        + ")"
        + ") selected where not exists\n"
        + "(select 1 from \"foodmart\".\"product\" e2 "
        + "where e2.\"product_id\" = selected.\"product_id\" and e2.\"product_id\" > 10)";
    final String expected =
        "SELECT *\nFROM (SELECT \"product\".\"product_id\"\nFROM \"foodmart\".\"product\"\n"
            + "LEFT JOIN \"foodmart\".\"product\" AS \"product0\" "
            + "ON \"product\".\"product_id\" = \"product0\".\"product_id\") AS \"t\"\n"
            + "WHERE NOT EXISTS ("
            + "SELECT *\nFROM \"foodmart\".\"product\"\n"
            + "WHERE \"product_id\" = \"t\".\"product_id\" AND \"product_id\" > 10"
            + ")";
    sql(sql).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7127">[CALCITE-7127]
   * RelToSqlConverter corrupts condition inside an anti-join with WHERE NOT EXISTS.</a>. */
  @Test void testAntiJoinWithComplexInput3() {
    final String sql = "select e3.\"product_id\", e3.\"product_name\" "
        + "from ("
        + "select 1 AS \"additional_column\", e1.\"product_id\", e1.\"product_name\" from \"foodmart\".\"product\" e1 "
        + "left join \"foodmart\".\"product\" e2 on e1.\"product_id\" = e2.\"product_id\""
        + ") as e3 "
        + "where e3.\"product_name\" IS NOT NULL AND NOT EXISTS("
        + "select 1 from \"foodmart\".\"employee\" e4 "
        + "where e4.\"employee_id\" = e3.\"additional_column\""
        + ")";
    final String expected =
        "SELECT \"product_id\", \"product_name\"\n"
            + "FROM (SELECT 1 AS \"additional_column\", \"product\".\"product_id\", \"product\".\"product_name\"\n"
            + "FROM \"foodmart\".\"product\"\n"
            + "LEFT JOIN \"foodmart\".\"product\" AS \"product0\" ON \"product\".\"product_id\" = \"product0\".\"product_id\") AS \"t\"\n"
            + "WHERE NOT EXISTS (SELECT *\n"
            + "FROM \"foodmart\".\"employee\"\n"
            + "WHERE \"employee_id\" = \"t\".\"additional_column\")";
    sql(sql).ok(expected);
  }

  @Test void testFilterWithSubQuery() {
    final String sql = "SELECT * FROM "
        + "(select * from ("
        + "select e1.\"product_id\" FROM \"foodmart\".\"product\" e1 "
        + "LEFT JOIN \"foodmart\".\"product\" e3 "
        + "on e1.\"product_id\" = e3.\"product_id\""
        + ")"
        + ") selected where 1 in\n"
        + "(select \"gross_weight\" from \"foodmart\".\"product\" e2 "
        + "where e2.\"product_id\" = selected.\"product_id\" and e2.\"product_id\" > 10)";

    final String expected =
        "SELECT *\nFROM (SELECT \"product\".\"product_id\"\nFROM \"foodmart\".\"product\"\n"
            + "LEFT JOIN \"foodmart\".\"product\" AS \"product0\" "
            + "ON \"product\".\"product_id\" = \"product0\".\"product_id\") AS \"t\"\n"
            + "WHERE CAST(1 AS DOUBLE) IN ("
            + "SELECT \"gross_weight\"\nFROM \"foodmart\".\"product\"\n"
            + "WHERE \"product_id\" = \"t\".\"product_id\" AND \"product_id\" > 10)";

    sql(sql).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6825">[CALCITE-6825]
   * Add support for ALL, SOME, ANY in RelToSqlConverter</a>. */
  @Test void testSome() {
    final String sql = "SELECT 1, \"gross_weight\" < SOME(SELECT \"gross_weight\" "
        + "FROM \"foodmart\".\"product\") AS \"t\" "
        + "FROM \"foodmart\".\"product\"";
    final String expected = "SELECT 1, \"gross_weight\" < SOME (SELECT \"gross_weight\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t\"\nFROM \"foodmart\".\"product\"";
    sql(sql).ok(expected);
  }

  @Test void testAll() {
    final String sql = "SELECT 1, \"gross_weight\" < ALL(SELECT \"gross_weight\" "
        + "FROM \"foodmart\".\"product\") AS \"t\" "
        + "FROM \"foodmart\".\"product\"";
    final String expected = "SELECT 1, \"gross_weight\" < ALL (SELECT \"gross_weight\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t\"\nFROM \"foodmart\".\"product\"";
    sql(sql).ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7077">[CALCITE-7077]
   * Implement a rule to rewrite FULL JOIN as LEFT JOIN and RIGHT JOIN</a>. */
  @Test void testFullJoinToLeftAndRightJoin() {
    final String query = "select * from emp e1\n"
        + "full join emp e2\n"
        + "on e1.sal = e2.sal and e1.mgr is null";
    final String expected = "SELECT *\n"
        + "FROM (SELECT *\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "LEFT JOIN \"SCOTT\".\"EMP\" AS \"EMP0\""
        + " ON \"EMP\".\"SAL\" = \"EMP0\".\"SAL\" AND \"EMP\".\"MGR\" IS NULL\n"
        + "UNION ALL\n"
        + "SELECT \"EMP1\".\"EMPNO\" AS \"EMPNO\", \"EMP1\".\"ENAME\" AS \"ENAME\","
        + " \"EMP1\".\"JOB\" AS \"JOB\", \"EMP1\".\"MGR\" AS \"MGR\","
        + " \"EMP1\".\"HIREDATE\" AS \"HIREDATE\", \"EMP1\".\"SAL\" AS \"SAL\","
        + " \"EMP1\".\"COMM\" AS \"COMM\", \"EMP1\".\"DEPTNO\" AS \"DEPTNO\","
        + " \"EMP2\".\"EMPNO\" AS \"EMPNO0\", \"EMP2\".\"ENAME\" AS \"ENAME0\","
        + " \"EMP2\".\"JOB\" AS \"JOB0\", \"EMP2\".\"MGR\" AS \"MGR0\","
        + " \"EMP2\".\"HIREDATE\" AS \"HIREDATE0\", \"EMP2\".\"SAL\" AS \"SAL0\","
        + " \"EMP2\".\"COMM\" AS \"COMM0\", \"EMP2\".\"DEPTNO\" AS \"DEPTNO0\"\n"
        + "FROM \"SCOTT\".\"EMP\" AS \"EMP1\"\n"
        + "RIGHT JOIN \"SCOTT\".\"EMP\" AS \"EMP2\""
        + " ON \"EMP1\".\"SAL\" = \"EMP2\".\"SAL\" AND \"EMP1\".\"MGR\" IS NULL\n"
        + "WHERE (\"EMP1\".\"SAL\" = \"EMP2\".\"SAL\""
        + " AND \"EMP1\".\"MGR\" IS NULL) IS NOT TRUE) AS \"t0\"";

    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(FullToLeftAndRightJoinRule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules =
        RuleSets.ofList(CoreRules.FULL_TO_LEFT_AND_RIGHT_JOIN);

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .optimize(rules, hepPlanner)
        .ok(expected);
  }


  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5578">[CALCITE-5578]
   * RelOptRulesTest testAggregateCaseToFilter optimized plan not semantically
   * equivalent to the original one after conversion</a>. */
  @Test void testAggregateCaseToFilter() {
    final String sql = "select\n"
        + " sum(sal) as sum_sal,\n"
        + " count(distinct case\n"
        + "       when job = 'CLERK'\n"
        + "       then deptno else null end) as count_distinct_clerk,\n"
        + " sum(case when deptno = 10 then sal end) as sum_sal_d10,\n"
        + " sum(case when deptno = 20 then sal else 0 end) as sum_sal_d20,\n"
        + " sum(case when deptno = 30 then 1 else 0 end) as count_d30,\n"
        + " count(case when deptno = 40 then 'x' end) as count_d40,\n"
        + " sum(case when deptno = 45 then 1 end) as count_d45,\n"
        + " sum(case when deptno = 50 then 1 else null end) as count_d50,\n"
        + " sum(case when deptno = 60 then null end) as sum_null_d60,\n"
        + " sum(case when deptno = 70 then null else 1 end) as sum_null_d70,\n"
        + " count(case when deptno = 20 then 1 end) as count_d20\n"
        + "from emp";
    final String expected = "SELECT"
        + " SUM(\"SAL\") AS \"SUM_SAL\","
        + " COUNT(DISTINCT \"DEPTNO\") FILTER (WHERE \"JOB\" = 'CLERK' IS TRUE) AS \"COUNT_DISTINCT_CLERK\","
        + " SUM(\"SAL\") FILTER (WHERE CAST(\"DEPTNO\" AS INTEGER) = 10 IS TRUE) AS \"SUM_SAL_D10\","
        + " SUM(CASE WHEN CAST(\"DEPTNO\" AS INTEGER) = 20 THEN CAST(\"SAL\" AS DECIMAL(12, 2)) ELSE 0.00 END) AS \"SUM_SAL_D20\","
        + " SUM(CASE WHEN CAST(\"DEPTNO\" AS INTEGER) = 30 THEN 1 ELSE 0 END) AS \"COUNT_D30\","
        + " COUNT(*) FILTER (WHERE CAST(\"DEPTNO\" AS INTEGER) = 40 IS TRUE) AS \"COUNT_D40\","
        + " SUM(1) FILTER (WHERE CAST(\"DEPTNO\" AS INTEGER) = 45 IS TRUE) AS \"COUNT_D45\","
        + " SUM(1) FILTER (WHERE CAST(\"DEPTNO\" AS INTEGER) = 50 IS TRUE) AS \"COUNT_D50\","
        + " SUM(CAST(NULL AS DECIMAL(19, 9))) AS \"SUM_NULL_D60\","
        + " SUM(1) FILTER (WHERE CAST(\"DEPTNO\" AS INTEGER) = 70 IS NOT TRUE) AS \"SUM_NULL_D70\","
        + " COUNT(*) FILTER (WHERE CAST(\"DEPTNO\" AS INTEGER) = 20 IS TRUE) AS \"COUNT_D20\"\n"
        + "FROM \"scott\".\"EMP\"";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .optimize(RuleSets.ofList(CoreRules.AGGREGATE_CASE_TO_FILTER), null)
        .ok(expected);
  }

  @Test void testAggregateFilterToCase() {
    final String query = "select\n"
        + " sum(sal) filter(where deptno = 10) as sum_match,\n"
        + " count(distinct deptno) filter(where job = 'CLERK') as count_distinct_match,\n"
        + " count(*) filter(where deptno = 40) as count_star_match\n"
        + " from emp";
    final String expected = "SELECT"
        + " SUM(CASE WHEN CAST(\"DEPTNO\" AS INTEGER) = 10 THEN \"SAL\" ELSE NULL END)"
        + " AS \"SUM_MATCH\","
        + " COUNT(DISTINCT CASE WHEN \"JOB\" = 'CLERK' THEN \"DEPTNO\" ELSE NULL END)"
        + " AS \"COUNT_DISTINCT_MATCH\","
        + " COUNT(CASE WHEN CAST(\"DEPTNO\" AS INTEGER) = 40 THEN 0 ELSE NULL END)"
        + " AS \"COUNT_STAR_MATCH\"\nFROM \"SCOTT\".\"EMP\"";

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .optimize(RuleSets.ofList(CoreRules.AGGREGATE_FILTER_TO_CASE), null)
        .ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7112">[CALCITE-7112] Correlation
   * variable in HAVING clause causes UnsupportedOperationException in RelToSql conversion</a>. */
  @Test void testCorrelationVariableInHavingClause() {
    final Holder<RexCorrelVariable> v = Holder.empty();
    final Function<RelBuilder, RelNode> relFn = b -> b
        .scan("DEPT")
        .variable(v::set)
        .project(
            ImmutableList.of(
                b.field("DEPTNO"),
                b.field("DNAME"),
                b.scalarQuery(unused ->
                    b.scan("EMP")
                        .aggregate(b.groupKey("DEPTNO"), b.countStar("COUNT"))
                        .filter(b.equals(b.field("DEPTNO"), b.field(v.get(), "DEPTNO")))
                        .project(b.field("COUNT"))
                        .build())),
            ImmutableList.of(),
            false,
            ImmutableList.of(v.get().id))
        .build();

    final String expected = "SELECT "
        + "\"DEPTNO\", "
        + "\"DNAME\", "
        + "(SELECT COUNT(*) AS \"COUNT\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\"\n"
        + "HAVING \"DEPTNO\" = \"DEPT\".\"DEPTNO\") AS \"$f2\"\n"
        + "FROM \"scott\".\"DEPT\" AS \"DEPT\"";

    relFn(relFn).ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7116">[CALCITE-7116]
   * Optimize queries with GROUPING SETS by converting them
   * into equivalent UNION ALL of GROUP BY operations</a>. */
  @Test void testAggregateGroupingSetsToUnionRule() {
    final String query = "SELECT deptno, job, sal, SUM(comm),\n"
        + "       GROUPING(deptno) AS deptno_flag,\n"
        + "       GROUPING(job) AS job_flag,\n"
        + "       GROUPING(sal) AS sal_flag,\n"
        + "       GROUP_ID() AS group_id\n"
        + "FROM emp\n"
        + "GROUP BY GROUPING SETS ((deptno, job), (deptno, sal), (deptno, job))";
    final String expected = "SELECT \"DEPTNO\", \"JOB\", \"SAL\", \"EXPR$3\", \"DEPTNO_FLAG\","
        + " \"JOB_FLAG\", \"SAL_FLAG\", 0 AS \"GROUP_ID\"\nFROM (SELECT \"DEPTNO\", \"JOB\","
        + " CAST(NULL AS DECIMAL(7, 2)) AS \"SAL\", SUM(\"COMM\") AS \"EXPR$3\","
        + " 0 AS \"DEPTNO_FLAG\", 0 AS \"JOB_FLAG\", 1 AS \"SAL_FLAG\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\", \"JOB\"\n"
        + "UNION ALL\n"
        + "SELECT \"DEPTNO\", CAST(NULL AS VARCHAR(9) CHARACTER SET \"ISO-8859-1\") AS \"JOB\","
        + " \"SAL\", SUM(\"COMM\") AS \"EXPR$3\", 0 AS \"DEPTNO_FLAG\", 1 AS \"JOB_FLAG\","
        + " 0 AS \"SAL_FLAG\"\n"
        + "FROM \"SCOTT\".\"EMP\"\nGROUP BY \"DEPTNO\", \"SAL\") AS \"t5\"\n"
        + "UNION ALL\nSELECT \"DEPTNO\", \"JOB\", CAST(NULL AS DECIMAL(7, 2)) AS \"SAL\","
        + " SUM(\"COMM\"), GROUPING(\"DEPTNO\") AS \"DEPTNO_FLAG\","
        + " GROUPING(\"JOB\") AS \"JOB_FLAG\", 1 AS \"SAL_FLAG\", 1 AS \"GROUP_ID\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "GROUP BY \"DEPTNO\", \"JOB\"";

    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(AggregateGroupingSetsToUnionRule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules =
        RuleSets.ofList(CoreRules.AGGREGATE_GROUPING_SETS_TO_UNION);

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .optimize(rules, hepPlanner)
        .ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7157">[CALCITE-7157]
   * PostgreSQL does not support string literal in ORDER BY clause</a>. */
  @Test void testSqlDialectOrdreByLiteralSimple() {
    final String query = "SELECT deptno, job\n"
        + "FROM emp\n"
        + "ORDER BY empno, 'abc'";
    final String expected = "SELECT \"DEPTNO\", \"JOB\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "ORDER BY \"EMPNO\"";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withPostgresql()
        .ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6829">[CALCITE-6829]
   * MSSQL dialect incorrectly translates of SELECT TRUE</a>. */
  @Test void testMssqlSelectTrue() {
    final String query = "SELECT TRUE";
    final String expected = "SELECT *\nFROM (VALUES (1)) AS [t] ([EXPR$0])";
    sql(query).withMssql().ok(expected);

    final String query2 = "SELECT * FROM (VALUES (TRUE))";
    final String expected2 = "SELECT *\nFROM (VALUES (1)) AS [t] ([EXPR$0])";
    sql(query2).withMssql().ok(expected2);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7319">[CALCITE-7319]
   * FILTER_INTO_JOIN rule loses correlation variable context in HepPlanner</a>. */
  @Test void testFilterIntoJoinMissingVariableCor() {
    final String sql = "SELECT E.EMPNO\n"
        + "FROM EMP E\n"
        + "JOIN DEPT D ON E.DEPTNO = D.DEPTNO\n"
        + "WHERE D.DEPTNO = (\n"
        + "  SELECT MIN(D_INNER.DEPTNO)\n"
        + "  FROM DEPT D_INNER\n"
        + "  WHERE D_INNER.DEPTNO = E.DEPTNO)";
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "INNER JOIN \"SCOTT\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"\n"
        + "WHERE \"DEPT\".\"DEPTNO\" = (SELECT MIN(\"DEPTNO\")\n"
        + "FROM \"SCOTT\".\"DEPT\" AS \"DEPT0\"\n"
        + "WHERE \"DEPTNO\" = \"EMP\".\"DEPTNO\")";

    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(FilterJoinRule.FilterIntoJoinRule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules = RuleSets.ofList(CoreRules.FILTER_INTO_JOIN);
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .optimize(rules, hepPlanner)
        .ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7326">[CALCITE-7326]
   * FILTER_CORRELATE rule loses correlation variable context in HepPlanner</a>. */
  @Test void testFilterCorrelateMissingVariableCor() {
    final String sql = "SELECT E.EMPNO\n"
        + "FROM EMP E\n"
        + "JOIN DEPT D ON E.DEPTNO = D.DEPTNO\n"
        + "WHERE D.DEPTNO = (\n"
        + "  SELECT MIN(D_INNER.DEPTNO)\n"
        + "  FROM DEPT D_INNER\n"
        + "  WHERE D_INNER.DEPTNO = E.DEPTNO)";
    final String expected = "SELECT \"$cor1\".\"EMPNO\"\n"
        + "FROM \"SCOTT\".\"EMP\" AS \"$cor1\",\n"
        + "LATERAL (SELECT *\nFROM \"SCOTT\".\"DEPT\"\n"
        + "WHERE \"$cor1\".\"DEPTNO\" = \"DEPTNO\") AS \"t\"\n"
        + "WHERE \"t\".\"DEPTNO\" = (SELECT MIN(\"DEPTNO\")\n"
        + "FROM \"SCOTT\".\"DEPT\"\nWHERE \"DEPTNO\" = \"$cor1\".\"DEPTNO\")";
    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleClass(JoinToCorrelateRule.class);
    builder.addRuleClass(FilterCorrelateRule.class);
    HepPlanner hepPlanner = new HepPlanner(builder.build());
    RuleSet rules =
        RuleSets.ofList(CoreRules.JOIN_TO_CORRELATE,
            CoreRules.FILTER_CORRELATE);
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .optimize(rules, hepPlanner)
        .ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7335">[CALCITE-7335]
   * RelToSqlConverter generate sql containing Scala subqueries
   * includes redundant parentheses</a>. */
  @Test void testScalarSubqueryInSelectList() {
    final String sql = "SELECT\n"
        + "    (SELECT COUNT(*)\n"
        + "    FROM \"employee\"\n"
        + "    WHERE v.\"product_id\" >= 2), 3\n"
        + "FROM \"product\" AS v";
    final String expected = "SELECT (SELECT COUNT(*)\n"
        + "FROM \"foodmart\".\"employee\"\n"
        + "WHERE \"product\".\"product_id\" >= 2), 3\n"
        + "FROM \"foodmart\".\"product\" AS \"product\"";
    sql(sql).ok(expected);
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7355">[CALCITE-7355]
   * RelToSqlConverter throws exception
   * when the join condition contains a correlated subquery</a>. */
  @Tag("modelClassLoading")
  @Test void testCorrelateInJoinCondition() {
    final String sql = "SELECT E.EMPNO\n"
        + "FROM EMP E\n"
        + "JOIN DEPT D ON E.DEPTNO = D.DEPTNO\n"
        + "AND D.DEPTNO = (\n"
        + "  SELECT MIN(D_INNER.DEPTNO)\n"
        + "  FROM DEPT D_INNER\n"
        + "  WHERE D_INNER.DEPTNO = E.DEPTNO)";
    // The inner DEPT scan is aliased as "DEPT0" because the outer join already
    // references "DEPT". Unqualified "DEPTNO" binds to "DEPT0" and
    // "EMP"."DEPTNO" binds to the outer "EMP".
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (and MySQL 8.4.13 with ANSI_QUOTES), returning 14 rows.
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "INNER JOIN \"SCOTT\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\""
        + " AND \"DEPT\".\"DEPTNO\" = (SELECT MIN(\"DEPTNO\")\n"
        + "FROM \"SCOTT\".\"DEPT\" AS \"DEPT0\"\nWHERE \"DEPTNO\" = \"EMP\".\"DEPTNO\")";
    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .ok(expected);
    assertSameSqlResult(CalciteAssert.model(JdbcTest.SCOTT_MODEL),
        sql, expected, 14);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4592">[CALCITE-4592]
   * RelToSqlConverter#visit(Join e) does not populate correlation context</a>.
   * A scalar sub-query in the projection above a join references the
   * correlation variable ($cor0) set by the join, as in the JIRA use case
   * {@code SELECT c.id, (SELECT p.amount FROM p WHERE c.id = p.id)
   * FROM c LEFT JOIN p ON c.id = p.id}.
   *
   * <p>The plan is built programmatically because the standard sql-to-rel
   * conversion attaches the correlation id to the Project above the join,
   * not to the Join itself; a Join that owns the correlation id (e.g. built
   * via RelBuilder or produced by planner rules) throws
   * {@code NullPointerException: variable $cor0 is not found} on Calcite
   * 1.26, where visit(Join) did not populate the correlation context. */
  @Test void testJoinCorrelate() {
    final RelBuilder relBuilder = relBuilder();
    final CorrelationId correlationId = relBuilder.getCluster().createCorrel();

    final RelNode empTable = relBuilder.scan("EMP").peek();
    final RelNode deptTable = relBuilder.scan("DEPT").peek();

    final RexInputRef empDeptNo = relBuilder.field(2, 0, "DEPTNO"); // EMP.DEPTNO
    final RexInputRef deptDeptNo = relBuilder.field(2, 1, "DEPTNO"); // DEPT.DEPTNO
    final RexNode joinCond =
        relBuilder.call(SqlStdOperatorTable.EQUALS, empDeptNo, deptDeptNo);
    final RelNode join =
        LogicalJoin.create(empTable, deptTable, ImmutableList.of(), joinCond,
            ImmutableSet.of(correlationId), JoinRelType.INNER);

    final RexBuilder rexBuilder = relBuilder.getRexBuilder();
    final RexNode correlationVariable =
        rexBuilder.makeCorrel(join.getRowType(), correlationId);
    final RexNode correlatedCondition =
        relBuilder.call(SqlStdOperatorTable.EQUALS,
            rexBuilder.makeFieldAccess(correlationVariable, empDeptNo.getIndex()),
            RexInputRef.of(
                // resolves to 0 (DEPT.DEPTNO); computed dynamically in case
                // the schema changes
                deptDeptNo.getIndex() - empTable.getRowType().getFieldCount(),
                deptTable.getRowType()));

    final RelNode scalarProject = relBuilder.filter(correlatedCondition)
        .project(
            RexInputRef.of(deptTable.getRowType().getFieldCount() - 1,
            deptTable.getRowType()))
        .build();

    final List<RexNode> projections = new ArrayList<>();
    for (int i = 0; i < join.getRowType().getFieldCount() - 1; i++) { // skip last field
      projections.add(RexInputRef.of(i, join.getRowType()));
    }
    projections.add(RexSubQuery.scalar(scalarProject)); // project last field as subquery

    // RelNode Tree is as below.
    //     Project with subquery
    //         |
    //       Join (variablesSet contains $cor0)
    //       /  \
    //    EMP    DEPT
    //             ^
    //             |
    //       sub query (correlated Filter + scalar Project)
    final RelNode projectWithSubQuery =
        new LogicalProject(join.getCluster(),
        join.getTraitSet(),
        ImmutableList.of(),
        join,
        projections,
        join.getRowType(),
        ImmutableSet.of());
    // The inner DEPT scan is aliased as "DEPT0" so it does not shadow the
    // outer "DEPT" in the join's correlation context.
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (and MySQL 8.4.13 with ANSI_QUOTES), returning 14 rows.
    final String expected = "SELECT \"EMP\".\"EMPNO\", \"EMP\".\"ENAME\", \"EMP\".\"JOB\", \"EMP\""
        + ".\"MGR\", \"EMP\".\"HIREDATE\", \"EMP\".\"SAL\", \"EMP\".\"COMM\", \"EMP\".\"DEPTNO\", "
        + "\"DEPT\".\"DEPTNO\" AS \"DEPTNO0\", \"DEPT\".\"DNAME\", (SELECT \"LOC\"\n"
        + "FROM \"scott\".\"DEPT\" AS \"DEPT0\"\n"
        + "WHERE \"EMP\".\"DEPTNO\" = \"DEPTNO\") AS \"LOC\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"";
    assertThat(toSql(projectWithSubQuery), isLinux(expected));
    // Validate and execute expected directly. Re-converting via sql(expected)
    // attaches the correlation to the Project and hits a separate RelToSql
    // issue (FROM (... INNER JOIN ...) AS "t" with ambiguous DEPTNO).
    assertSameSqlResult(
        CalciteAssert.that().with(CalciteAssert.SchemaSpec.SCOTT),
        "SELECT e.*, d.deptno AS deptno0, d.dname, d.loc\n"
            + "FROM emp AS e INNER JOIN dept AS d ON e.deptno = d.deptno",
        expected, 14);
  }

  /** Fluid interface to run tests. */
  static class Sql {
    private final CalciteAssert.SchemaSpec schemaSpec;
    private final String sql;
    private final SqlDialect dialect;
    private final Set<SqlLibrary> librarySet;
    private final @Nullable Function<RelBuilder, RelNode> relFn;
    private final List<Function<RelNode, RelNode>> transforms;
    private final SqlParser.Config parserConfig;
    private final UnaryOperator<SqlToRelConverter.Config> config;
    private final SqlRexConvertletTable convertletTable;
    /** If true, {@link #exec()} additionally checks that Calcite-dialect
     * output round-trips when literal types are preserved;
     * see {@link #checkRoundTrip(RelNode, SchemaPlus)}. */
    private final boolean roundTrip;

    Sql(CalciteAssert.SchemaSpec schemaSpec, String sql, SqlDialect dialect,
        SqlParser.Config parserConfig, Set<SqlLibrary> librarySet,
        UnaryOperator<SqlToRelConverter.Config> config,
        @Nullable Function<RelBuilder, RelNode> relFn,
        List<Function<RelNode, RelNode>> transforms,
        SqlRexConvertletTable convertletTable) {
      this(schemaSpec, sql, dialect, parserConfig, librarySet, config, relFn,
          transforms, convertletTable, false);
    }

    Sql(CalciteAssert.SchemaSpec schemaSpec, String sql, SqlDialect dialect,
        SqlParser.Config parserConfig, Set<SqlLibrary> librarySet,
        UnaryOperator<SqlToRelConverter.Config> config,
        @Nullable Function<RelBuilder, RelNode> relFn,
        List<Function<RelNode, RelNode>> transforms,
        SqlRexConvertletTable convertletTable,
        boolean roundTrip) {
      this.schemaSpec = schemaSpec;
      this.sql = sql;
      this.dialect = dialect;
      this.librarySet = librarySet;
      this.relFn = relFn;
      this.transforms = ImmutableList.copyOf(transforms);
      this.parserConfig = parserConfig;
      this.config = config;
      this.convertletTable = convertletTable;
      this.roundTrip = roundTrip;
    }

    Sql withSql(String sql) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    Sql dialect(SqlDialect dialect) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    Sql relFn(Function<RelBuilder, RelNode> relFn) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    Sql withCalcite() {
      return dialect(DatabaseProduct.CALCITE.getDialect());
    }

    Sql withClickHouse() {
      return dialect(DatabaseProduct.CLICKHOUSE.getDialect());
    }

    Sql withDuckDB() {
      return dialect(DatabaseProduct.DUCKDB.getDialect());
    }

    Sql withDerby() {
      return dialect(DatabaseProduct.DERBY.getDialect());
    }

    Sql withDb2() {
      return dialect(DatabaseProduct.DB2.getDialect());
    }

    Sql withExasol() {
      return dialect(DatabaseProduct.EXASOL.getDialect());
    }

    Sql withFirebolt() {
      return dialect(DatabaseProduct.FIREBOLT.getDialect());
    }

    Sql withHive() {
      return dialect(DatabaseProduct.HIVE.getDialect());
    }

    Sql withHsqldb() {
      return dialect(DatabaseProduct.HSQLDB.getDialect());
    }

    Sql withMssql() {
      return withMssql(14); // MSSQL 2008 = 10.0, 2012 = 11.0, 2017 = 14.0
    }

    Sql withMssql(int majorVersion) {
      final SqlDialect mssqlDialect = DatabaseProduct.MSSQL.getDialect();
      return dialect(
          new MssqlSqlDialect(MssqlSqlDialect.DEFAULT_CONTEXT
              .withDatabaseMajorVersion(majorVersion)
              .withIdentifierQuoteString(mssqlDialect.quoteIdentifier("")
                  .substring(0, 1))
              .withNullCollation(mssqlDialect.getNullCollation())));
    }

    Sql withMysql() {
      return dialect(DatabaseProduct.MYSQL.getDialect());
    }

    Sql withMysql8() {
      final SqlDialect mysqlDialect = DatabaseProduct.MYSQL.getDialect();
      return dialect(
          new SqlDialect(MysqlSqlDialect.DEFAULT_CONTEXT
              .withDatabaseMajorVersion(8)
              .withIdentifierQuoteString(mysqlDialect.quoteIdentifier("")
                  .substring(0, 1))
              .withNullCollation(mysqlDialect.getNullCollation())));
    }

    Sql withOracle() {
      return withOracle(12);
    }

    Sql withOracle(int majorVersion) {
      final SqlDialect oracleDialect = DatabaseProduct.ORACLE.getDialect();
      return dialect(
          new OracleSqlDialect(OracleSqlDialect.DEFAULT_CONTEXT
              .withDatabaseProduct(DatabaseProduct.ORACLE)
              .withDatabaseMajorVersion(majorVersion)
              .withIdentifierQuoteString(oracleDialect.quoteIdentifier("")
                  .substring(0, 1))
              .withNullCollation(oracleDialect.getNullCollation())));
    }

    Sql withPhoenix() {
      return dialect(DatabaseProduct.PHOENIX.getDialect());
    }

    Sql withPostgresql() {
      return dialect(DatabaseProduct.POSTGRESQL.getDialect());
    }

    Sql withPresto() {
      return dialect(DatabaseProduct.PRESTO.getDialect());
    }

    Sql withTrino() {
      return dialect(DatabaseProduct.TRINO.getDialect());
    }

    Sql withRedshift() {
      return dialect(DatabaseProduct.REDSHIFT.getDialect());
    }

    Sql withInformix() {
      return dialect(DatabaseProduct.INFORMIX.getDialect());
    }

    Sql withSnowflake() {
      return dialect(DatabaseProduct.SNOWFLAKE.getDialect());
    }

    Sql withSQLite() {
      return dialect(DatabaseProduct.SQLITE.getDialect());
    }

    Sql withSQLite(int majorVersion, int minorVersion) {
      return dialect(
          new SqliteSqlDialect(SqliteSqlDialect.DEFAULT_CONTEXT
              .withDatabaseMajorVersion(majorVersion)
              .withDatabaseMinorVersion(minorVersion)));
    }

    Sql withSybase() {
      return dialect(DatabaseProduct.SYBASE.getDialect());
    }

    Sql withVertica() {
      return dialect(DatabaseProduct.VERTICA.getDialect());
    }

    Sql withBigQuery() {
      return dialect(DatabaseProduct.BIG_QUERY.getDialect());
    }

    Sql withSpark() {
      return dialect(DatabaseProduct.SPARK.getDialect());
    }

    Sql withStarRocks() {
      return dialect(DatabaseProduct.STARROCKS.getDialect());
    }

    Sql withDoris() {
      return dialect(DatabaseProduct.DORIS.getDialect());
    }

    Sql withPostgresqlModifiedTypeSystem() {
      // Postgresql dialect with max length for varchar set to 256
      final PostgresqlSqlDialect postgresqlSqlDialect =
          new PostgresqlSqlDialect(PostgresqlSqlDialect.DEFAULT_CONTEXT
              .withDataTypeSystem(new RelDataTypeSystemImpl() {
                @Override public int getMaxPrecision(SqlTypeName typeName) {
                  switch (typeName) {
                  case VARCHAR:
                    return 256;
                  default:
                    return super.getMaxPrecision(typeName);
                  }
                }
              }));
      return dialect(postgresqlSqlDialect);
    }

    Sql withPostgresqlModifiedDecimalTypeSystem() {
      final PostgresqlSqlDialect postgresqlSqlDialect =
          new PostgresqlSqlDialect(PostgresqlSqlDialect.DEFAULT_CONTEXT
              .withDataTypeSystem(
                  new RelDataTypeSystemImpl() {
                    @Override public int getMaxScale(SqlTypeName typeName) {
                      switch (typeName) {
                      case DECIMAL:
                        return 10;
                      default:
                        return super.getMaxScale(typeName);
                      }
                    }

                    @Override public int getMaxPrecision(SqlTypeName typeName) {
                      switch (typeName) {
                      case DECIMAL:
                        return 39;
                      default:
                        return super.getMaxPrecision(typeName);
                      }
                    }
                  }));
      return dialect(postgresqlSqlDialect);
    }

    Sql withClickHouseModifiedDecimalTypeSystem() {
      final ClickHouseSqlDialect clickHouseSqlDialect =
          new ClickHouseSqlDialect(ClickHouseSqlDialect.DEFAULT_CONTEXT);
      return dialect(clickHouseSqlDialect);
    }

    Sql withDuckDBModifiedDecimalTypeSystem() {
      final DuckDBSqlDialect duckDBSqlDialect =
          new DuckDBSqlDialect(DuckDBSqlDialect.DEFAULT_CONTEXT);
      return dialect(duckDBSqlDialect);
    }

    Sql withSqliteModifiedDecimalTypeSystem() {
      final SqliteSqlDialect sqliteSqlDialect =
          new SqliteSqlDialect(SqliteSqlDialect.DEFAULT_CONTEXT);
      return dialect(sqliteSqlDialect);
    }

    Sql withPrestoModifiedDecimalTypeSystem() {
      final PrestoSqlDialect prestoSqlDialect =
          new PrestoSqlDialect(PrestoSqlDialect.DEFAULT_CONTEXT);
      return dialect(prestoSqlDialect);
    }

    Sql withMySqlModifiedDecimalTypeSystem() {
      final MysqlSqlDialect mysqlSqlDialect =
          new MysqlSqlDialect(MysqlSqlDialect.DEFAULT_CONTEXT);
      return dialect(mysqlSqlDialect);
    }

    Sql withPhoenixModifiedDecimalTypeSystem() {
      final PhoenixSqlDialect phoenixSqlDialect =
          new PhoenixSqlDialect(PhoenixSqlDialect.DEFAULT_CONTEXT);
      return dialect(phoenixSqlDialect);
    }

    Sql withOracleModifiedTypeSystem() {
      // Oracle dialect with max length for varchar set to 512
      final OracleSqlDialect oracleSqlDialect =
          new OracleSqlDialect(OracleSqlDialect.DEFAULT_CONTEXT
              .withDataTypeSystem(new RelDataTypeSystemImpl() {
                @Override public int getMaxPrecision(SqlTypeName typeName) {
                  switch (typeName) {
                    case VARCHAR:
                      return 512;
                    default:
                      return super.getMaxPrecision(typeName);
                  }
                }
              }));
      return dialect(oracleSqlDialect);
    }

    Sql parserConfig(SqlParser.Config parserConfig) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    Sql withConfig(UnaryOperator<SqlToRelConverter.Config> config) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    final Sql withLibrary(SqlLibrary library) {
      return withLibrarySet(ImmutableSet.of(library));
    }

    Sql withLibrarySet(Iterable<? extends SqlLibrary> librarySet) {
      return new Sql(schemaSpec, sql, dialect, parserConfig,
          ImmutableSet.copyOf(librarySet), config, relFn, transforms, convertletTable, roundTrip);
    }

    Sql optimize(final RuleSet ruleSet,
        final @Nullable RelOptPlanner relOptPlanner) {
      final List<Function<RelNode, RelNode>> transforms =
          FlatLists.append(this.transforms, r -> {
            Program program = Programs.of(ruleSet);
            final RelOptPlanner p =
                Util.first(relOptPlanner,
                    new HepPlanner(
                        new HepProgramBuilder().addRuleClass(RelOptRule.class)
                            .build()));
            return program.run(p, r, r.getTraitSet(),
                ImmutableList.of(), ImmutableList.of());
          });
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    Sql withConvertletTable(SqlRexConvertletTable convertletTable) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }

    /** Returns a copy of this Sql whose {@link #exec()} also checks the
     * round trip of Calcite-dialect output;
     * see {@link #checkRoundTrip(RelNode, SchemaPlus)}. */
    Sql withRoundTrip() {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet,
          config, relFn, transforms, convertletTable, true);
    }

    Sql ok(String expectedQuery) {
      assertThat(exec(), isLinux(expectedQuery));
      return this;
    }

    Sql throws_(String errorMessage) {
      try {
        final String s = exec();
        throw new AssertionError("Expected exception with message `"
            + errorMessage + "` but nothing was thrown; got " + s);
      } catch (Exception e) {
        assertThat(e.getMessage(), is(errorMessage));
        return this;
      }
    }

    String exec() {
      try {
        final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
        final SchemaPlus defaultSchema =
            CalciteAssert.addSchema(rootSchema, schemaSpec);
        RelNode rel;
        if (relFn != null) {
          final FrameworkConfig frameworkConfig = RelBuilderTest.config()
              .defaultSchema(defaultSchema)
              .build();
          final RelBuilder relBuilder = RelBuilder.create(frameworkConfig);
          rel = relFn.apply(relBuilder);
        } else {
          rel =
          sqlToRel(sql, defaultSchema, parserConfig, librarySet,
            sqlToRelConverterConfig(), dialect, convertletTable);
        }
        for (Function<RelNode, RelNode> transform : transforms) {
          rel = transform.apply(rel);
        }
        final String result = toSql(rel, dialect);
        if (roundTrip && dialect instanceof CalciteSqlDialect) {
          checkRoundTrip(rel, defaultSchema);
        }
        return result;
      } catch (Exception e) {
        throw TestUtil.rethrow(e);
      }
    }

    /** Checks the round trip Rel &rarr; SQL1 &rarr; Rel1 &rarr; SQL2 &rarr;
     * Rel2 &rarr; SQL3, where every conversion preserves literal types:
     * SQL3 must equal SQL2. */
    private void checkRoundTrip(RelNode rel, SchemaPlus defaultSchema) {
      final String sql1 = toSqlPreservingLiteralTypes(rel, dialect);
      final RelNode rel1 = parseBack(sql1, defaultSchema);
      final String sql2 = toSqlPreservingLiteralTypes(rel1, dialect);
      final RelNode rel2 = parseBack(sql2, defaultSchema);
      final String sql3 = toSqlPreservingLiteralTypes(rel2, dialect);
      assertThat(sql3, is(sql2));
    }

    /** Parses SQL generated for the Calcite dialect and converts it back to
     * a relational expression. Aborts the test if the SQL cannot be parsed
     * or validated. */
    private RelNode parseBack(String sql, SchemaPlus defaultSchema) {
      try {
        return sqlToRel(sql, defaultSchema, SqlParser.Config.DEFAULT,
            librarySet, sqlToRelConverterConfig(), dialect, convertletTable);
      } catch (Exception | AssertionError e) {
        throw new TestAbortedException("cannot re-parse: " + sql, e);
      }
    }

    /** Materializes the SQL-to-rel configuration for this test: the default
     * configuration, with field trimming disabled so that the rel keeps the
     * shape that the test expects, transformed by the operator that the test
     * supplied to {@link #withConfig}. */
    private SqlToRelConverter.Config sqlToRelConverterConfig() {
      return this.config.apply(SqlToRelConverter.config()
          .withTrimUnusedFields(false));
    }

    public Sql schema(CalciteAssert.SchemaSpec schemaSpec) {
      return new Sql(schemaSpec, sql, dialect, parserConfig, librarySet, config,
          relFn, transforms, convertletTable, roundTrip);
    }
  }

  /** Test cases for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7279">[CALCITE-7279]
   * ClickHouse dialect should wrap nested JOINs with explicit aliasing</a>.
   */
  @Test void testClickHouseNestedJoin() {
    final String query = "SELECT e.empno, j.dname, j.loc\n"
        + "FROM emp e\n"
        + "LEFT JOIN (\n"
        + "  SELECT d1.deptno, d1.dname, d2.loc\n"
        + "  FROM dept d1\n"
        + "  INNER JOIN dept d2 ON d1.deptno = d2.deptno\n"
        + ") AS j ON e.deptno = j.deptno";

    final String expected = "SELECT `EMP`.`EMPNO`, `t0`.`DNAME`, `t0`.`LOC`\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "LEFT JOIN (SELECT `DEPT`.`DEPTNO` AS `DEPTNO`, `DEPT`.`DNAME` AS `DNAME`,"
        + " `DEPT0`.`LOC` AS `LOC`\n"
        + "FROM `SCOTT`.`DEPT`\n"
        + "INNER JOIN `SCOTT`.`DEPT` AS `DEPT0` ON `DEPT`.`DEPTNO` = `DEPT0`.`DEPTNO`) "
        + "AS `t0` ON `EMP`.`DEPTNO` = `t0`.`DEPTNO`";

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withClickHouse()
        .ok(expected);
  }

  /** Test that simple JOINs without nesting are not wrapped unnecessarily. */
  @Test void testClickHouseSimpleJoinNotWrapped() {
    final String query = "SELECT e.empno, d.dname\n"
        + "FROM emp e\n"
        + "LEFT JOIN dept d ON e.deptno = d.deptno";

    // Simple joins should remain flat as standard SQL
    final String expected = "SELECT `EMP`.`EMPNO`, `DEPT`.`DNAME`\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "LEFT JOIN `SCOTT`.`DEPT` ON `EMP`.`DEPTNO` = `DEPT`.`DEPTNO`";

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withClickHouse()
        .ok(expected);
  }

  /** Test nested JOIN with aggregation to ensure expressions like COUNT(*) are aliased. */
  @Test void testClickHouseNestedJoinWithAggregation() {
    final String query = "SELECT e.empno, j.\"EXPR$1\"\n"
        + "FROM emp e\n"
        + "LEFT JOIN (\n"
        + "  SELECT d1.deptno, COUNT(*)\n"
        + "  FROM dept d1\n"
        + "  INNER JOIN dept d2 ON d1.deptno = d2.deptno\n"
        + "  GROUP BY d1.deptno\n"
        + ") AS j ON e.deptno = j.deptno";

    final String expected = "SELECT `EMP`.`EMPNO`, `t0`.`EXPR$1`\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "LEFT JOIN (SELECT `DEPT`.`DEPTNO`, COUNT(*) AS `EXPR$1`\n"
        + "FROM `SCOTT`.`DEPT`\n"
        + "INNER JOIN `SCOTT`.`DEPT` AS `DEPT0` ON `DEPT`.`DEPTNO` = `DEPT0`.`DEPTNO`\n"
        + "GROUP BY `DEPT`.`DEPTNO`) AS `t0` ON `EMP`.`DEPTNO` = `t0`.`DEPTNO`";

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withClickHouse()
        .ok(expected);
  }

  /** Test three-way JOIN to ensure the converter handles linear joins normally. */
  @Test void testClickHouseThreeWayJoin() {
    final String query = "SELECT e.empno, d1.dname, d2.loc\n"
        + "FROM emp e\n"
        + "INNER JOIN dept d1 ON e.deptno = d1.deptno\n"
        + "INNER JOIN dept d2 ON d1.deptno = d2.deptno";

    // Standard multi-way joins shouldn't be forced into subqueries unless nested on the right
    final String expected = "SELECT `EMP`.`EMPNO`, `DEPT`.`DNAME`, `DEPT0`.`LOC`\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "INNER JOIN `SCOTT`.`DEPT` ON `EMP`.`DEPTNO` = `DEPT`.`DEPTNO`\n"
        + "INNER JOIN `SCOTT`.`DEPT` AS `DEPT0` ON `DEPT`.`DEPTNO` = `DEPT0`.`DEPTNO`";

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withClickHouse()
        .ok(expected);
  }

  /** Regression test: Ensure MySQL dialect remains unaffected by ClickHouse-specific fix. */
  @Test void testMysqlNestedJoinNotWrapped() {
    final String query = "SELECT e.empno, j.dname\n"
        + "FROM emp e\n"
        + "LEFT JOIN (\n"
        + "  SELECT d1.deptno, d1.dname\n"
        + "  FROM dept d1\n"
        + "  INNER JOIN dept d2 ON d1.deptno = d2.deptno\n"
        + ") AS j ON e.deptno = j.deptno";

    // MySQL supports nested join syntax; no additional wrapping select should be added by our fix.
    final String expected = "SELECT `EMP`.`EMPNO`, `t`.`DNAME`\n"
        + "FROM `SCOTT`.`EMP`\n"
        + "LEFT JOIN (SELECT `DEPT`.`DEPTNO`, `DEPT`.`DNAME`\n"
        + "FROM `SCOTT`.`DEPT`\n"
        + "INNER JOIN `SCOTT`.`DEPT` AS `DEPT0` ON `DEPT`.`DEPTNO` = `DEPT0`.`DEPTNO`) AS `t` "
        + "ON `EMP`.`DEPTNO` = `t`.`DEPTNO`";

    sql(query)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withMysql();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7343">[CALCITE-7343]
   RelToSqlConverter generate wrong sql when scalar correlated sub-query in Project </a>. */
  @Test void testProjectScalarSubquery() {
    final String sql = "SELECT \"EMPNO\",\n"
        + "  (SELECT COUNT(*) AS \"c\" FROM \"EMP\" WHERE \"MGR\" < \"m\".\"MGR\") AS \"$f1\"\n"
        + "FROM \"EMP\" AS \"m\"\n"
        + "WHERE \"SAL\" > 10";

    final String expected = "SELECT \"EMPNO\", "
        + "(SELECT COUNT(*) AS \"c\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE \"MGR\" < \"t\".\"MGR\") AS \"$f1\"\n"
        + "FROM \"SCOTT\".\"EMP\" AS \"t\"\n"
        + "WHERE CAST(\"SAL\" AS DECIMAL(12, 2)) > 10.00";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite().ok(expected);
  }
  @Test void testProjectDeeplyNestedScalarSubquery() {
    final String sql = "SELECT \"EMPNO\",\n"
        + "  (SELECT MAX((SELECT COUNT(*) FROM \"DEPT\" "
        + "WHERE \"DEPTNO\" = \"m\".\"DEPTNO\"))\n"
        + "   FROM \"DEPT\" WHERE \"LOC\" = 'NEW YORK') AS \"$f1\"\n"
        + "FROM \"EMP\" AS \"m\"";

    final String expected = "SELECT \"EMPNO\", "
        + "(SELECT MAX((SELECT COUNT(*)\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "WHERE \"DEPTNO\" = \"EMP\".\"DEPTNO\"))\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "WHERE \"LOC\" = 'NEW YORK') AS \"$f1\"\n"
        + "FROM \"SCOTT\".\"EMP\" AS \"EMP\"";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .withCalcite()
        .ok(expected);
  }
  @Test void testMultiLayerProjectCorrelation() {
    final String sql = "SELECT \"EMPNO\" + 1, \n"
        + "  (SELECT \"DNAME\" FROM \"DEPT\" WHERE \"DEPTNO\" = \"sub\".\"DEPTNO\")\n"
        + "FROM (SELECT * FROM \"EMP\") AS \"sub\"";

    final String expected = "SELECT \"EMPNO\" + 1, "
        + "(SELECT \"DNAME\"\nFROM \"SCOTT\".\"DEPT\"\n"
        + "WHERE \"DEPTNO\" = \"t\".\"DEPTNO\")\n"
        + "FROM \"SCOTT\".\"EMP\" AS \"t\"";

    sql(sql).schema(CalciteAssert.SchemaSpec.JDBC_SCOTT).ok(expected);
  }

  @Test void testMultiLevelCrossReference() {
    final String sql = "SELECT \"e\".\"ENAME\",\n"
        + "  (SELECT COUNT(*)\n"
        + "   FROM (SELECT \"d\".\"DEPTNO\", \"d\".\"DNAME\" FROM \"DEPT\" \"d\" "
        + "         JOIN \"BONUS\" \"b\" ON \"d\".\"DEPTNO\" = \"e\".\"DEPTNO\") AS \"mid\"\n"
        + "   WHERE \"mid\".\"DNAME\" = (SELECT \"DNAME\" FROM \"DEPT\" "
        + "                          WHERE \"DEPTNO\" = \"e\".\"DEPTNO\" "
        + "                          AND \"LOC\" = \"mid\".\"DNAME\"))\n"
        + "FROM \"EMP\" AS \"e\"";
    final String expected = "SELECT \"ENAME\", (SELECT COUNT(*)\n"
        + "FROM (SELECT \"DEPT\".\"DEPTNO\", \"DEPT\".\"DNAME\"\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "INNER JOIN \"SCOTT\".\"BONUS\" ON \"DEPT\".\"DEPTNO\" = \"EMP\".\"DEPTNO\") AS \"t\"\n"
        + "WHERE \"DNAME\" = (SELECT \"DNAME\"\n"
        + "FROM \"SCOTT\".\"DEPT\"\n"
        + "WHERE \"DEPTNO\" = \"EMP\".\"DEPTNO\" AND \"LOC\" = \"t\".\"DNAME\"))\n"
        + "FROM \"SCOTT\".\"EMP\" AS \"EMP\"";

    sql(sql).schema(CalciteAssert.SchemaSpec.JDBC_SCOTT).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7440">[CALCITE-7440]
   * RelToSqlConverter throws NPE (variable $cor1 not found) for correlated
   * projection after semi-join rewrites.</a>. */
  @Test void testPostgresqlRoundTripCorrelatedProjectWithSemiJoinRules() {
    final String query = "WITH product_keys AS (\n"
        + "  SELECT p.\"product_id\",\n"
        + "         (SELECT MAX(p3.\"product_id\")\n"
        + "          FROM \"foodmart\".\"product\" p3\n"
        + "          WHERE p3.\"product_id\" = p.\"product_id\") AS \"mx\"\n"
        + "  FROM \"foodmart\".\"product\" p\n"
        + ")\n"
        + "SELECT DISTINCT pk.\"product_id\"\n"
        + "FROM product_keys pk\n"
        + "LEFT JOIN \"foodmart\".\"product\" p2 USING (\"product_id\")\n"
        + "WHERE pk.\"product_id\" IN (\n"
        + "  SELECT p4.\"product_id\"\n"
        + "  FROM \"foodmart\".\"product\" p4\n"
        + ")";

    final RuleSet rules =
        RuleSets.ofList(CoreRules.FILTER_SUB_QUERY_TO_MARK_CORRELATE,
            CoreRules.PROJECT_SUB_QUERY_TO_MARK_CORRELATE,
            CoreRules.MARK_TO_SEMI_OR_ANTI_JOIN_RULE,
            CoreRules.SEMI_JOIN_JOIN_TRANSPOSE);

    final String generated = sql(query).withPostgresql().optimize(rules, null).exec();
    sql(generated).withPostgresql().exec();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7439">[CALCITE-7439]
   * RelToSqlConverter emits ambiguous GROUP BY after LEFT JOIN USING with
   * semi-join rewrite.</a>. */
  @Test void testPostgresqlRoundTripDistinctLeftJoinInSubqueryWithSemiJoinRules() {
    final String generated =
        postgresqlDistinctJoinSql("\"product_id\"", "LEFT", "USING (\"product_id\")");
    assertPostgresqlSqlValid(generated);
  }

  @Test void testDistinctRightJoinUsing() {
    final String generated =
        postgresqlDistinctJoinSql("\"product_id\"", "RIGHT", "USING (\"product_id\")");
    assertThat(
        generated, isLinux("SELECT \"product1\".\"product_id\"\n"
        + "FROM (SELECT \"$cor0\".\"product_id\", \"t1\".\"EXPR$0\" AS \"mx\"\n"
        + "FROM \"foodmart\".\"product\" AS \"$cor0\"\n"
        + "LEFT JOIN LATERAL (SELECT MAX(\"product_id\") AS \"EXPR$0\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" = \"$cor0\".\"product_id\") AS \"t1\" ON TRUE) AS \"t2\"\n"
        + "RIGHT JOIN \"foodmart\".\"product\" AS \"product1\""
        + " ON \"t2\".\"product_id\" = \"product1\".\"product_id\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t3\"\n"
        + "WHERE \"t2\".\"product_id\" = \"t3\".\"product_id\")\n"
        + "GROUP BY \"product1\".\"product_id\""));
    assertPostgresqlSqlValid(generated);
  }

  @Test void testDistinctFullJoinUsing() {
    final String generated =
        postgresqlDistinctJoinSql("\"product_id\"", "FULL", "USING (\"product_id\")");
    assertThat(generated,
        isLinux("SELECT COALESCE(\"t2\".\"product_id\","
            + " \"product1\".\"product_id\") AS \"product_id\"\n"
            + "FROM (SELECT \"$cor0\".\"product_id\", \"t1\".\"EXPR$0\" AS \"mx\"\n"
            + "FROM \"foodmart\".\"product\" AS \"$cor0\"\n"
            + "LEFT JOIN LATERAL (SELECT MAX(\"product_id\") AS \"EXPR$0\"\n"
            + "FROM \"foodmart\".\"product\"\n"
            + "WHERE \"product_id\" = \"$cor0\".\"product_id\") AS \"t1\" ON TRUE) AS \"t2\"\n"
            + "FULL JOIN \"foodmart\".\"product\" AS \"product1\""
            + " ON \"t2\".\"product_id\" = \"product1\".\"product_id\"\n"
            + "WHERE EXISTS (SELECT 1\n"
            + "FROM (SELECT \"product_id\"\n"
            + "FROM \"foodmart\".\"product\") AS \"t3\"\n"
            + "WHERE \"t2\".\"product_id\" = \"t3\".\"product_id\")\n"
            + "GROUP BY COALESCE(\"t2\".\"product_id\","
            + " \"product1\".\"product_id\")"));
    assertPostgresqlSqlValid(generated);
  }

  @Test void testDistinctFullJoinOnKeepsSelectedSide() {
    final String condition = "ON pk.\"product_id\" = p2.\"product_id\"";
    final String generated =
        postgresqlDistinctJoinSql("pk.\"product_id\"", "FULL", condition);
    assertThat(
        generated, isLinux("SELECT \"t2\".\"product_id\"\n"
        + "FROM (SELECT \"$cor0\".\"product_id\", \"t1\".\"EXPR$0\" AS \"mx\"\n"
        + "FROM \"foodmart\".\"product\" AS \"$cor0\"\n"
        + "LEFT JOIN LATERAL (SELECT MAX(\"product_id\") AS \"EXPR$0\"\n"
        + "FROM \"foodmart\".\"product\"\n"
        + "WHERE \"product_id\" = \"$cor0\".\"product_id\") AS \"t1\" ON TRUE) AS \"t2\"\n"
        + "FULL JOIN \"foodmart\".\"product\" AS \"product1\""
        + " ON \"t2\".\"product_id\" = \"product1\".\"product_id\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (SELECT \"product_id\"\n"
        + "FROM \"foodmart\".\"product\") AS \"t3\"\n"
        + "WHERE \"t2\".\"product_id\" = \"t3\".\"product_id\")\n"
        + "GROUP BY \"t2\".\"product_id\""));
    assertPostgresqlSqlValid(generated);
  }

  @Test void testDistinctOverSemiJoinAndCorrelate() {
    final Function<RelBuilder, RelNode> relFn = b -> {
      final Holder<RexCorrelVariable> v = Holder.empty();
      b.values(new String[]{"id"}, 1)
          .variable(v::set);
      b.values(new String[]{"id"}, 1)
          .filter(
              b.equals(b.field("id"),
                  b.getRexBuilder().makeFieldAccess(v.get(), 0)));
      final RexNode correlateId = b.field(2, 0, 0);
      b.correlate(JoinRelType.INNER, v.get().id, correlateId);
      b.values(new String[]{"id"}, 1);
      final RexNode leftId = b.field(2, 0, 0);
      return b.join(JoinRelType.SEMI,
              b.equals(leftId, b.field(2, 1, 0)))
          .project(leftId)
          .distinct()
          .build();
    };
    final String generated = relFn(relFn).exec();
    assertThat(
        generated, isLinux("SELECT \"$cor0\".\"id\"\n"
        + "FROM (VALUES (1)) AS \"$cor0\" (\"id\"),\n"
        + "LATERAL (SELECT *\n"
        + "FROM (VALUES (1)) AS \"t0\" (\"id\")\n"
        + "WHERE \"id\" = \"$cor0\".\"id\") AS \"t1\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (VALUES (1)) AS \"t2\" (\"id\")\n"
        + "WHERE \"$cor0\".\"id\" = \"t2\".\"id\")\n"
        + "GROUP BY \"$cor0\".\"id\""));
    assertPostgresqlSqlValid(generated);
  }

  @Test void testDistinctOverNestedJoin() {
    final Function<RelBuilder, RelNode> relFn = b -> {
      b.scan("EMP");
      b.scan("EMP");
      b.join(JoinRelType.INNER,
          b.equals(b.field(2, 0, "EMPNO"), b.field(2, 1, "EMPNO")));
      b.scan("EMP");
      b.join(JoinRelType.INNER,
          b.equals(b.field(2, 0, 0), b.field(2, 1, "EMPNO")));
      b.scan("DEPT");
      final RexNode firstDeptNo = b.field(2, 0, 7);
      return b.join(JoinRelType.SEMI,
              b.equals(b.field(2, 0, 7), b.field(2, 1, "DEPTNO")))
          .project(firstDeptNo)
          .distinct()
          .build();
    };
    relFn(relFn).ok("SELECT \"EMP\".\"DEPTNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"EMP\" AS \"EMP0\""
        + " ON \"EMP\".\"EMPNO\" = \"EMP0\".\"EMPNO\"\n"
        + "INNER JOIN \"scott\".\"EMP\" AS \"EMP1\""
        + " ON \"EMP\".\"EMPNO\" = \"EMP1\".\"EMPNO\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM \"scott\".\"DEPT\"\n"
        + "WHERE \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\")\n"
        + "GROUP BY \"EMP\".\"DEPTNO\"");
  }

  @Test void testNotBetween() {
    Sql f = fixture().withConvertletTable(new SqlRexConvertletTable() {
      @Override public @Nullable SqlRexConvertlet get(SqlCall call) {
        // Override StandardConvertletTable::convertBetween to avoid converting SqlBetweenOperator
        if (call != null && call.getOperator() instanceof SqlBetweenOperator) {
          return StandardConvertletTable.INSTANCE::convertCall;
        }
        return StandardConvertletTable.INSTANCE.get(call);
      }
    });
    final String query1 = "SELECT empno FROM emp WHERE NOT (empno BETWEEN 1000 AND 2000)";
    final String expected1 = "SELECT \"EMPNO\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE CAST(\"EMPNO\" AS INTEGER) NOT BETWEEN ASYMMETRIC 1000 AND 2000";
    f.withSql(query1)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected1);

    final String query2 = "SELECT empno FROM emp WHERE NOT (empno BETWEEN SYMMETRIC 1000 AND 2000)";
    final String expected2 = "SELECT \"EMPNO\"\n"
        + "FROM \"SCOTT\".\"EMP\"\n"
        + "WHERE CAST(\"EMPNO\" AS INTEGER) NOT BETWEEN SYMMETRIC 1000 AND 2000";
    f.withSql(query2)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(expected2);
  }
  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7432">[CALCITE-7432]
   * NumberFormatException when convert `NaN` literal to sql</a>.
   *
   * <p>Tests support for all IEEE 754 floating-point special values:
   * NaN, positive/negative infinity, signed zero, and subnormal values.
   */
  @Test void testCastFloatingPointSpecialValuesToDouble() {
    // Test NaN
    sql("select cast('NaN' as DOUBLE)")
        .ok("SELECT *\n"
            + "FROM (VALUES (CAST('NaN' AS DOUBLE))) AS \"t\" (\"EXPR$0\")");

    // Test Positive Infinity
    sql("select cast('Infinity' as DOUBLE)")
        .ok("SELECT *\n"
            + "FROM (VALUES (CAST('Infinity' AS DOUBLE))) AS \"t\" (\"EXPR$0\")");

    // Test Negative Infinity
    sql("select cast('-Infinity' as DOUBLE)")
        .ok("SELECT *\n"
            + "FROM (VALUES (CAST('-Infinity' AS DOUBLE))) AS \"t\" (\"EXPR$0\")");

    // Test Negative Zero: must round-trip through a CAST, because a
    // SqlNumericLiteral cannot represent it
    sql("select cast('-0.0' as DOUBLE)")
        .ok("SELECT *\n"
            + "FROM (VALUES (CAST('-0.0' AS DOUBLE))) AS \"t\" (\"EXPR$0\")");

    // Test Subnormal values
    sql("select cast('1e-310' as DOUBLE)")
        .ok("SELECT *\n"
            + "FROM (VALUES (1.0E-310)) AS \"t\" (\"EXPR$0\")");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7428">[CALCITE-7428]
   * Support regexp function change regexp operator for Hive library</a>. */
  @Test void testRegexpWithHive() {
    final String query = "select \"brand_name\"\n"
        + "from \"product\" where REGEXP(\"brand_name\",'[a-zA-Z]') ";
    final String expectedHive = "SELECT `brand_name`\nFROM "
        + "`foodmart`.`product`\nWHERE (`brand_name` REGEXP '[a-zA-Z]')";
    final String expectedSpark = "SELECT `brand_name`\nFROM `foodmart`.`product`\n"
        + "WHERE REGEXP(`brand_name`, '[a-zA-Z]')";
    sql(query).withLibrary(SqlLibrary.HIVE).withHive().ok(expectedHive);
    sql(query).withLibrary(SqlLibrary.SPARK).withSpark().ok(expectedSpark);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7428">[CALCITE-7428]
   * Support regexp function change regexp operator for Hive library</a>. */
  @Test void testRegexpWithHiveIsNotNull() {
    final String query = "select \"brand_name\"\n"
        + "from \"product\" where REGEXP(\"brand_name\",'[a-zA-Z]') is not null ";
    final String expectedHive = "SELECT `brand_name`\nFROM "
        + "`foodmart`.`product`\nWHERE (`brand_name` REGEXP '[a-zA-Z]') IS NOT NULL";
    final String expectedSpark = "SELECT `brand_name`\nFROM `foodmart`.`product`\n"
        + "WHERE REGEXP(`brand_name`, '[a-zA-Z]') IS NOT NULL";
    sql(query).withLibrary(SqlLibrary.HIVE).withHive().ok(expectedHive);
    sql(query).withLibrary(SqlLibrary.SPARK).withSpark().ok(expectedSpark);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7428">[CALCITE-7428]
   * Support regexp function change regexp operator for Hive library</a>. */
  @Test void testSelectRegexpWithHiveIsNotNull() {
    final String query = "select REGEXP(\"brand_name\",'[a-zA-Z]') is not null \n"
        + "from \"product\"";
    final String expectedHive = "SELECT (`brand_name` REGEXP '[a-zA-Z]') IS NOT NULL\n"
        + "FROM `foodmart`.`product`";
    final String expectedSpark = "SELECT REGEXP(`brand_name`, '[a-zA-Z]') IS NOT NULL\n"
        + "FROM `foodmart`.`product`";
    sql(query).withLibrary(SqlLibrary.HIVE).withHive().ok(expectedHive);
    sql(query).withLibrary(SqlLibrary.SPARK).withSpark().ok(expectedSpark);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7505">[CALCITE-7505]
   * RelToSqlConverter fails to alias outer relation for correlated sub-queries in Filter</a>. */
  @Test void testExistsSubQueryAliasConflict() {
    final String sql =
        "select deptno, sum(sal) as total\n"
            + "from emp t\n"
            + "where exists (\n"
            + "  select * from dept t0\n"
            + "  where deptno = t.deptno\n"
            + ")\n"
            + "group by deptno";


    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(
            "SELECT \"DEPTNO\", SUM(\"SAL\") AS \"TOTAL\"\n"
                + "FROM \"SCOTT\".\"EMP\" AS \"EMP\"\n"
                + "WHERE EXISTS (SELECT *\n"
                + "FROM \"SCOTT\".\"DEPT\"\n"
                + "WHERE \"DEPTNO\" = \"EMP\".\"DEPTNO\")\n"
                + "GROUP BY \"DEPTNO\"");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7505">[CALCITE-7505]
   * RelToSqlConverter fails to alias outer relation for correlated sub-queries in Filter</a>. */
  @Test void testExistsSubQueryOverUnion() {
    final String sql =
        "SELECT *\n"
            + "FROM (\n"
            + "  SELECT deptno FROM emp\n"
            + "  UNION ALL\n"
            + "  SELECT deptno FROM dept\n"
            + ") u\n"
            + "WHERE EXISTS (\n"
            + "  SELECT 1\n"
            + "  FROM emp e\n"
            + "  WHERE e.deptno = u.deptno\n"
            + ")";

    sql(sql)
        .schema(CalciteAssert.SchemaSpec.JDBC_SCOTT)
        .ok(
            "SELECT *\n"
                + "FROM (SELECT \"DEPTNO\"\n"
                + "FROM \"SCOTT\".\"EMP\"\n"
                + "UNION ALL\n"
                + "SELECT \"DEPTNO\"\n"
                + "FROM \"SCOTT\".\"DEPT\") AS \"t1\"\n"
                + "WHERE EXISTS (SELECT *\n"
                + "FROM \"SCOTT\".\"EMP\"\n"
                + "WHERE \"DEPTNO\" = \"t1\".\"DEPTNO\")");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6578">[CALCITE-6578]
   * RelToSql throws exception when unparse TIMESTAMPDIFF function</a>. */
  @Test public void testTimestampDiff() {
    String query = "SELECT {fn TIMESTAMPDIFF(SQL_TSI_YEAR,"
        + "TIMESTAMP '2016-01-01 00:00:00', TIMESTAMP '2017-01-01 00:00:00')}";
    String expected = "SELECT CAST((TIMESTAMP '2017-01-01 00:00:00' -"
        + " TIMESTAMP '2016-01-01 00:00:00') AS INTEGER)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query).ok(expected);
  }

  /** Test case for TIMESTAMPDIFF with DATE arguments. */
  @Test void testTimestampdiff() {
    String query = "select TIMESTAMPDIFF(day,date '2029-05-06',date '2029-05-07')";
    String expected = "SELECT CAST((DATE '2029-05-07' - DATE '2029-05-06') AS INTEGER)\n"
        + "FROM (VALUES (0)) AS \"t\" (\"ZERO\")";
    sql(query).ok(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7883">[CALCITE-7883]
   * RelToSqlConverter strips outer alias in semi/anti join condition,
   * so unqualified column binds to the inner relation</a>. */
  @Test void testIntersectToSemiJoinKeepsOuterQualifier() {
    final String query = "select \"department_id\", \"supervisor_id\" from \"employee\"\n"
        + "intersect\n"
        + "select \"department_id\", \"department_id\" from \"department\"";

    final String expected = "SELECT \"department_id\", CAST(\"supervisor_id\" AS INTEGER) "
        + "AS \"supervisor_id\"\n"
        + "FROM \"foodmart\".\"employee\" AS \"t0\"\n"
        + "WHERE EXISTS (SELECT 1\n"
        + "FROM (SELECT \"department_id\", \"department_id\" AS \"department_id0\"\n"
        + "FROM \"foodmart\".\"department\") AS \"t1\"\n"
        + "WHERE \"t0\".\"department_id\" IS NOT DISTINCT FROM \"t1\".\"department_id\" "
        + "AND CAST(\"t0\".\"supervisor_id\" AS INTEGER) IS NOT DISTINCT FROM \"t1\".\"department_id0\")\n"
        + "GROUP BY \"department_id\", CAST(\"supervisor_id\" AS INTEGER)";
    sql(query)
        .optimize(RuleSets.ofList(CoreRules.INTERSECT_TO_SEMI_JOIN), null)
        .ok(expected);
  }
  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7883">[CALCITE-7883]
   * RelToSqlConverter strips the outer alias in an anti-join condition,
   * so an unqualified column is captured by the inner relation</a>. */
  @Test void testExceptToAntiJoinKeepsOuterQualifier() {
    final String query = "select \"department_id\", \"supervisor_id\" from \"employee\"\n"
        + "except\n"
        + "select \"department_id\", \"department_id\" from \"department\"";
    // condition qualifies the outer columns with the outer alias.
    final String expected = "SELECT \"department_id\", \"supervisor_id\"\n"
        + "FROM \"foodmart\".\"employee\" AS \"t\"\n"
        + "WHERE NOT EXISTS (SELECT 1\n"
        + "FROM (SELECT \"department_id\", \"department_id\" AS \"department_id0\"\n"
        + "FROM \"foodmart\".\"department\") AS \"t0\"\n"
        + "WHERE \"t\".\"department_id\" = \"t0\".\"department_id\" "
        + "AND \"t\".\"supervisor_id\" = \"t0\".\"department_id0\")\n"
        + "GROUP BY \"department_id\", \"supervisor_id\"";
    sql(query)
        .optimize(RuleSets.ofList(CoreRules.MINUS_TO_ANTI_JOIN), null)
        .ok(expected);
  }

  private static List<String> executeSorted(CalciteAssert.AssertQuery query) {
    final List<String> rows = new ArrayList<>();
    query.returns(rs -> {
      try {
        final String text = CalciteAssert.toString(rs);
        if (!text.isEmpty()) {
          Collections.addAll(rows, text.split("\n"));
          Collections.sort(rows);
        }
      } catch (SQLException e) {
        throw TestUtil.rethrow(e);
      }
    });
    return rows;
  }

  private static List<String> assertSameSqlResult(
      CalciteAssert.AssertThat scott, String originalSql,
      String generatedSql, int expectedRowCount) {
    final List<String> originalRows =
        executeSorted(scott.query(originalSql));
    assertThat(originalRows, hasSize(expectedRowCount));
    assertThat(executeSorted(scott.query(generatedSql)), is(originalRows));
    return originalRows;
  }

  /** In-memory {@code BONUS} table used when stock {@code SCOTT.BONUS} is
   * empty, leaving the shared HSQLDB database untouched. */
  private static class SeededBonusTable extends AbstractTable
      implements ScannableTable {
    @Override public RelDataType getRowType(RelDataTypeFactory typeFactory) {
      return typeFactory.builder()
          .add("ENAME", SqlTypeName.VARCHAR, 10).nullable(true)
          .add("JOB", SqlTypeName.VARCHAR, 9).nullable(true)
          .add("SAL", SqlTypeName.DECIMAL, 7, 2).nullable(true)
          .add("COMM", SqlTypeName.DECIMAL, 7, 2).nullable(true)
          .build();
    }

    @Override public Enumerable<@Nullable Object[]> scan(DataContext root) {
      return Linq4j.asEnumerable(
          ImmutableList.of(
              new @Nullable Object[]{"SMITH", "CLERK", new BigDecimal("200.00"),
                  new BigDecimal("50.00")},
              new @Nullable Object[]{"KING", "PRESIDENT",
                  new BigDecimal("500.00"), null},
              new @Nullable Object[]{"ALLEN", "SALESMAN",
                  new BigDecimal("100.00"), new BigDecimal("10.00")},
              new @Nullable Object[]{"NOBODY", "CLERK",
                  new BigDecimal("300.00"), new BigDecimal("0.00")}));
    }
  }

  private static CalciteAssert.AssertThat scottWithSeededBonus() {
    return CalciteAssert.that()
        .with(CalciteAssert.SchemaSpec.SCOTT)
        .with(connection -> {
          final SchemaPlus root =
              connection.unwrap(CalciteConnection.class).getRootSchema();
          final SchemaPlus scott =
              requireNonNull(root.subSchemas().get("scott"));
          scott.add("BONUS", new SeededBonusTable());
          return connection;
        });
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8069">[CALCITE-8069]
   * RelToSqlConverter should alias inner table when a JOIN ON sub-query shadows
   * an outer table</a>. */
  @Test void testCorrelatedSubQueryInJoinOnSelfTableLeft() {
    final String query = "SELECT e.empno\n"
        + "FROM emp AS e\n"
        + "INNER JOIN dept AS d\n"
        + "  ON e.deptno = d.deptno\n"
        + "  AND EXISTS (\n"
        + "    SELECT 1\n"
        + "    FROM emp AS e2\n"
        + "    WHERE e2.sal > e.sal\n"
        + "  )";
    // Aliasing the inner scan as "EMP0" prevents it from shadowing the outer
    // "EMP", so unqualified "SAL" binds to "EMP0" and "EMP"."SAL" binds to
    // the outer row. Without the alias, "SAL" > "EMP"."SAL" compares the inner
    // row to itself and returns 0 rows.
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (and MySQL 8.4.13 with ANSI_QUOTES): 13 rows vs. 0 unaliased.
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\""
        + " AND EXISTS (SELECT *\n"
        + "FROM \"scott\".\"EMP\" AS \"EMP0\"\n"
        + "WHERE \"SAL\" > \"EMP\".\"SAL\")";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    sql(expected)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    assertSameSqlResult(
        CalciteAssert.that().with(CalciteAssert.SchemaSpec.SCOTT),
        query, expected, 13);
  }

  @Test void testCorrelatedSubQueryInJoinOnSelfTableRight() {
    final String query = "SELECT e.empno\n"
        + "FROM emp AS e\n"
        + "INNER JOIN dept AS d\n"
        + "  ON e.deptno = d.deptno\n"
        + "  AND EXISTS (\n"
        + "    SELECT 1\n"
        + "    FROM dept AS d2\n"
        + "    WHERE d2.deptno < d.deptno\n"
        + "  )";
    // Aliasing the inner scan as "DEPT0" prevents it from shadowing the outer
    // "DEPT", so unqualified "DEPTNO" binds to "DEPT0" and "DEPT"."DEPTNO"
    // binds to the outer row (excluding dept 10).
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (and MySQL 8.4.13 with ANSI_QUOTES): 11 rows vs. 0 unaliased.
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\""
        + " AND EXISTS (SELECT *\n"
        + "FROM \"scott\".\"DEPT\" AS \"DEPT0\"\n"
        + "WHERE \"DEPTNO\" < \"DEPT\".\"DEPTNO\")";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    sql(expected)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    assertSameSqlResult(
        CalciteAssert.that().with(CalciteAssert.SchemaSpec.SCOTT),
        query, expected, 11);
  }

  @Test void testCorrelatedScalarSubQueryInLeftJoinOnSelfTable() {
    final String query = "SELECT e.empno, d.dname\n"
        + "FROM emp AS e\n"
        + "LEFT JOIN dept AS d\n"
        + "  ON e.deptno = d.deptno\n"
        + "  AND e.sal > (\n"
        + "    SELECT AVG(e2.sal)\n"
        + "    FROM emp AS e2\n"
        + "    WHERE e2.deptno = e.deptno\n"
        + "  )";
    // Aliasing the inner scan as "EMP0" keeps "DEPTNO" bound to "EMP0" and
    // "EMP"."DEPTNO" bound to the outer "EMP", computing the per-department
    // average rather than the whole-table average.
    // Verified verbatim on PostgreSQL 17.12, HSQLDB 2.7.2, and H2 2.4.240 (and
    // MySQL 8.4.13 with ANSI_QUOTES): 14 rows matching the original query,
    // differing from the unaliased query on 7499 (SALES vs. NULL) and 7782
    // (NULL vs. ACCOUNTING). DuckDB 1.5.6 rejects subqueries in non-inner joins.
    final String expected = "SELECT \"EMP\".\"EMPNO\", \"DEPT\".\"DNAME\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "LEFT JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\""
        + " AND \"EMP\".\"SAL\" > (SELECT AVG(\"SAL\")\n"
        + "FROM \"scott\".\"EMP\" AS \"EMP0\"\n"
        + "WHERE \"DEPTNO\" = \"EMP\".\"DEPTNO\")";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    sql(expected)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    final List<String> rows =
        assertSameSqlResult(
            CalciteAssert.that().with(CalciteAssert.SchemaSpec.SCOTT),
            query, expected, 14);
    // ALLEN (7499, 1600) beats dept 30 avg (1566.67) but not overall avg
    // (2073.21). CLARK (7782, 2450) is the reverse against dept 10 (2916.67).
    assertThat(rows, hasItem("EMPNO=7499; DNAME=SALES"));
    assertThat(rows, hasItem("EMPNO=7782; DNAME=null"));
  }

  @Test void testCorrelatedSubQueryInNestedJoinOnSelfTable() {
    final String query = "SELECT e.empno\n"
        + "FROM emp AS e\n"
        + "INNER JOIN dept AS d ON e.deptno = d.deptno\n"
        + "INNER JOIN bonus AS b\n"
        + "  ON e.ename = b.ename\n"
        + "  AND EXISTS (\n"
        + "    SELECT 1\n"
        + "    FROM emp AS e2\n"
        + "    WHERE e2.sal > e.sal\n"
        + "  )";
    // "EMP" lives inside the nested left join, so the inner scan still needs
    // "EMP0" to keep "SAL" bound to "EMP0" and "EMP"."SAL" bound to the outer
    // "EMP".
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (and MySQL 8.4.13 with ANSI_QUOTES): 0 rows on empty BONUS,
    // and 2 rows (7369, 7499) vs. 0 unaliased on the seeded BONUS rows above.
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\"\n"
        + "INNER JOIN \"scott\".\"BONUS\" ON \"EMP\".\"ENAME\" = \"BONUS\".\"ENAME\""
        + " AND EXISTS (SELECT *\n"
        + "FROM \"scott\".\"EMP\" AS \"EMP0\"\n"
        + "WHERE \"SAL\" > \"EMP\".\"SAL\")";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    sql(expected)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    final List<String> rows =
        assertSameSqlResult(scottWithSeededBonus(), query, expected, 2);
    assertThat(rows, is(ImmutableList.of("EMPNO=7369", "EMPNO=7499")));
  }

  @Test void testCorrelatedSubQueryInJoinOnNonConflictingTable() {
    final String query = "SELECT e.empno\n"
        + "FROM emp AS e\n"
        + "INNER JOIN dept AS d\n"
        + "  ON e.deptno = d.deptno\n"
        + "  AND EXISTS (\n"
        + "    SELECT 1\n"
        + "    FROM bonus AS b\n"
        + "    WHERE b.ename = e.ename\n"
        + "  )";
    // "BONUS" does not appear in the outer join, so no alias is added.
    // Unqualified "ENAME" binds to inner "BONUS" and "EMP"."ENAME" binds to
    // outer "EMP".
    // Verified verbatim on PostgreSQL 17.12, DuckDB 1.5.6, HSQLDB 2.7.2, and
    // H2 2.4.240 (and MySQL 8.4.13 with ANSI_QUOTES): 0 rows on empty BONUS,
    // and 3 rows (7369, 7499, 7839) on the seeded BONUS rows above.
    final String expected = "SELECT \"EMP\".\"EMPNO\"\n"
        + "FROM \"scott\".\"EMP\"\n"
        + "INNER JOIN \"scott\".\"DEPT\" ON \"EMP\".\"DEPTNO\" = \"DEPT\".\"DEPTNO\""
        + " AND EXISTS (SELECT *\n"
        + "FROM \"scott\".\"BONUS\"\n"
        + "WHERE \"ENAME\" = \"EMP\".\"ENAME\")";
    sql(query)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    sql(expected)
        .schema(CalciteAssert.SchemaSpec.SCOTT)
        .ok(expected);
    final List<String> rows =
        assertSameSqlResult(scottWithSeededBonus(), query, expected, 3);
    assertThat(rows,
        is(ImmutableList.of("EMPNO=7369", "EMPNO=7499", "EMPNO=7839")));
  }
}
