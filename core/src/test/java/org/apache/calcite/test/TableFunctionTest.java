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
package org.apache.calcite.test;

import org.apache.calcite.DataContext;
import org.apache.calcite.DataContexts;
import org.apache.calcite.adapter.enumerable.CallImplementor;
import org.apache.calcite.adapter.enumerable.NullPolicy;
import org.apache.calcite.adapter.enumerable.RexImpTable;
import org.apache.calcite.adapter.java.AbstractQueryableTable;
import org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.AbstractEnumerable;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Enumerator;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.QueryProvider;
import org.apache.calcite.linq4j.Queryable;
import org.apache.calcite.linq4j.function.Parameter;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.linq4j.tree.Primitive;
import org.apache.calcite.linq4j.tree.Types;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.schema.ImplementableFunction;
import org.apache.calcite.schema.QueryableTable;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.TableFunction;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.schema.impl.ReflectiveFunctionBase;
import org.apache.calcite.schema.impl.TableFunctionImpl;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlOperatorTables;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.Smalls;
import org.apache.calcite.util.TestUtil;

import com.google.common.collect.ImmutableList;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Type;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Tests for user-defined table functions.
 *
 * @see UdfTest
 * @see Smalls
 */
class TableFunctionTest {
  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInput() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"echo\"("
            + "cursor(select * from (values (1), (2)) as t(n))))")
        .returnsUnordered("N=1", "N=2");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputCustomTableFunction() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"customAdd\"(10,"
            + "cursor(select n as x from (values (1), (2)) as t(n))))")
        .returnsUnordered("X=11", "X=12");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputNamedArguments() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"add\"("
            + "\"input\" => cursor(select n as x from (values (1), (2)) as t(n)), "
            + "\"offset\" => 10))")
        .returnsUnordered("X=11", "X=12");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputNamedArgumentsReversed() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"add\"("
            + "\"offset\" => 10, "
            + "\"input\" => cursor(select n as x from (values (1), (2)) as t(n))))")
        .returnsUnordered("X=11", "X=12");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputNull() {
    for (boolean typeCoercion : new boolean[] {false, true}) {
      withCursorFunctions()
          .with(CalciteConnectionProperty.TYPE_COERCION, typeCoercion)
          .query("select * from table(\"s\".\"echo\"(null))")
          .failsAtValidation("Argument 1 of function 'echo' must be CURSOR(query)");
    }
    withCursorFunctions()
        .query("select * from table(\"s\".\"concat\"("
            + "cursor(select * from (values (1)) as t(n)), null))")
        .failsAtValidation("Argument 2 of function 'concat' must be CURSOR(query)");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputRejectsNumber() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"echo\"(42))")
        .failsAtValidation("No match found for function signature echo(<NUMERIC>)");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputRejectsString() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"echo\"('abc'))")
        .failsAtValidation("No match found for function signature echo(<CHARACTER>)");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputRejectedForIntegerParameter() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"add\"("
            + "cursor(select * from (values (1)) as t(n)),"
            + "cursor(select * from (values (2)) as t(n))))")
        .failsAtValidation("No match found for function signature add(<CURSOR>, <CURSOR>)");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputRequiresJavaTypeFactory() throws Exception {
    final RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    final CalciteSchema rootSchema = CalciteSchema.createRootSchema(false);
    rootSchema.plus().add("echo", TableFunctionImpl.create(CursorTable.class));
    final CalciteCatalogReader catalogReader =
        new CalciteCatalogReader(rootSchema, ImmutableList.of(), typeFactory,
            CalciteConnectionConfig.DEFAULT);
    final SqlValidator validator =
        SqlValidatorUtil.newValidator(
            SqlOperatorTables.chain(SqlStdOperatorTable.instance(), catalogReader),
            catalogReader, typeFactory, SqlValidator.Config.DEFAULT);
    final SqlNode query = SqlParser.create("select * from table(\"echo\"("
        + "cursor(select * from (values (1)) as t(n))))").parseQuery();
    final CalciteContextException exception =
        assertThrows(CalciteContextException.class, () -> validator.validate(query));
    assertThat(exception.getMessage(),
        containsString("Function 'echo' requires a JavaTypeFactory for CURSOR arguments"));
  }

  private CalciteAssert.AssertThat withCursorFunctions() {
    return CalciteAssert.that()
        .withSchema("s", new AbstractSchema())
        .with(connection -> {
          final SchemaPlus schema = connection.unwrap(CalciteConnection.class)
              .getRootSchema().subSchemas().get("s");
          schema.add("echo", TableFunctionImpl.create(CursorTable.class));
          schema.add("customAdd", new CustomCursorTableFunction());
          schema.add("queryable", TableFunctionImpl.create(CursorTable.class, "queryable"));
          schema.add("add", TableFunctionImpl.create(CursorTable.class, "add"));
          schema.add("concat", TableFunctionImpl.create(CursorTable.class, "concat"));
          schema.add("byName", TableFunctionImpl.create(CursorTable.class, "byName"));
          schema.add("temporalMillis",
              TableFunctionImpl.create(CursorTable.class, "temporalMillis"));
          return connection;
        });
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputMultipleColumns() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"echo\"("
            + "cursor(select * from (values (1, 'a'), (2, 'b')) as t(n, s))))")
        .returnsUnordered("N=1; S=a", "N=2; S=b");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputTemporalValuesInNonUtcTimeZone() {
    withCursorFunctions()
        .with(CalciteConnectionProperty.TIME_ZONE, "America/Los_Angeles")
        .query("select * from table(\"s\".\"temporalMillis\"("
            + "cursor(select * from (values"
            + " (date '2024-01-15', timestamp '2024-01-15 00:30:00'),"
            + " (date '2024-07-15', timestamp '2024-07-15 00:30:00')) as t(d, ts))))")
        .returnsUnordered(
            "D=" + Instant.parse("2024-01-15T08:00:00Z").toEpochMilli()
                + "; TS=" + Instant.parse("2024-01-15T08:30:00Z").toEpochMilli(),
            "D=" + Instant.parse("2024-07-15T07:00:00Z").toEpochMilli()
                + "; TS=" + Instant.parse("2024-07-15T07:30:00Z").toEpochMilli());
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputColumnAlias() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"byName\"("
            + "cursor(select n as x from (values (1), (2)) as t(n)), 'X'))")
        .returnsUnordered("X=1", "X=2");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputQueryableTable() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"queryable\"("
            + "cursor(select * from (values (1, 'a'), (2, 'b')) as t(n, s))))")
        .returnsUnordered("N=1; S=a", "N=2; S=b");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputEmpty() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"echo\"("
            + "cursor(select * from (values (1)) as t(n) where n < 0)))")
        .returnsCount(0);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputScalarQuery() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"add\"("
            + "cursor(select * from (values (1), (2)) as t(n)),"
            + " (select max(x) from (values (10), (20)) as d(x))))")
        .returnsUnordered("N=21", "N=22");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputMultipleCursors() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"concat\"("
            + "cursor(select * from (values (1), (2)) as t(n)),"
            + "cursor(select * from (values (3), (4)) as t(n))))")
        .returnsUnordered("N=1", "N=2", "N=3", "N=4");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputNestedAndNull() {
    withCursorFunctions()
        .query("select * from table(\"s\".\"echo\"(cursor("
            + "select * from table(\"s\".\"echo\"(cursor("
            + "select * from (values (1), (cast(null as integer))) as t(n)))))))")
        .returnsUnordered("N=1", "N=null");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void testCursorInputPrepared() throws Exception {
    withCursorFunctions().doWithConnection(connection -> {
      try (PreparedStatement statement =
          connection.prepareStatement("select * from table(\"s\".\"echo\"("
              + "cursor(select * from (values (1), (2)) as t(n) where n > ?)))")) {
        statement.setInt(1, 0);
        try (ResultSet result = statement.executeQuery()) {
          assertThat(CalciteAssert.toString(result), equalTo("N=1\nN=2\n"));
        }
        statement.setInt(1, 1);
        try (ResultSet result = statement.executeQuery()) {
          assertThat(CalciteAssert.toString(result), equalTo("N=2\n"));
        }
      } catch (SQLException e) {
        throw TestUtil.rethrow(e);
      }
    });
  }

  /** Table function with a ResultSet parameter, independent of {@link TableFunctionImpl}. */
  public static class CustomCursorTableFunction implements TableFunction, ImplementableFunction {
    @Override public List<FunctionParameter> getParameters() {
      return ReflectiveFunctionBase.builder()
          .add(Integer.class, "offset")
          .add(ResultSet.class, "input")
          .build();
    }

    @Override public RelDataType getRowType(RelDataTypeFactory typeFactory,
        List<? extends @Nullable Object> arguments) {
      return CursorTable.eval((ResultSet) arguments.get(1)).getRowType(typeFactory);
    }

    @Override public Type getElementType(List<? extends @Nullable Object> arguments) {
      return Object[].class;
    }

    @Override public CallImplementor getImplementor() {
      return RexImpTable.createImplementor(
          (translator, call, operands) ->
              Expressions.call(
                  Expressions.call(CursorTable.class, "add",
                      operands.get(1), Expressions.box(operands.get(0))),
                  "scan", translator.getRoot()),
          NullPolicy.NONE, false);
    }
  }

  /** Java table function that receives its cursor arguments as result sets. */
  public static class CursorTable extends AbstractTable implements ScannableTable {
    private final ResultSet input;

    private CursorTable(ResultSet input) {
      this.input = input;
    }

    public static ScannableTable eval(ResultSet input) {
      return new CursorTable(input);
    }

    public static ScannableTable byName(ResultSet input, String columnName) {
      return new CursorTable(input) {
        @Override public Enumerable<Object[]> scan(DataContext root) {
          return super.scan(root).select(row -> {
            try {
              assertThat(input.getObject(columnName), equalTo(row[0]));
              return row;
            } catch (SQLException e) {
              throw TestUtil.rethrow(e);
            }
          });
        }
      };
    }

    public static QueryableTable queryable(ResultSet input) {
      return new AbstractQueryableTable(Object[].class) {
        @Override public RelDataType getRowType(RelDataTypeFactory typeFactory) {
          return new CursorTable(input).getRowType(typeFactory);
        }

        @Override public <T> Queryable<T> asQueryable(QueryProvider provider,
            SchemaPlus schema, String tableName) {
          return (Queryable<T>) new CursorTable(input).scan(DataContexts.EMPTY).asQueryable();
        }
      };
    }

    public static ScannableTable add(@Parameter(name = "input") ResultSet input,
        @Parameter(name = "offset") Integer offset) {
      return new CursorTable(input) {
        @Override public Enumerable<Object[]> scan(DataContext root) {
          return super.scan(root).select(row -> new Object[] {(Integer) row[0] + offset});
        }
      };
    }

    public static ScannableTable concat(ResultSet first, ResultSet second) {
      return new CursorTable(first) {
        @Override public Enumerable<Object[]> scan(DataContext root) {
          return super.scan(root).concat(new CursorTable(second).scan(root));
        }
      };
    }

    public static ScannableTable temporalMillis(ResultSet input) {
      return new CursorTable(input) {
        @Override public RelDataType getRowType(RelDataTypeFactory typeFactory) {
          return typeFactory.builder()
              .add("D", SqlTypeName.BIGINT)
              .add("TS", SqlTypeName.BIGINT)
              .build();
        }

        @Override public Enumerable<Object[]> scan(DataContext root) {
          return super.scan(root).select(row -> {
            try {
              return new Object[] {
                  input.getDate(1).getTime(), input.getTimestamp(2).getTime()};
            } catch (SQLException e) {
              throw TestUtil.rethrow(e);
            }
          });
        }
      };
    }

    @Override public RelDataType getRowType(RelDataTypeFactory typeFactory) {
      final RelDataTypeFactory.Builder builder = typeFactory.builder();
      try {
        final java.sql.ResultSetMetaData metadata = input.getMetaData();
        for (int i = 1; i <= metadata.getColumnCount(); i++) {
          final SqlTypeName type = SqlTypeName.getNameForJdbcType(metadata.getColumnType(i));
          final RelDataType columnType = type.allowsPrecNoScale()
              ? typeFactory.createSqlType(type, metadata.getPrecision(i))
              : typeFactory.createSqlType(type);
          builder.add(metadata.getColumnLabel(i), columnType)
              .nullable(metadata.isNullable(i) != java.sql.ResultSetMetaData.columnNoNulls);
        }
        return builder.build();
      } catch (SQLException e) {
        throw TestUtil.rethrow(e);
      }
    }

    @Override public Enumerable<Object[]> scan(DataContext root) {
      return new AbstractEnumerable<Object[]>() {
        @Override public Enumerator<Object[]> enumerator() {
          final int columnCount;
          try {
            columnCount = input.getMetaData().getColumnCount();
          } catch (SQLException e) {
            throw TestUtil.rethrow(e);
          }
          return new Enumerator<Object[]>() {
            @Override public Object[] current() {
              try {
                final Object[] row = new Object[columnCount];
                for (int i = 0; i < row.length; i++) {
                  row[i] = input.getObject(i + 1);
                }
                return row;
              } catch (SQLException e) {
                throw TestUtil.rethrow(e);
              }
            }

            @Override public boolean moveNext() {
              try {
                return input.next();
              } catch (SQLException e) {
                throw TestUtil.rethrow(e);
              }
            }

            @Override public void reset() {
              throw new UnsupportedOperationException();
            }

            @Override public void close() {
              // The engine owns and closes the input ResultSet.
            }
          };
        }
      };
    }
  }

  private CalciteAssert.AssertThat with() {
    final String c = Smalls.class.getName();
    final String m = Smalls.MULTIPLICATION_TABLE_METHOD.getName();
    final String m2 = Smalls.FIBONACCI_TABLE_METHOD.getName();
    final String m3 = Smalls.FIBONACCI_LIMIT_TABLE_METHOD.getName();
    final String m4 = Smalls.SCALAR_QUERY_ARGUMENTS_TABLE_METHOD.getName();
    final String m5 =
        Smalls.SCALAR_QUERY_ARGUMENTS_TABLE_WITHOUT_COLUMN_METHOD.getName();
    return CalciteAssert.model("{\n"
        + "  version: '1.0',\n"
        + "   schemas: [\n"
        + "     {\n"
        + "       name: 's',\n"
        + "       functions: [\n"
        + "         {\n"
        + "           name: 'multiplication',\n"
        + "           className: '" + c + "',\n"
        + "           methodName: '" + m + "'\n"
        + "         }, {\n"
        + "           name: 'fibonacci',\n"
        + "           className: '" + c + "',\n"
        + "           methodName: '" + m2 + "'\n"
        + "         }, {\n"
        + "           name: 'fibonacci2',\n"
        + "           className: '" + c + "',\n"
        + "           methodName: '" + m3 + "'\n"
        + "         }, {\n"
        + "           name: 'scalar_query_arguments',\n"
        + "           className: '" + c + "',\n"
        + "           methodName: '" + m4 + "'\n"
        + "         }, {\n"
        + "           name: 'scalar_query_arguments_without_column',\n"
        + "           className: '" + c + "',\n"
        + "           methodName: '" + m5 + "'\n"
        + "         }\n"
        + "       ]\n"
        + "     }\n"
        + "   ]\n"
        + "}")
        .withDefaultSchema("s");
  }

  /**
   * Tests a table function with literal arguments.
   */
  @Test void testTableFunction() throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_METHOD);
      schema.add("GenerateStrings", table);
      final String sql = "select *\n"
          + "from table(\"s\".\"GenerateStrings\"(5)) as t(n, c)\n"
          + "where char_length(c) > 3";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      assertThat(CalciteAssert.toString(resultSet),
          equalTo("N=4; C=abcd\n"));
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7845">[CALCITE-7845]
   * Fix UDF/UDTF overload resolution with generic parameter types</a>. */
  @Test void testTableFunctionOverloadedWithObject() {
    final ImmutableList<Class<?>> types =
        ImmutableList.of(Object.class, String.class, Timestamp.class);
    for (List<Class<?>> order : ImmutableList.of(types, types.reverse())) {
      final CalciteAssert.AssertThat with = CalciteAssert.that().with(connection -> {
        final SchemaPlus schema = connection.unwrap(CalciteConnection.class).getRootSchema()
            .add("s", new AbstractSchema());
        for (Class<?> type : order) {
          schema.add(
              "F", TableFunctionImpl.create(
              Types.lookupMethod(Smalls.GenericOverloadFunction.class,
                  "table", String.class, type)));
        }
        return connection;
      });
      with.query("select count(*) from table(\"s\".f('x', 'text'))").returnsValue("1");
      with.query("select count(*) from table(\"s\".f('x', localtimestamp))")
          .returnsValue("2");
      with.query("select count(*) from table(\"s\".f('x', true))").returnsValue("3");
      with.query("select count(*) from table(\"s\".f('x', cast(null as timestamp)))")
          .returnsValue("2");
      with.query("select count(*) from table(\"s\".f(\n"
          + "\"value\" => localtimestamp, \"label\" => 'x'))")
          .returnsValue("2");
      with.query("select count(*) from table(\"s\".f('x', cast(? as timestamp)))")
          .consumesPreparedStatement(
              p -> p.setTimestamp(1,
              Timestamp.valueOf("2024-01-02 03:04:05")))
          .returnsValue("2");
    }
  }

  /**
   * Tests correlated subquery with 2 identical params is being processed correctly.
   */
  @Test void testInterpretFunctionWithInitializer() throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.DUMMY_TABLE_METHOD_WITH_TWO_PARAMS);
      final String callMethodName = Smalls.DUMMY_TABLE_METHOD_WITH_TWO_PARAMS.getName();
      schema.add(callMethodName, table);
      final String sql = "select x, (select * from table (\"s\".\"" + callMethodName + "\"(x, x))) "
          + "from (values (2), (4)) as t (x)";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      assertThat(CalciteAssert.toString(resultSet),
          equalTo("X=2; EXPR$1=null\nX=4; EXPR$1=null\n"));
    }
  }

  @Test void testTableFunctionWithArrayParameter() throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_OF_INPUT_SIZE_METHOD);
      schema.add("GenerateStringsOfInputSize", table);
      final String sql = "select *\n"
          + "from table(\"s\".\"GenerateStringsOfInputSize\"(ARRAY[5,4,3,1,2])) as t(n, c)\n"
          + "where char_length(c) > 3";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      assertThat(CalciteAssert.toString(resultSet),
          equalTo("N=4; C=abcd\n"));
    }
  }

  @Test void testTableFunctionWithMapParameter() throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_OF_INPUT_MAP_SIZE_METHOD);
      schema.add("GenerateStringsOfInputMapSize", table);
      final String sql = "select *\n"
          + "from table(\"s\".\"GenerateStringsOfInputMapSize\"(Map[5,4,3,1])) as t(n, c)\n"
          + "where char_length(c) > 0";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      assertThat(CalciteAssert.toString(resultSet),
          equalTo("N=1; C=a\n"));
    }
  }

  /**
   * Tests a table function that implements {@link ScannableTable} and returns
   * a single column.
   */
  @Test void testScannableTableFunction() throws SQLException {
    Connection connection = DriverManager.getConnection("jdbc:calcite:");
    CalciteConnection calciteConnection =
        connection.unwrap(CalciteConnection.class);
    SchemaPlus rootSchema = calciteConnection.getRootSchema();
    SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
    final TableFunction table = TableFunctionImpl.create(Smalls.MAZE_METHOD);
    schema.add("Maze", table);
    final String sql = "select *\n"
        + "from table(\"s\".\"Maze\"(5, 3, 1))";
    ResultSet resultSet = connection.createStatement().executeQuery(sql);
    final String result = "S=abcde\n"
        + "S=xyz\n"
        + "S=generate(w=5, h=3, s=1)\n";
    assertThat(CalciteAssert.toString(resultSet), is(result));
  }

  /** Tests set operations between one-column table functions and tables. */
  @Test void testOneColumnTableFunctionSetOperations() throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:");
         Statement statement = connection.createStatement()) {
      final SchemaPlus schema = connection.unwrap(CalciteConnection.class)
          .getRootSchema().add("s", new AbstractSchema());
      schema.add("numbers_fn", TableFunctionImpl.create(NumbersTable.class, "numbers"));
      schema.add("numbers_table", new NumbersTable(2, 3));

      final String function = "SELECT n FROM TABLE(\"s\".\"numbers_fn\"())";
      final String table = "SELECT n FROM \"s\".\"numbers_table\"";
      assertThat(CalciteAssert.toString(statement.executeQuery(function + " EXCEPT " + table)),
          is("N=1\n"));
      assertThat(CalciteAssert.toString(statement.executeQuery(table + " EXCEPT " + function)),
          is("N=3\n"));
      assertThat(
          CalciteAssert.toString(
              statement.executeQuery(function + " UNION " + table + " ORDER BY n")),
          is("N=1\nN=2\nN=3\n"));
      assertThat(
          CalciteAssert.toString(
              statement.executeQuery(table + " UNION " + function + " ORDER BY n")),
          is("N=1\nN=2\nN=3\n"));
      assertThat(CalciteAssert.toString(statement.executeQuery(function + " INTERSECT " + table)),
          is("N=2\n"));
      assertThat(CalciteAssert.toString(statement.executeQuery(table + " INTERSECT " + function)),
          is("N=2\n"));
    }
  }

  /** A one-column table whose rows are arrays, used as a table and a function. */
  public static class NumbersTable extends AbstractTable implements ScannableTable {
    private final Object[][] rows;

    NumbersTable(int... values) {
      rows = new Object[values.length][1];
      for (int i = 0; i < values.length; i++) {
        rows[i][0] = values[i];
      }
    }

    public static ScannableTable numbers() {
      return new NumbersTable(1, 2);
    }

    @Override public RelDataType getRowType(RelDataTypeFactory typeFactory) {
      return typeFactory.builder().add("N", SqlTypeName.INTEGER).build();
    }

    @Override public Enumerable<@Nullable Object[]> scan(DataContext root) {
      return Linq4j.asEnumerable(rows);
    }
  }

  /** As {@link #testScannableTableFunction()} but with named parameters. */
  @Test void testScannableTableFunctionWithNamedParameters()
      throws SQLException {
    Connection connection = DriverManager.getConnection("jdbc:calcite:");
    CalciteConnection calciteConnection =
        connection.unwrap(CalciteConnection.class);
    SchemaPlus rootSchema = calciteConnection.getRootSchema();
    SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
    final TableFunction table = TableFunctionImpl.create(Smalls.MAZE2_METHOD);
    schema.add("Maze", table);
    final String sql = "select *\n"
        + "from table(\"s\".\"Maze\"(5, 3, 1))";
    final Statement statement = connection.createStatement();
    ResultSet resultSet = statement.executeQuery(sql);
    final String result = "S=abcde\n"
        + "S=xyz\n";
    assertThat(CalciteAssert.toString(resultSet),
        is(result + "S=generate2(w=5, h=3, s=1)\n"));

    final String sql2 = "select *\n"
        + "from table(\"s\".\"Maze\"(WIDTH => 5, HEIGHT => 3, SEED => 1))";
    resultSet = statement.executeQuery(sql2);
    assertThat(CalciteAssert.toString(resultSet),
        is(result + "S=generate2(w=5, h=3, s=1)\n"));

    final String sql3 = "select *\n"
        + "from table(\"s\".\"Maze\"(HEIGHT => 3, WIDTH => 5))";
    resultSet = statement.executeQuery(sql3);
    assertThat(CalciteAssert.toString(resultSet),
        is(result + "S=generate2(w=5, h=3, s=null)\n"));
    connection.close();
  }

  /** As {@link #testScannableTableFunction()} but with named parameters. */
  @Test void testMultipleScannableTableFunctionWithNamedParameters()
      throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:");
         Statement statement = connection.createStatement()) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table1 = TableFunctionImpl.create(Smalls.MAZE_METHOD);
      schema.add("Maze", table1);
      final TableFunction table2 = TableFunctionImpl.create(Smalls.MAZE2_METHOD);
      schema.add("Maze", table2);
      final TableFunction table3 = TableFunctionImpl.create(Smalls.MAZE3_METHOD);
      schema.add("Maze", table3);
      final String sql = "select *\n"
          + "from table(\"s\".\"Maze\"(5, 3, 1))";
      ResultSet resultSet = statement.executeQuery(sql);
      final String result = "S=abcde\n"
          + "S=xyz\n";
      assertThat(CalciteAssert.toString(resultSet),
          is(result + "S=generate(w=5, h=3, s=1)\n"));

      final String sql2 = "select *\n"
          + "from table(\"s\".\"Maze\"(WIDTH => 5, HEIGHT => 3, SEED => 1))";
      resultSet = statement.executeQuery(sql2);
      assertThat(CalciteAssert.toString(resultSet),
          is(result + "S=generate2(w=5, h=3, s=1)\n"));

      final String sql3 = "select *\n"
          + "from table(\"s\".\"Maze\"(HEIGHT => 3, WIDTH => 5))";
      resultSet = statement.executeQuery(sql3);
      assertThat(CalciteAssert.toString(resultSet),
          is(result + "S=generate2(w=5, h=3, s=null)\n"));

      final String sql4 = "select *\n"
          + "from table(\"s\".\"Maze\"(FOO => 'a'))";
      resultSet = statement.executeQuery(sql4);
      assertThat(CalciteAssert.toString(resultSet),
          is(result + "S=generate3(foo=a)\n"));
    }
  }

  /**
   * Tests a table function that returns different row type based on
   * actual call arguments.
   */
  @Test void testTableFunctionDynamicStructure() throws SQLException {
    Connection connection = getConnectionWithMultiplyFunction();
    final PreparedStatement ps = connection.prepareStatement("select *\n"
        + "from table(\"s\".\"multiplication\"(4, 3, ?))\n");
    ps.setInt(1, 100);
    ResultSet resultSet = ps.executeQuery();
    assertThat(CalciteAssert.toString(resultSet),
        equalTo("row_name=row 0; c1=101; c2=102; c3=103; c4=104\n"
            + "row_name=row 1; c1=102; c2=104; c3=106; c4=108\n"
            + "row_name=row 2; c1=103; c2=106; c3=109; c4=112\n"));
  }

  /**
   * Tests that non-nullable arguments of a table function must be provided
   * as literals.
   */
  @Disabled("SQLException does not include message from nested exception")
  @Test void testTableFunctionNonNullableMustBeLiterals()
      throws SQLException {
    Connection connection = getConnectionWithMultiplyFunction();
    try {
      final PreparedStatement ps = connection.prepareStatement("select *\n"
          + "from table(\"s\".\"multiplication\"(?, 3, 100))\n");
      ps.setInt(1, 100);
      ResultSet resultSet = ps.executeQuery();
      fail("Should fail, got " + resultSet);
    } catch (SQLException e) {
      assertThat(e.getMessage(),
          containsString("Wrong arguments for table function 'public static "
              + "org.apache.calcite.schema.QueryableTable "
              + "org.apache.calcite.test.JdbcTest"
              + ".multiplicationTable(int,int,java.lang.Integer)'"
              + " call. Expected '[int, int, class"
              + "java.lang.Integer]', actual '[null, 3, 100]'"));
    }
  }

  private Connection getConnectionWithMultiplyFunction() throws SQLException {
    Connection connection =
        DriverManager.getConnection("jdbc:calcite:");
    CalciteConnection calciteConnection =
        connection.unwrap(CalciteConnection.class);
    SchemaPlus rootSchema = calciteConnection.getRootSchema();
    SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
    final TableFunction table =
        TableFunctionImpl.create(Smalls.MULTIPLICATION_TABLE_METHOD);
    schema.add("multiplication", table);
    return connection;
  }

  /**
   * Tests a table function that takes cursor input.
   */
  @Disabled("CALCITE-5309")
  @Test void testTableFunctionCursorInputs() throws SQLException {
    try (Connection connection =
             DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_METHOD);
      schema.add("GenerateStrings", table);
      final TableFunction add =
          TableFunctionImpl.create(Smalls.PROCESS_CURSOR_METHOD);
      schema.add("process", add);
      final PreparedStatement ps = connection.prepareStatement("select *\n"
          + "from table(\"s\".\"process\"(2,\n"
          + "cursor(select * from table(\"s\".\"GenerateStrings\"(?)))\n"
          + ")) as t(u)\n"
          + "where u > 3");
      ps.setInt(1, 5);
      ResultSet resultSet = ps.executeQuery();
      // GenerateStrings returns 0..4, then 2 is added (process function),
      // thus 2..6, finally where u > 3 leaves just 4..6
      assertThat(CalciteAssert.toString(resultSet),
          equalTo("u=4\n"
              + "u=5\n"
              + "u=6\n"));
    }
  }

  /**
   * Tests a table function that takes multiple cursor inputs.
   */
  @Disabled("CALCITE-5309")
  @Test void testTableFunctionCursorsInputs() throws SQLException {
    try (Connection connection = getConnectionWithMultiplyFunction()) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.subSchemas().get("s");
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_METHOD);
      schema.add("GenerateStrings", table);
      final TableFunction add =
          TableFunctionImpl.create(Smalls.PROCESS_CURSORS_METHOD);
      schema.add("process", add);
      final PreparedStatement ps = connection.prepareStatement("select *\n"
          + "from table(\"s\".\"process\"(2,\n"
          + "cursor(select * from table(\"s\".\"multiplication\"(5,5,0))),\n"
          + "cursor(select * from table(\"s\".\"GenerateStrings\"(?)))\n"
          + ")) as t(u)\n"
          + "where u > 3");
      ps.setInt(1, 5);
      ResultSet resultSet = ps.executeQuery();
      // GenerateStrings produce 0..4
      // multiplication produce 1..5
      // process sums and adds 2
      // sum is 2 + 1..9 == 3..9
      assertThat(CalciteAssert.toString(resultSet),
          equalTo("u=4\n"
              + "u=5\n"
              + "u=6\n"
              + "u=7\n"
              + "u=8\n"
              + "u=9\n"));
    }
  }

  /** Tests a query with a table function in the FROM clause.
   *
   * @see Smalls#multiplicationTable */
  @Test void testUserDefinedTableFunction() {
    final String q = "select *\n"
        + "from table(\"s\".\"multiplication\"(2, 3, 100))\n";
    with().query(q)
        .returnsUnordered(
            "row_name=row 0; c1=101; c2=102",
            "row_name=row 1; c1=102; c2=104",
            "row_name=row 2; c1=103; c2=106");
  }

  @Test void testTableFunctionWithScalarQueryLiteralAndColumnArguments() {
    final String sql = "select d.n as outer_value,\n"
        + "  f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value,\n"
        + "  f.\"column_value\" as column_value\n"
        + "from (values (100), (200)) as d(n)\n"
        + "cross join lateral table(\"s\".\"scalar_query_arguments\"(\n"
        + "  (select 10), 20, d.n)) as f";
    with().query(sql)
        .returnsUnordered(
            "OUTER_VALUE=100; SCALAR_VALUE=10; LITERAL_VALUE=20; COLUMN_VALUE=100",
            "OUTER_VALUE=200; SCALAR_VALUE=10; LITERAL_VALUE=20; COLUMN_VALUE=200");
  }

  @Test void testTableFunctionWithScalarQueriesAndColumnArguments() {
    final String sql = "select d.n as outer_value,\n"
        + "  f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value,\n"
        + "  f.\"column_value\" as column_value\n"
        + "from (values (100), (200)) as d(n)\n"
        + "cross join lateral table(\"s\".\"scalar_query_arguments\"(\n"
        + "  (select 10), (select 20), d.n)) as f";
    with().query(sql)
        .returnsUnordered(
            "OUTER_VALUE=100; SCALAR_VALUE=10; LITERAL_VALUE=20; COLUMN_VALUE=100",
            "OUTER_VALUE=200; SCALAR_VALUE=10; LITERAL_VALUE=20; COLUMN_VALUE=200");
  }

  @Test void testTableFunctionWithScalarQueryAndLiteralArguments() {
    final String sql = "select f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value\n"
        + "from table(\"s\".\"scalar_query_arguments_without_column\"(\n"
        + "  (select 10), 20)) as f";
    with().query(sql)
        .returnsUnordered("SCALAR_VALUE=10; LITERAL_VALUE=20");
  }

  @Test void testTableFunctionWithEmptyScalarQuery() {
    final String sql = "select f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value\n"
        + "from table(\"s\".\"scalar_query_arguments_without_column\"(\n"
        + "  (select v from (values (10)) as q(v) where v < 0), 20)) as f";
    with().query(sql)
        .returnsUnordered("SCALAR_VALUE=null; LITERAL_VALUE=20");
  }

  @Test void testTableFunctionWithMultiRowScalarQuery() {
    final String sql = "select *\n"
        + "from table(\"s\".\"scalar_query_arguments_without_column\"(\n"
        + "  (select v from (values (10), (20)) as q(v)), 20))";
    with().query(sql)
        .throws_("more than one value in agg SINGLE_VALUE");
  }

  @Test void testTableFunctionWithCorrelatedScalarQueryAndLiteralArguments() {
    final String sql = "select d.n as outer_value,\n"
        + "  f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value\n"
        + "from (values (100), (200)) as d(n)\n"
        + "cross join lateral table(\"s\".\"scalar_query_arguments_without_column\"(\n"
        + "  (select d.n + 1), 20)) as f";
    with().query(sql)
        .returnsUnordered(
            "OUTER_VALUE=100; SCALAR_VALUE=101; LITERAL_VALUE=20",
            "OUTER_VALUE=200; SCALAR_VALUE=201; LITERAL_VALUE=20");
  }

  @Test void
      testTableFunctionWithCorrelatedScalarQueryLiteralAndColumnArguments() {
    final String sql = "select d.n as outer_value,\n"
        + "  f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value,\n"
        + "  f.\"column_value\" as column_value\n"
        + "from (values (100), (200)) as d(n)\n"
        + "cross join lateral table(\"s\".\"scalar_query_arguments\"(\n"
        + "  (select d.n + 1), 20, d.n)) as f";
    with().query(sql)
        .returnsUnordered(
            "OUTER_VALUE=100; SCALAR_VALUE=101; LITERAL_VALUE=20; COLUMN_VALUE=100",
            "OUTER_VALUE=200; SCALAR_VALUE=201; LITERAL_VALUE=20; COLUMN_VALUE=200");
  }

  @Test void testTableFunctionWithScalarQueryExpressionLiteralAndColumnArguments() {
    final String sql = "select d.n as outer_value,\n"
        + "  f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value,\n"
        + "  f.\"column_value\" as column_value\n"
        + "from (values (100), (200)) as d(n)\n"
        + "cross join lateral table(\"s\".\"scalar_query_arguments\"(\n"
        + "  (select 4) + (select 6), 20, d.n)) as f";
    with().query(sql)
        .returnsUnordered(
            "OUTER_VALUE=100; SCALAR_VALUE=10; LITERAL_VALUE=20; COLUMN_VALUE=100",
            "OUTER_VALUE=200; SCALAR_VALUE=10; LITERAL_VALUE=20; COLUMN_VALUE=200");
  }

  @Test void testTableFunctionWithScalarQueryExpressionAndLiteralArguments() {
    final String sql = "select f.\"scalar_value\" as scalar_value,\n"
        + "  f.\"literal_value\" as literal_value\n"
        + "from table(\"s\".\"scalar_query_arguments_without_column\"(\n"
        + "  (select 4) + (select 6), 20)) as f";
    with().query(sql)
        .returnsUnordered("SCALAR_VALUE=10; LITERAL_VALUE=20");
  }

  @Test void testTableFunctionWithRowScalarQueryLiteralAndColumnArguments() {
    final String sql = "select d.n as outer_value,\n"
        + "  f.\"row_value_0\" as row_value_0,\n"
        + "  f.\"row_value_1\" as row_value_1,\n"
        + "  f.\"literal_value\" as literal_value,\n"
        + "  f.\"column_value\" as column_value\n"
        + "from (values (100), (200)) as d(n)\n"
        + "cross join lateral table(\"s\".\"scalar_query_arguments\"(\n"
        + "  (select row(1, 2)), 20, d.n)) as f";
    with().query(sql)
        .returnsUnordered(
            "OUTER_VALUE=100; ROW_VALUE_0=1; ROW_VALUE_1=2; "
                + "LITERAL_VALUE=20; COLUMN_VALUE=100",
            "OUTER_VALUE=200; ROW_VALUE_0=1; ROW_VALUE_1=2; "
                + "LITERAL_VALUE=20; COLUMN_VALUE=200");
  }

  @Test void testTableFunctionWithRowScalarQueryAndLiteralArguments() {
    final String sql = "select f.\"row_value_0\" as row_value_0,\n"
        + "  f.\"row_value_1\" as row_value_1,\n"
        + "  f.\"literal_value\" as literal_value\n"
        + "from table(\"s\".\"scalar_query_arguments_without_column\"(\n"
        + "  (select row(1, 2)), 20)) as f";
    with().query(sql)
        .returnsUnordered(
            "ROW_VALUE_0=1; ROW_VALUE_1=2; LITERAL_VALUE=20");
  }

  /** Tests a query with a table function in the FROM clause,
   * attempting to reference a column from the table function in the WHERE
   * clause but getting the case wrong.
   *
   * @see Smalls#multiplicationTable */
  @Test void testUserDefinedTableFunction2() {
    final String q = "select c1\n"
        + "from table(\"s\".\"multiplication\"(2, 3, 100))\n"
        + "where c1 + 2 < c2";
    with().query(q)
        .throws_("Column 'C1' not found in any table; did you mean 'c1'?");
  }

  /** Tests a query with a table function in the FROM clause,
   * referencing columns in the WHERE clause.
   *
   * @see Smalls#multiplicationTable */
  @Test void testUserDefinedTableFunction3() {
    final String q = "select \"c1\"\n"
        + "from table(\"s\".\"multiplication\"(2, 3, 100))\n"
        + "where \"c1\" + 2 < \"c2\"";
    with().query(q).returnsUnordered("c1=103");
  }

  /** As {@link #testUserDefinedTableFunction3()}, but provides a character
   * literal argument for an integer parameter. */
  @Test void testUserDefinedTableFunction4() {
    final String q = "select \"c1\"\n"
        + "from table(\"s\".\"multiplication\"('2', 3, 100))\n"
        + "where \"c1\" + 2 < \"c2\"";
    with().query(q).returnsUnordered("c1=103");
  }

  @Test void testUserDefinedTableFunction5() {
    final String q = "select *\n"
        + "from table(\"s\".\"multiplication\"(3, 100))\n"
        + "where c1 + 2 < c2";
    final String e = "No match found for function signature "
        + "multiplication(<NUMERIC>, <NUMERIC>)";
    with().query(q).throws_(e);
  }

  @Test void testUserDefinedTableFunction6() {
    final String q = "select *\n"
        + "from table(\"s\".\"fibonacci\"())";
    with().query(q)
        .returns(r -> {
          try {
            final List<Long> numbers = new ArrayList<>();
            while (r.next() && numbers.size() < 13) {
              numbers.add(r.getLong(1));
            }
            final long[] expectedNumbers = {1, 1, 2, 3, 5, 8, 13, 21, 34, 55,
                89, 144, 233};
            assertThat(numbers, is(Primitive.asList(expectedNumbers)));
          } catch (SQLException e) {
            throw TestUtil.rethrow(e);
          }
        });
  }

  @Test void testUserDefinedTableFunction7() {
    final String q = "select *\n"
        + "from table(\"s\".\"fibonacci2\"(20))\n"
        + "where n > 7";
    with().query(q).returnsUnordered("N=13", "N=8");
  }

  @Test void testUserDefinedTableFunction8() {
    final String q = "select count(*) as c\n"
        + "from table(\"s\".\"fibonacci2\"(20))";
    with().query(q).returnsUnordered("C=7");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3364">[CALCITE-3364]
   * Can't group table function result due to a type cast error if table function
   * returns a row with a single value</a>. */
  @Test void testUserDefinedTableFunction9() {
    final String q = "select \"N\" + 1 as c\n"
        + "from table(\"s\".\"fibonacci2\"(3))\n"
        + "group by \"N\"";
    with().query(q).returnsUnordered("C=2",
        "C=3",
        "C=4");
  }

  @Test void testCrossApply() {
    final String q1 = "select *\n"
        + "from (values 2, 5) as t (c)\n"
        + "cross apply table(\"s\".\"fibonacci2\"(c))";
    final String q2 = "select *\n"
        + "from (values 2, 5) as t (c)\n"
        + "cross apply table(\"s\".\"fibonacci2\"(t.c))";
    for (String q : new String[] {q1, q2}) {
      with()
          .with(CalciteConnectionProperty.CONFORMANCE,
              SqlConformanceEnum.LENIENT)
          .query(q)
          .returnsUnordered("C=2; N=1",
              "C=2; N=1",
              "C=2; N=2",
              "C=5; N=1",
              "C=5; N=1",
              "C=5; N=2",
              "C=5; N=3",
              "C=5; N=5");
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2004">[CALCITE-2004]
   * Wrong plan generated for left outer apply with table function</a>. */
  @Test void testLeftOuterApply() {
    final String sql = "select *\n"
        + "from (values 4) as t (c)\n"
        + "left join lateral table(\"s\".\"fibonacci2\"(c)) as R(n) on c=n";
    with()
        .with(CalciteConnectionProperty.CONFORMANCE,
            SqlConformanceEnum.LENIENT)
        .query(sql)
        .returnsUnordered("C=4; N=null");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4611">[CALCITE-4611]
   * Ambiguous column exception occurred when a table function has same column
   * name in its input and output column list</a>.
   *
   * <p>The argument {@code n} refers to the left item's column N; it must not
   * be resolved against the table function's own output columns, which are
   * also named N via the alias. */
  @Test void testLateralTableFunctionWithSameColumnNameInInputAndOutput()
      throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_METHOD);
      schema.add("GenerateStrings", table);

      final String sql = "select t.*\n"
          + "from (values 5, 3) as d(n),\n"
          + "  lateral table(\"s\".\"GenerateStrings\"(n)) as t(n, c)";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      final String expected = "N=0; C=\n"
          + "N=1; C=a\n"
          + "N=2; C=ab\n"
          + "N=3; C=abc\n"
          + "N=4; C=abcd\n"
          + "N=0; C=\n"
          + "N=1; C=a\n"
          + "N=2; C=ab\n";
      assertThat(CalciteAssert.toString(resultSet), equalTo(expected));
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2382">[CALCITE-2382]
   * Sub-query lateral joined to table function</a>. */
  @Test void testInlineViewLateralTableFunction() throws SQLException {
    try (Connection connection = DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      final TableFunction table =
          TableFunctionImpl.create(Smalls.GENERATE_STRINGS_METHOD);
      schema.add("GenerateStrings", table);
      Table tbl = new ScannableTableTest.SimpleTable();
      schema.add("t", tbl);

      final String sql = "select *\n"
          + "from (select 5 as f0 from \"s\".\"t\") \"a\",\n"
          + "  lateral table(\"s\".\"GenerateStrings\"(f0)) as t(n, c)\n"
          + "where char_length(c) > 3";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      final String expected = "F0=5; N=4; C=abcd\n"
          + "F0=5; N=4; C=abcd\n"
          + "F0=5; N=4; C=abcd\n"
          + "F0=5; N=4; C=abcd\n";
      assertThat(CalciteAssert.toString(resultSet), equalTo(expected));
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4448">[CALCITE-4448]
   * Use TableMacro user-defined table functions with QueryableTable</a>. */
  @Test void testQueryableTableWithTableMacro() throws SQLException {
    try (Connection connection =
        DriverManager.getConnection("jdbc:calcite:")) {
      CalciteConnection calciteConnection =
          connection.unwrap(CalciteConnection.class);
      SchemaPlus rootSchema = calciteConnection.getRootSchema();
      SchemaPlus schema = rootSchema.add("s", new AbstractSchema());
      schema.add("simple", new Smalls.SimpleTableMacro());

      String sql = "select * from table(\"s\".\"simple\"())";
      ResultSet resultSet = connection.createStatement().executeQuery(sql);
      String expected = "A=foo; B=5\n"
          + "A=bar; B=4\n"
          + "A=foo; B=3\n";
      assertThat(CalciteAssert.toString(resultSet),
          equalTo(expected));
    }
  }
}
