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
package org.apache.calcite.adapter.enumerable;

import org.apache.calcite.DataContext;
import org.apache.calcite.DataContexts;
import org.apache.calcite.adapter.enumerable.RexImpTable.RexCallImplementor;
import org.apache.calcite.jdbc.CalcitePrepare;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.Contexts;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRules;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCallBinding;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.runtime.CursorInput;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.schema.impl.TableFunctionImpl;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlMatchFunction;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlTableFunction;
import org.apache.calcite.sql.SqlWindowTableFunction;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.InferTypes;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlOperatorTables;
import org.apache.calcite.sql.validate.SqlUserDefinedTableFunction;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.Programs;
import org.apache.calcite.tools.RelBuilder;

import com.google.common.collect.ImmutableList;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import static java.util.Objects.requireNonNull;

/** Tests cursor inputs to table functions built from SQL or {@link RelBuilder}. */
class CursorForSqlTableFunctionTest {
  private static final CursorFunction ECHO = new CursorFunction();

  /** Explicit SQL function, independent of reflection-based Java UDTFs. */
  public static class CursorFunction extends SqlFunction implements SqlTableFunction {
    CursorFunction() {
      super("CURSOR_ECHO", SqlKind.OTHER_FUNCTION, ReturnTypes.CURSOR, null,
          OperandTypes.CURSOR, SqlFunctionCategory.USER_DEFINED_TABLE_FUNCTION);
    }

    @Override public SqlReturnTypeInference getRowTypeInference() {
      return binding -> binding.getCursorOperand(0);
    }

    public static Enumerable<@Nullable Object[]> echo(CursorInput input, String firstColumnName) {
      assertEquals(firstColumnName, input.getRowType().getFieldNames().get(0));
      return input.rows();
    }
  }

  /** Java table function that derives its schema from cursor metadata. */
  public static class ResultSetTable extends AbstractTable implements ScannableTable {
    private final ResultSet input;

    private ResultSetTable(ResultSet input) {
      this.input = input;
    }

    public static ScannableTable eval(ResultSet input) {
      return new ResultSetTable(input);
    }

    @Override public RelDataType getRowType(RelDataTypeFactory typeFactory) {
      try {
        final ResultSetMetaData metadata = input.getMetaData();
        return typeFactory.builder()
            .add(metadata.getColumnLabel(1), SqlTypeName.INTEGER)
            .add(metadata.getColumnLabel(2), SqlTypeName.VARCHAR, 1)
            .build();
      } catch (SQLException e) {
        throw new RuntimeException(e);
      }
    }

    @Override public Enumerable<@Nullable Object[]> scan(DataContext root) {
      final List<@Nullable Object[]> rows = new ArrayList<>();
      try {
        while (input.next()) {
          rows.add(new Object[] {input.getInt(1), input.getString(2)});
        }
      } catch (SQLException e) {
        throw new RuntimeException(e);
      }
      return Linq4j.asEnumerable(rows);
    }
  }

  private static RexImplementorTable implementors(String firstColumnName) {
    return RexImplementorTables.chain(new RexImplementorTable() {
      @Override public @Nullable RexCallImplementor get(SqlOperator operator) {
        return operator == ECHO
            ? RexImpTable.wrapAsRexCallImplementor(
                RexImpTable.createImplementor(
                    (translator, call, operands) ->
                        Expressions.call(CursorFunction.class, "echo", operands.get(0),
                            Expressions.constant(firstColumnName)),
                    NullPolicy.NONE, false))
            : null;
      }

      @Override public @Nullable AggImplementor get(SqlAggFunction operator, boolean window) {
        return null;
      }

      @Override public @Nullable MatchImplementor get(SqlMatchFunction operator) {
        return null;
      }

      @Override public @Nullable TableFunctionCallImplementor get(SqlWindowTableFunction operator) {
        return null;
      }
    }, RexImpTable.instance());
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void sqlFunctionReceivesCursorInput() throws Exception {
    assertCursorInput("select * from table(CURSOR_ECHO("
        + "cursor(select * from (values (1, 'a'), (2, 'b')) as t(n, s))))", "N");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void sqlFunctionReceivesCursorColumnAlias() throws Exception {
    assertCursorInput("select * from table(CURSOR_ECHO("
        + "cursor(select n as x, s as y from (values (1, 'a'), (2, 'b')) as t(n, s))))", "X");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void rexCallBindingRecognizesCursorRowTypes() {
    final RelBuilder builder = RelBuilder.create(config("X"));
    builder.values(new String[] {"X", "Y"}, 1, "a", 2, "b");
    final RexNode cursor = builder.cursor(1, 0);
    final RexNode input = ((RexCall) cursor).operands.get(0);
    final RexNode cast = builder.getRexBuilder().makeCast(cursor.getType(), input);
    for (RexNode operand : Arrays.asList(cursor, cast, input)) {
      final RexCallBinding binding =
          new RexCallBinding(builder.getTypeFactory(), ECHO,
              ImmutableList.of(operand), ImmutableList.of());
      assertEquals(input.getType(), binding.getCursorOperand(0));
    }
    final RexCallBinding binding =
        new RexCallBinding(builder.getTypeFactory(), ECHO,
            ImmutableList.of(builder.literal(1)), ImmutableList.of());
    assertNull(binding.getCursorOperand(0));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void relBuilderReceivesCursorInput() {
    assertRelBuilderCursor(ECHO);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7664">[CALCITE-7664]
   * Support CURSOR for table functions</a>. */
  @Test void relBuilderReceivesResultSet() {
    final SqlUserDefinedTableFunction function =
        new SqlUserDefinedTableFunction(
            new SqlIdentifier("RESULT_SET_ECHO", SqlParserPos.ZERO),
            SqlKind.OTHER_FUNCTION, ReturnTypes.CURSOR, InferTypes.ANY_NULLABLE, null,
            requireNonNull(TableFunctionImpl.create(ResultSetTable.class)));
    assertRelBuilderCursor(function);
  }

  private static void assertRelBuilderCursor(SqlOperator function) {
    final FrameworkConfig config = config("X");
    final RelBuilder builder = RelBuilder.create(config);
    final RelNode logical = builder.values(new String[] {"X", "Y"}, 1, "a", 2, "b")
        .functionScan(function, 1, builder.cursor(1, 0))
        .build();
    final RelTraitSet traits = logical.getTraitSet().replace(EnumerableConvention.INSTANCE);
    final EnumerableRel physical =
        (EnumerableRel) config.getPrograms().get(0).run(logical.getCluster().getPlanner(), logical,
            traits, ImmutableList.of(), ImmutableList.of());
    assertRows(physical, "X");
  }

  private static FrameworkConfig config(String firstColumnName) {
    final List<RelOptRule> rules = new ArrayList<>(EnumerableRules.rules());
    rules.addAll(RelOptRules.CALC_RULES);
    rules.add(CoreRules.PROJECT_REMOVE);
    rules.add(CoreRules.CALC_REMOVE);
    rules.remove(EnumerableRules.ENUMERABLE_PROJECT_RULE);
    return Frameworks.newConfigBuilder()
        .defaultSchema(Frameworks.createRootSchema(true))
        .operatorTable(
            SqlOperatorTables.chain(SqlStdOperatorTable.instance(),
            SqlOperatorTables.of(ECHO)))
        .context(Contexts.of(implementors(firstColumnName)))
        .programs(Programs.ofRules(rules))
        .build();
  }

  private void assertCursorInput(String sql, String firstColumnName) throws Exception {
    try (Planner planner = Frameworks.getPlanner(config(firstColumnName))) {
      final SqlNode parsed = planner.parse(sql);
      final RelNode logical = planner.rel(planner.validate(parsed)).project();
      final RelTraitSet traits = logical.getTraitSet().replace(EnumerableConvention.INSTANCE);
      final EnumerableRel physical = (EnumerableRel) planner.transform(0, traits, logical);
      assertRows(physical, firstColumnName);
    }
  }

  private static void assertRows(EnumerableRel physical, String firstColumnName) {
    final Map<String, Object> parameters = new HashMap<>();
    parameters.put("_rexImplementorTable", implementors(firstColumnName));
    parameters.put(DataContext.Variable.TIME_ZONE.camelName, TimeZone.getTimeZone("UTC"));
    final Bindable<?> bindable =
        EnumerableInterpretable.toBindable(parameters,
            CalcitePrepare.Dummy.getSparkHandler(false), physical,
            EnumerableRel.Prefer.ARRAY);
    final List<String> rows = bindable.bind(DataContexts.of(parameters))
        .select(row -> Arrays.toString((Object[]) row)).toList();
    assertEquals(Arrays.asList("[1, a]", "[2, b]"), rows);
  }
}
