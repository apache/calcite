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
package org.apache.calcite.rel.rules;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalWindow;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCallBinding;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.Util;

import com.google.common.collect.ImmutableList;

import org.immutables.value.Value;

import java.util.ArrayList;
import java.util.List;

/**
 * Planner rule that computes window aggregates over entire partitions
 * by grouping on the partition keys and joining the results back to the
 * input. Without partition keys, the rule uses a cross join with a
 * scalar aggregate.
 *
 * <p>The rule matches a {@link LogicalWindow} with a single group.
 * It assumes that repeated scans of a table within a statement return
 * the same multiset of rows.
 *
 * <p>Example for {@code emp(empno, deptno)}
 *
 * <blockquote><pre>{@code
 * SELECT empno, deptno, COUNT(*) OVER (PARTITION BY deptno) AS n
 * FROM emp
 * }</pre></blockquote>
 *
 * <p>Before
 *
 * <blockquote><pre>{@code
 * LogicalWindow(window#0=[window(partition {1} aggs [COUNT()])])
 *   LogicalTableScan(table=[[EMP]])
 * }</pre></blockquote>
 *
 * <p>After
 *
 * <blockquote><pre>{@code
 * LogicalProject(EMPNO=[$0], DEPTNO=[$1], N=[$3])
 *   LogicalJoin(condition=[IS NOT DISTINCT FROM($1, $2)], joinType=[inner])
 *     LogicalTableScan(table=[[EMP]])
 *     LogicalAggregate(group=[{1}], N=[COUNT()])
 *       LogicalTableScan(table=[[EMP]])
 * }</pre></blockquote>
 *
 * <p>See Daniel Lindner, Felix Naumann, and Alberto Lerner,
 * <a href="https://doi.org/10.14778/3836663.3836706">Window Function
 * Optimization: Co-Evaluation and Other Techniques</a>,
 * <i>Proceedings of the VLDB Endowment</i>, vol. 19, no. 11,
 * pp. 3525-3537, 2026 (Table 3 and Section 3.3, equivalences 4 and 5).
 *
 * @see CoreRules#WINDOW_TO_AGGREGATE_JOIN
 */
@Value.Enclosing
public class WindowToAggregateJoinRule
    extends RelRule<WindowToAggregateJoinRule.Config>
    implements TransformationRule {

  protected WindowToAggregateJoinRule(Config config) {
    super(config);
  }

  @Override public boolean matches(RelOptRuleCall call) {
    final Window window = call.rel(0);
    if (window.groups.size() != 1) {
      return false;
    }
    final Window.Group group = window.groups.get(0);
    final RelDataTypeFactory typeFactory = window.getCluster().getTypeFactory();
    // The join assigns the same aggregate values to every row in a partition.
    return group.lowerBound.isUnboundedPreceding()
        && group.upperBound.isUnboundedFollowing()
        && group.exclude == RexWindowExclusion.EXCLUDE_NO_OTHER
        // A call such as FIRST_VALUE would still need the window.
        && group.aggCalls.stream().allMatch(a -> canConvert(a, typeFactory))
        // The two branches of the join may evaluate the input separately.
        && RelOptUtil.isRepeatable(window.getInput());
  }

  @Override public void onMatch(RelOptRuleCall call) {
    final Window window = call.rel(0);
    final Window.Group group = window.groups.get(0);
    final RelNode input = window.getInput();
    final RelBuilder builder = call.builder().push(input).push(input);
    // In a Window, input references past the last field denote constants.
    builder.projectPlus(window.constants);
    final int fieldCount = input.getRowType().getFieldCount();
    final List<RelBuilder.AggCall> calls = new ArrayList<>();
    for (Window.RexWinAggCall agg : group.aggCalls) {
      calls.add(
          builder.aggregateCall(agg.getParserPosition(),
              (SqlAggFunction) agg.getOperator(), agg.operands)
              .as(window.getRowType().getFieldNames().get(fieldCount + agg.ordinal)));
    }
    builder.aggregate(builder.groupKey(group.keys), calls);

    final List<RexNode> rightKeys =
        Util.first(builder.fields(2, 1), group.keys.cardinality());
    // PARTITION BY groups nulls together.
    final List<RexNode> conditions =
        Util.transformIndexed(group.keys.asList(), (key, i) ->
            builder.isNotDistinctFrom(builder.field(2, 0, key), rightKeys.get(i)));
    builder.join(JoinRelType.INNER, conditions)
        .projectExcept(rightKeys)
        // Restore the window's row type. A scalar aggregate can be nullable
        // even when the corresponding window aggregate is not.
        .convert(window.getRowType(), true);
    call.transformTo(builder.build());
  }

  /** Returns whether an {@link Aggregate} can compute this window call. */
  private static boolean canConvert(Window.RexWinAggCall call,
      RelDataTypeFactory typeFactory) {
    final SqlAggFunction agg = (SqlAggFunction) call.getOperator();
    return !call.distinct && !call.ignoreNulls && !agg.requiresOver()
        && RexUtil.isRepeatable(call)
        // The aggregate may see the rows in a different order.
        && agg.isOrderIndependent(RexCallBinding.create(typeFactory, call, ImmutableList.of()));
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config {
    Config DEFAULT = ImmutableWindowToAggregateJoinRule.Config.of()
        .withOperandSupplier(b -> b.operand(LogicalWindow.class).anyInputs());

    @Override default WindowToAggregateJoinRule toRule() {
      return new WindowToAggregateJoinRule(this);
    }
  }
}
