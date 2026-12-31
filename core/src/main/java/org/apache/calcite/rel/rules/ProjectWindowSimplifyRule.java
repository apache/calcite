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
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.metadata.RelMdUtil;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexFieldCollation;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexWindow;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlCollation;
import org.apache.calcite.sql.SqlSplittableAggFunction;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.util.ImmutableBitSet;

import com.google.common.collect.ImmutableList;

import org.immutables.value.Value;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.util.BitSet;
import java.util.List;

import static org.apache.calcite.sql.fun.SqlStdOperatorTable.AVG;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.COALESCE;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.COUNT;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.CUME_DIST;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.DENSE_RANK;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.FIRST_VALUE;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.LAST_VALUE;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.MAX;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.MIN;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.NTH_VALUE;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.PERCENT_RANK;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.RANK;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.ROW_NUMBER;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.SUM;
import static org.apache.calcite.sql.fun.SqlStdOperatorTable.SUM0;

/**
 * Planner rule that replaces individual window calls in a
 * {@link LogicalProject} with scalar expressions.
 *
 * <p>For an aggregate or a value function, every frame must be empty
 * or every frame must contain only the current row. A frame containing
 * just the previous row still needs a window.
 *
 * <p>{@code ROWS CURRENT ROW} selects only the current row.
 * {@code RANGE CURRENT ROW} also selects its peers, the rows in the same
 * partition that tie with it on the order keys. In this frame,
 * {@code EXCLUDE TIES} leaves only the current row and
 * {@code EXCLUDE GROUP} leaves an empty frame.
 *
 * <p>A unique combination of partition and order keys rules out other
 * peers if a tie implies equality on each order key used in the proof.
 * Ranking functions depend on the whole partition, so the rule can
 * replace them only if each partition contains a single row.
 *
 * <p>In the following example, {@code sal} is an {@code INTEGER NOT NULL}
 * column. The sum is the current salary. The count still needs all
 * rows in the department.
 *
 * <blockquote><pre>{@code
 * SELECT empno, SUM(sal) OVER (ROWS CURRENT ROW) AS s,
 *        COUNT(*) OVER (PARTITION BY deptno) AS n
 * FROM emp
 * }</pre></blockquote>
 *
 * <p>Before
 *
 * <blockquote><pre>{@code
 * LogicalProject(EMPNO=[$0], S=[SUM($5) OVER (ROWS CURRENT ROW)],
 *     N=[COUNT() OVER (PARTITION BY $7)])
 *   LogicalTableScan(table=[[CATALOG, SALES, EMP]])
 * }</pre></blockquote>
 *
 * <p>After
 *
 * <blockquote><pre>{@code
 * LogicalProject(EMPNO=[$0], S=[$5], N=[COUNT() OVER (PARTITION BY $7)])
 *   LogicalTableScan(table=[[CATALOG, SALES, EMP]])
 * }</pre></blockquote>
 *
 * <p>See Daniel Lindner, Felix Naumann, and Alberto Lerner,
 * <a href="https://doi.org/10.14778/3836663.3836706">Window Function
 * Optimization: Co-Evaluation and Other Techniques</a>,
 * <i>Proceedings of the VLDB Endowment</i>, vol. 19, no. 11,
 * pp. 3525-3537, 2026 (Table 3, equivalence 6, Sections 4.1 and 4.2, and Table 4).
 *
 * @see CoreRules#PROJECT_WINDOW_SIMPLIFY
 */
@Value.Enclosing
public class ProjectWindowSimplifyRule
    extends RelRule<ProjectWindowSimplifyRule.Config>
    implements SubstitutionRule {

  protected ProjectWindowSimplifyRule(Config config) {
    super(config);
  }

  @Override public void onMatch(RelOptRuleCall call) {
    final Project project = call.rel(0);
    final RelNode result = project.accept(new WindowSimplifier(project.getInput()));
    if (result != project) {
      call.transformTo(result);
    }
  }

  // The new project computes fewer window calls over the same input.
  @Override public boolean autoPruneOld() {
    return true;
  }

  /** Builds a scalar expression or keeps the call if its declared type
   * cannot represent the result. */
  @FunctionalInterface
  private interface Projection {
    RexNode apply(RexBuilder builder, RexOver over);

    Projection ONE = (b, over) -> b.makeLiteral(1, over.type, true);
    Projection ZERO = (b, over) -> b.makeZeroValue(over.type);
    Projection NULL_IF_NULLABLE = (b, over) ->
        over.type.isNullable() ? b.makeNullLiteral(over.type) : over;
    Projection ARGUMENT = (b, over) -> over.operands.get(0);
    Projection SINGLETON_COUNT = (b, over) ->
        SqlSplittableAggFunction.CountSplitter.singleton(b, over.type, over.operands);
    Projection ARGUMENT_OR_ZERO = (b, over) -> {
      final RexNode arg = over.operands.get(0);
      return arg.getType().isNullable()
          ? b.makeCall(COALESCE, arg, b.makeZeroValue(over.type)) : arg;
    };
  }

  /** Rewrites each call independently so other calls can keep their windows. */
  private static class WindowSimplifier extends RexShuttle {
    private final RelNode input;

    WindowSimplifier(RelNode input) {
      this.input = input;
    }

    @Override public RexNode visitOver(RexOver over) {
      final Projection projection = chooseProjection(over);
      if (projection == null || !canSkipInputEvaluation(over)) {
        return over;
      }
      final RexBuilder builder = input.getCluster().getRexBuilder();
      final RexNode value = projection.apply(builder, over);
      // Restore the window call's type, including nullability. SUM can
      // widen its argument type, and a zero offset can make MAX(1) nullable.
      return over.type.equals(value.getType()) ? value
          : builder.makeCast(over.getParserPosition(), over.type, value, true, false);
    }

    /** Returns the projection for this call, or null to keep the window.
     * Each pair gives the result for an empty frame first, then for a
     * frame containing only the current row. */
    private @Nullable Projection chooseProjection(RexOver over) {
      // Match by identity. A user-defined aggregate can have the same
      // kind as a built-in but a different result on one row.
      final SqlAggFunction op = over.getAggOperator();
      final RexWindow window = over.getWindow();
      if (op == COUNT) {
        return forFrame(window, Projection.ZERO, Projection.SINGLETON_COUNT);
      }
      if (op == MIN || op == MAX || op == FIRST_VALUE || op == LAST_VALUE) {
        return forFrame(window, Projection.NULL_IF_NULLABLE, Projection.ARGUMENT);
      }
      if (op == NTH_VALUE) {
        return nthValue(over);
      }
      // A non-nullable SUM is equivalent to SUM0, as in ProjectOverSumToSum0Rule.
      if ((op == SUM || op == SUM0) && !over.type.isNullable()) {
        return forSum(over, Projection.ZERO, Projection.ARGUMENT_OR_ZERO);
      }
      if (op == SUM || op == AVG) {
        return forSum(over, Projection.NULL_IF_NULLABLE, Projection.ARGUMENT);
      }
      // Ranking functions depend on the partition, regardless of the frame.
      if ((op == RANK || op == DENSE_RANK || op == ROW_NUMBER
          || op == CUME_DIST || op == PERCENT_RANK)
          && hasUniqueKey(window.partitionKeys, ImmutableList.of())) {
        return op == PERCENT_RANK ? Projection.ZERO : Projection.ONE;
      }
      return null;
    }

    /** In a current-row frame, position 1 returns the argument and
     * every higher position is out of bounds. */
    private @Nullable Projection nthValue(RexOver over) {
      final RexNode n = over.operands.get(1);
      if (!(n instanceof RexLiteral) || !SqlTypeUtil.isIntType(n.getType())
          || RexLiteral.isNullLiteral(n)) {
        return null;
      }
      final long position = RexLiteral.longValue(n);
      if (position < 1) {
        return null;
      }
      return forFrame(over.getWindow(), Projection.NULL_IF_NULLABLE,
          position == 1 ? Projection.ARGUMENT : Projection.NULL_IF_NULLABLE);
    }

    /** SUM and AVG can change the sign of zero even on a single row.
     * An empty frame requires no addition. */
    private @Nullable Projection forSum(RexOver over, Projection empty, Projection current) {
      if (SqlTypeUtil.isApproximateNumeric(over.type)
          || SqlTypeUtil.isApproximateNumeric(over.operands.get(0).getType())) {
        return forFrame(over.getWindow(), empty, null);
      }
      return forFrame(over.getWindow(), empty, current);
    }

    /** Returns {@code empty} if every frame is empty, {@code current} if
     * every frame contains only the current row, or null otherwise. */
    private @Nullable Projection forFrame(RexWindow window,
        Projection empty, @Nullable Projection current) {
      final Long lower = offset(window.getLowerBound(), window.isRows());
      final Long upper = offset(window.getUpperBound(), window.isRows());
      if (lower == null || upper == null) {
        return null;
      }
      // For example, 1 PRECEDING comes after 2 PRECEDING.
      if (lower > upper) {
        return empty;
      }

      final RexWindowExclusion exclude = window.getExclude();
      final boolean excludesOtherPeers = exclude == RexWindowExclusion.EXCLUDE_GROUP
          || exclude == RexWindowExclusion.EXCLUDE_TIES;
      final boolean atMostCurrentRow;
      if (lower == 0 && upper == 0) {
        // RANGE includes peers, whereas ROWS counts physical rows.
        atMostCurrentRow = window.isRows() || excludesOtherPeers
            || hasUniqueKey(window.partitionKeys, window.orderKeys);
      } else {
        // Without ORDER BY every row in the partition is a peer.
        atMostCurrentRow = (window.orderKeys.isEmpty() && excludesOtherPeers)
            || hasUniqueKey(window.partitionKeys, ImmutableList.of());
      }
      if (!atMostCurrentRow) {
        return null;
      }

      final boolean containsCurrentRow = lower <= 0 && upper >= 0
          && (exclude == RexWindowExclusion.EXCLUDE_NO_OTHER
              || exclude == RexWindowExclusion.EXCLUDE_TIES);
      return containsCurrentRow ? current : empty;
    }

    /** Returns a signed row offset, or null if it cannot be determined.
     * A finite RANGE offset depends on the value of the order key. */
    private static @Nullable Long offset(RexWindowBound bound, boolean rows) {
      if (bound.isCurrentRow()) {
        return 0L;
      }
      if (bound.isUnbounded()) {
        return bound.isPreceding() ? Long.MIN_VALUE : Long.MAX_VALUE;
      }
      final RexNode offset = bound.getOffset();
      if (!rows || !(offset instanceof RexLiteral)
          || !SqlTypeUtil.isExactNumeric(offset.getType())) {
        return null;
      }
      final BigDecimal value = ((RexLiteral) offset).getValueAs(BigDecimal.class);
      if (value == null || value.signum() < 0) {
        return null;
      }
      try {
        final long distance = value.longValueExact();
        return bound.isPreceding() ? -distance : distance;
      } catch (ArithmeticException e) {
        return null;
      }
    }

    /** Returns whether the given keys include a unique set of input columns. */
    private boolean hasUniqueKey(List<RexNode> partitionKeys,
        List<RexFieldCollation> orderKeys) {
      // Only direct references suffice. MOD(id, 2) can repeat even if id is a key.
      final BitSet columns = new BitSet();
      for (RexNode key : partitionKeys) {
        if (key instanceof RexInputRef) {
          columns.set(((RexInputRef) key).getIndex());
        }
      }
      for (RexFieldCollation orderKey : orderKeys) {
        final RexNode key = orderKey.left;
        if (key instanceof RexInputRef && tiesImplyEquality(key.getType())) {
          columns.set(((RexInputRef) key).getIndex());
        }
      }
      return RelMdUtil.areColumnsDefinitelyUnique(input.getCluster().getMetadataQuery(),
          input, ImmutableBitSet.fromBitSet(columns));
    }

    /** A unique key rules out peers only if a tie implies equal values.
     * A case-insensitive collation, for example, can tie 'a' and 'A'. */
    private static boolean tiesImplyEquality(RelDataType type) {
      if (SqlTypeUtil.isCharacter(type)) {
        final SqlCollation collation = type.getCollation();
        return collation != null && collation.getCollator() == null;
      }
      return SqlTypeUtil.isIntType(type) || SqlTypeUtil.isBoolean(type);
    }

    /** A replacement drops the window keys and may drop arguments.
     * Even an argument that remains can move into a CASE branch and
     * no longer be evaluated for every input row. */
    private static boolean canSkipInputEvaluation(RexOver over) {
      final RexWindow window = over.getWindow();
      return RexUtil.all(over.operands, RexSimplify::isSafeExpression)
          && RexUtil.all(window.partitionKeys, RexSimplify::isSafeExpression)
          && RexUtil.all(window.orderKeys, key -> RexSimplify.isSafeExpression(key.left));
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config {
    Config DEFAULT = ImmutableProjectWindowSimplifyRule.Config.of()
        .withOperandSupplier(b -> b.operand(LogicalProject.class)
            .predicate(Project::containsOver).anyInputs());

    @Override default ProjectWindowSimplifyRule toRule() {
      return new ProjectWindowSimplifyRule(this);
    }
  }
}
