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
package org.apache.calcite.rel.metadata;

import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.volcano.RelSubset;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.convert.Converter;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Calc;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Intersect;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Minus;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.Util;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * RelMdColumnUniqueness supplies a default implementation of
 * {@link RelMetadataQuery#areColumnsUnique} for the standard logical algebra.
 */
public class RelMdColumnUniqueness
    implements MetadataHandler<BuiltInMetadata.ColumnUniqueness> {
  public static final RelMetadataProvider SOURCE =
      ReflectiveRelMetadataProvider.reflectiveSource(
          new RelMdColumnUniqueness(), BuiltInMetadata.ColumnUniqueness.Handler.class);

  /**
   * The set of aggregate functions for which an unfiltered call {@code A(x)} returns
   * the value of {@code x} from one row of a non-empty group.
   * An aggregate function with this property is called 'passthrough'. This quality is not
   * guaranteed with a FILTER or OVER clause. NOTE: if a multi-argument function is added,
   * methods that use this Set must be enhanced to select the appropriate column to pass through.
   */
  static final Set<SqlKind> PASSTHROUGH_AGGREGATIONS =
      ImmutableSet.of(SqlKind.MIN, SqlKind.MAX, SqlKind.ANY_VALUE);

  private static final Pair<ImmutableBitSet, ImmutableBitSet> NO_NULL_MATCHES =
      Pair.of(ImmutableBitSet.of(), ImmutableBitSet.of());

  //~ Constructors -----------------------------------------------------------

  private RelMdColumnUniqueness() {}

  //~ Methods ----------------------------------------------------------------

  @Override public MetadataDef<BuiltInMetadata.ColumnUniqueness> getDef() {
    return BuiltInMetadata.ColumnUniqueness.DEF;
  }

  public Boolean areColumnsUnique(TableScan scan, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    final BuiltInMetadata.ColumnUniqueness.Handler handler =
        scan.getTable().unwrap(BuiltInMetadata.ColumnUniqueness.Handler.class);
    if (handler != null) {
      return handler.areColumnsUnique(scan, mq, columns, ignoreNulls);
    }
    return scan.getTable().isKey(columns);
  }

  public @Nullable Boolean areColumnsUnique(Filter rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    return mq.areColumnsUnique(rel.getInput(), columns, ignoreNulls);
  }

  /** Catch-all implementation for
   * {@link BuiltInMetadata.ColumnUniqueness#areColumnsUnique(ImmutableBitSet, boolean)},
   * invoked using reflection, for any relational expression not
   * handled by a more specific method.
   *
   * @param rel Relational expression
   * @param mq Metadata query
   * @param columns column mask representing the subset of columns for which
   *                uniqueness will be determined
   * @param ignoreNulls if true, ignore null values when determining column
   *                    uniqueness
   * @return whether the columns are unique, or
   * null if not enough information is available to make that determination
   *
   * @see org.apache.calcite.rel.metadata.RelMetadataQuery#areColumnsUnique(RelNode, ImmutableBitSet, boolean)
   */
  public @Nullable Boolean areColumnsUnique(RelNode rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    // no information available
    return null;
  }

  public Boolean areColumnsUnique(SetOp rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    // If not ALL then the rows are distinct.
    // Therefore the set of all columns is a key.
    return !rel.all
        && columns.nextClearBit(0) >= rel.getRowType().getFieldCount();
  }

  public Boolean areColumnsUnique(Intersect rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    if (areColumnsUnique((SetOp) rel, mq, columns, ignoreNulls)) {
      return true;
    }
    for (RelNode input : rel.getInputs()) {
      Boolean b = mq.areColumnsUnique(input, columns, ignoreNulls);
      if (b != null && b) {
        return true;
      }
    }
    return false;
  }

  public @Nullable Boolean areColumnsUnique(Minus rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    if (areColumnsUnique((SetOp) rel, mq, columns, ignoreNulls)) {
      return true;
    }
    return mq.areColumnsUnique(rel.getInput(0), columns, ignoreNulls);
  }

  public @Nullable Boolean areColumnsUnique(Sort rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    Double maxRowCount = mq.getMaxRowCount(rel);
    if (maxRowCount != null && maxRowCount <= 1.0d) {
      return true;
    }
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    return mq.areColumnsUnique(rel.getInput(), columns, ignoreNulls);
  }

  public @Nullable Boolean areColumnsUnique(TableModify rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    return mq.areColumnsUnique(rel.getInput(), columns, ignoreNulls);
  }

  public @Nullable Boolean areColumnsUnique(Exchange rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    return mq.areColumnsUnique(rel.getInput(), columns, ignoreNulls);
  }

  public @Nullable Boolean areColumnsUnique(Correlate rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    switch (rel.getJoinType()) {
    case ANTI:
    case SEMI:
      return mq.areColumnsUnique(rel.getLeft(), columns, ignoreNulls);
    case LEFT:
    case INNER:
      final Pair<ImmutableBitSet, ImmutableBitSet> leftAndRightColumns =
          splitLeftAndRightColumns(rel.getLeft().getRowType().getFieldCount(),
              columns);
      final ImmutableBitSet leftColumns = leftAndRightColumns.left;
      final ImmutableBitSet rightColumns = leftAndRightColumns.right;
      final RelNode left = rel.getLeft();
      final RelNode right = rel.getRight();

      if (leftColumns.cardinality() > 0
          && rightColumns.cardinality() > 0) {
        Boolean leftUnique =
            mq.areColumnsUnique(left, leftColumns, ignoreNulls);
        Boolean rightUnique =
            mq.areColumnsUnique(right, rightColumns, ignoreNulls);
        if (leftUnique == null || rightUnique == null) {
          return null;
        } else {
          return leftUnique && rightUnique;
        }
      } else {
        return null;
      }
    default:
      throw new IllegalStateException("Unknown join type " + rel.getJoinType()
          + " for correlate relation " + rel);
    }
  }

  public @Nullable Boolean areColumnsUnique(Project rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    // LogicalProject maps a set of rows to a different set;
    // Without knowledge of the mapping function(whether it
    // preserves uniqueness), it is only safe to derive uniqueness
    // info from the child of a project when the mapping is f(a) => a.
    //
    // Also need to map the input column set to the corresponding child
    // references

    return areProjectColumnsUnique(rel, mq, columns, ignoreNulls, rel.getProjects());
  }

  public @Nullable Boolean areColumnsUnique(Calc rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    RexProgram program = rel.getProgram();

    return areProjectColumnsUnique(rel, mq, columns, ignoreNulls,
        Util.transform(program.getProjectList(), program::expandLocalRef));
  }

  private static @Nullable Boolean areProjectColumnsUnique(
      SingleRel rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls, List<RexNode> projExprs) {
    RelDataTypeFactory typeFactory = rel.getCluster().getTypeFactory();
    ImmutableBitSet.Builder childColumns = ImmutableBitSet.builder();
    for (int bit : columns) {
      RexNode projExpr = projExprs.get(bit);
      if (projExpr instanceof RexInputRef) {
        childColumns.set(((RexInputRef) projExpr).getIndex());
      } else if (projExpr instanceof RexCall && ignoreNulls) {
        // If the expression is a cast such that the types are the same
        // except for the nullability, then if we're ignoring nulls,
        // it doesn't matter whether the underlying column reference
        // is nullable.  Check that the types are the same by making a
        // nullable copy of both types and then comparing them.
        RexCall call = (RexCall) projExpr;
        if (call.getOperator() != SqlStdOperatorTable.CAST) {
          continue;
        }
        RexNode castOperand = call.getOperands().get(0);
        if (!(castOperand instanceof RexInputRef)) {
          continue;
        }
        RelDataType castType =
            typeFactory.createTypeWithNullability(
                projExpr.getType(), true);
        RelDataType origType =
            typeFactory.createTypeWithNullability(castOperand.getType(),
                true);
        if (castType.equals(origType)) {
          childColumns.set(((RexInputRef) castOperand).getIndex());
        }
      } else {
        // If the expression will not influence uniqueness of the
        // projection, then skip it.
        continue;
      }
    }

    return mq.areColumnsUnique(rel.getInput(), childColumns.build(),
        ignoreNulls);
  }

  public @Nullable Boolean areColumnsUnique(Join rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);

    final RelNode left = rel.getLeft();
    final RelNode right = rel.getRight();

    final int leftColumnCount = rel.getLeft().getRowType().getFieldCount();
    // Divide up the input column mask into column masks for the left and
    // right sides of the join
    final Pair<ImmutableBitSet, ImmutableBitSet> leftAndRightColumns =
        splitLeftAndRightColumns(leftColumnCount, columns);
    ImmutableBitSet leftColumns = leftAndRightColumns.left;
    ImmutableBitSet rightColumns = leftAndRightColumns.right;

    // Semi, anti and left mark joins should ignore the uniqueness of the right input.
    if (!rel.getJoinType().projectsRight()) {
      return mq.areColumnsUnique(left, leftColumns, ignoreNulls);
    }

    final boolean fullJoin = rel.getJoinType() == JoinRelType.FULL;
    if (fullJoin && !canCombineFullJoinKeys(rel, leftColumns, rightColumns, ignoreNulls)) {
      return false;
    }

    final JoinInfo joinInfo = rel.analyzeCondition();
    final Pair<ImmutableBitSet, ImmutableBitSet> nullMatches =
        getNullMatchingKeys(rel, joinInfo, ignoreNulls);
    final boolean ignoreKeyNulls = ignoreNulls && nullMatches.left.isEmpty();
    if (rel.getJoinType() == JoinRelType.INNER) {
      // Joining with a singleton constrains the keys on the other table
      final Double rightMaxRowCount = mq.getMaxRowCount(right);
      if (rightMaxRowCount != null && rightMaxRowCount <= 1.0) {
        leftColumns = leftColumns.union(joinInfo.leftSet());
      }
      final Double leftMaxRowCount = mq.getMaxRowCount(left);
      if (leftMaxRowCount != null && leftMaxRowCount <= 1.0) {
        rightColumns = rightColumns.union(joinInfo.rightSet());
      }
    }

    // Check whether the columns form a key on each input. For a full join,
    // one input may contribute the empty key if it has at most one row.
    Boolean leftUnique = mq.areColumnsUnique(left, leftColumns, ignoreNulls);
    Boolean rightUnique = mq.areColumnsUnique(right, rightColumns, ignoreNulls);
    if (fullJoin || (!leftColumns.isEmpty() && !rightColumns.isEmpty())) {
      if ((leftUnique == null) || (rightUnique == null)) {
        return null;
      } else if (leftUnique && rightUnique) {
        return true;
      }
    }

    // Determine if the equijoin columns from the other join input are unique.
    // If they are, then the columns are unique for the entire join if they're unique for
    // the corresponding join input, provided that input is not null generating.
    if (leftColumns.cardinality() > 0) {
      if (rel.getJoinType().generatesNullsOnLeft()) {
        return false;
      }
      if (leftUnique == null) {
        return null;
      }
      if (leftUnique) {
        return mq.areColumnsUnique(right, joinInfo.rightSet(), ignoreKeyNulls);
      }
    }
    // Similarly, if the columns originate from the right input
    if (rightColumns.cardinality() > 0) {
      if (rel.getJoinType().generatesNullsOnRight()) {
        return false;
      }
      if (rightUnique == null) {
        return null;
      }
      if (rightUnique) {
        return mq.areColumnsUnique(left, joinInfo.leftSet(), ignoreKeyNulls);
      }
    }

    return false;
  }

  /** Returns the join keys that may match nulls, in each input's ordinals.
   * Only needed when the output uniqueness check ignores nulls. */
  static Pair<ImmutableBitSet, ImmutableBitSet> getNullMatchingKeys(Join rel,
      JoinInfo joinInfo, boolean ignoreNulls) {
    if (!ignoreNulls || !joinInfo.nullExclusionFlags.contains(false)) {
      return NO_NULL_MATCHES;
    }
    final ImmutableBitSet.Builder left = joinInfo.leftSet().rebuild();
    final ImmutableBitSet.Builder right = joinInfo.rightSet().rebuild();
    // The sets track which join keys can still be null in a match.
    // '=' rejects nulls. IS NOT DISTINCT FROM can match a null only with
    // another null, so if either key is known to be non-null, remove both.
    //
    // A later comparison can constrain an earlier one. For example, in
    // l.a IS NOT DISTINCT FROM r.b AND l.a = r.c, the first pass removes
    // l.a and r.c. The next pass removes r.b.
    //
    // Each pass can only remove keys. If the sum of the two cardinalities
    // stays the same, neither set has changed and another pass would
    // remove nothing.
    int count;
    do {
      count = left.cardinality() + right.cardinality();
      for (int i = 0; i < joinInfo.leftKeys.size(); i++) {
        final int leftKey = joinInfo.leftKeys.get(i);
        final int rightKey = joinInfo.rightKeys.get(i);
        if (joinInfo.nullExclusionFlags.get(i)
            || !rel.getLeft().fieldIsNullable(leftKey)
            || !rel.getRight().fieldIsNullable(rightKey)
            || !left.get(leftKey) || !right.get(rightKey)) {
          left.clear(leftKey);
          right.clear(rightKey);
        }
      }
    } while (count != left.cardinality() + right.cardinality());
    return Pair.of(left.build(), right.build());
  }

  /** Returns whether two input keys can form a key of a full join.
   * Unmatched rows from opposite sides can both have an all-null key
   * unless some key column is non-nullable before the join.
   * When ignoring nulls, only the empty key still causes a collision. */
  static boolean canCombineFullJoinKeys(Join rel, ImmutableBitSet leftKey,
      ImmutableBitSet rightKey, boolean ignoreNulls) {
    if (ignoreNulls) {
      return !leftKey.isEmpty() || !rightKey.isEmpty();
    }
    return leftKey.anyMatch(i -> !rel.getLeft().fieldIsNullable(i))
        || rightKey.anyMatch(i -> !rel.getRight().fieldIsNullable(i));
  }

  public @Nullable Boolean areColumnsUnique(Aggregate rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    Double maxRowCount = mq.getMaxRowCount(rel);
    if (maxRowCount != null && maxRowCount <= 1.0d) {
      return true;
    }
    if (Aggregate.isSimple(rel) || ignoreNulls) {
      columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
      // group by keys form a unique key
      final ImmutableBitSet groupKey = ImmutableBitSet.range(rel.getGroupCount());
      final boolean contained = columns.contains(groupKey);
      if (contained) {
        return true;
      } else if (!Aggregate.isSimple(rel)) {
        return false;
      }

      if (Aggregate.isSimple(rel)) {
        // Map columns to input columns
        final ImmutableBitSet.Builder inputColumns = ImmutableBitSet.builder();
        for (int column : columns) {
          if (column < rel.getGroupCount()) {
            inputColumns.set(rel.getGroupSet().nth(column));
          } else {
            final AggregateCall call =
                rel.getAggCallList().get(column - rel.getGroupCount());
            if (PASSTHROUGH_AGGREGATIONS.contains(call.getAggregation().getKind())
                && !call.hasFilter()) {
              inputColumns.set(call.getArgList().get(0));
            }
          }
        }
        final ImmutableBitSet mappedColumns = inputColumns.build();
        final ImmutableBitSet nonGroupColumns = mappedColumns.except(rel.getGroupSet());
        // Check the input columns together if their values come from the same row.
        if (canPassThroughKey(rel, mq, nonGroupColumns)) {
          return mq.areColumnsUnique(rel.getInput(), mappedColumns, ignoreNulls);
        }

        // Each aggregate value can still form a key with the grouping columns.
        final ImmutableBitSet groupColumns = mappedColumns.intersect(rel.getGroupSet());
        Boolean anyUnique = false;
        for (int column : nonGroupColumns) {
          Boolean unique =
              mq.areColumnsUnique(rel.getInput(), groupColumns.set(column), ignoreNulls);
          if (Boolean.TRUE.equals(unique)) {
            return true;
          }
          if (unique == null) {
            anyUnique = null;
          }
        }
        return anyUnique;
      }

      final ImmutableBitSet commonKeys = columns.intersect(groupKey);
      if (commonKeys.isEmpty()) {
        return false;
      }
      final ImmutableBitSet.Builder targetColumns = ImmutableBitSet.builder();
      for (int key : commonKeys) {
        targetColumns.set(rel.getGroupSet().nth(key));
      }

      return mq.areColumnsUnique(rel.getInput(), targetColumns.build(), ignoreNulls);
    }
    return null;
  }

  /** Returns whether a simple aggregate can pass through an input key
   * using values from a single row in each group. Either condition suffices.
   *
   * <ul>
   * <li>At most one input key column is outside the group set.
   * <li>The grouping columns are known to be unique in the input.
   * </ul> */
  static boolean canPassThroughKey(Aggregate rel, RelMetadataQuery mq,
      ImmutableBitSet nonGroupColumns) {
    return nonGroupColumns.cardinality() <= 1
        || RelMdUtil.areColumnsDefinitelyUnique(mq, rel.getInput(), rel.getGroupSet());
  }

  public Boolean areColumnsUnique(Values rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    if (rel.tuples.size() < 2) {
      return true;
    }
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    final Set<List<Comparable>> set = new HashSet<>();
    final List<Comparable> values = new ArrayList<>(columns.cardinality());
    for (ImmutableList<RexLiteral> tuple : rel.tuples) {
      for (int column : columns) {
        final RexLiteral literal = tuple.get(column);
        Comparable value = literal.getValueAs(Comparable.class);
        values.add(value == null ? NullSentinel.INSTANCE : value);
      }
      if (!set.add(ImmutableList.copyOf(values))) {
        return false;
      }
      values.clear();
    }
    return true;
  }

  public @Nullable Boolean areColumnsUnique(Converter rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    return mq.areColumnsUnique(rel.getInput(), columns, ignoreNulls);
  }

  public @Nullable Boolean areColumnsUnique(RelSubset rel, RelMetadataQuery mq,
      ImmutableBitSet columns, boolean ignoreNulls) {
    columns = decorateWithConstantColumnsFromPredicates(columns, rel, mq);
    for (RelNode rel2 : rel.getRels()) {
      if (rel2 instanceof Aggregate
          || rel2 instanceof Filter
          || rel2 instanceof Values
          || rel2 instanceof Sort
          || rel2 instanceof TableScan
          || rel2 instanceof Project) {
        try {
          final Boolean unique = mq.areColumnsUnique(rel2, columns, ignoreNulls);
          if (unique != null) {
            if (unique) {
              return true;
            }
          } else {
            return null;
          }
        } catch (CyclicMetadataException e) {
          // Ignore this relational expression; there will be non-cyclic ones
          // in this set.
        }
      }
    }
    return false;
  }

  /** Splits a column set between left and right sets. */
  private static Pair<ImmutableBitSet, ImmutableBitSet>
      splitLeftAndRightColumns(int leftCount, final ImmutableBitSet columns) {
    ImmutableBitSet.Builder leftBuilder = ImmutableBitSet.builder();
    ImmutableBitSet.Builder rightBuilder = ImmutableBitSet.builder();
    for (int bit : columns) {
      if (bit < leftCount) {
        leftBuilder.set(bit);
      } else {
        rightBuilder.set(bit - leftCount);
      }
    }
    return Pair.of(leftBuilder.build(), rightBuilder.build());
  }

  /**
   * Deduce constant columns from predicates of rel and return the union
   * bitsets of checkingColumns and the constant columns.
   */
  private static ImmutableBitSet decorateWithConstantColumnsFromPredicates(
      ImmutableBitSet checkingColumns, RelNode rel, RelMetadataQuery mq) {
    final RelOptPredicateList predicates = mq.getPulledUpPredicates(rel);
    if (!RelOptPredicateList.isEmpty(predicates)) {
      ImmutableBitSet constantIndexes = getConstantColumnSet(predicates);
      if (!constantIndexes.isEmpty()) {
        return checkingColumns.union(ImmutableBitSet.of(constantIndexes));
      }
    }
    // If no constant columns deduced, return the original "checkingColumns".
    return checkingColumns;
  }

  /**
   * Returns the set of columns that are set to a constant literal or a scalar query (as
   * in a correlated subquery). Examples of constants are {@code x} in the following:
   * <pre>SELECT x FROM table WHERE x = 5</pre>
   * and
   * <pre>SELECT x, y FROM table WHERE x = (SELECT MAX(x) FROM table)</pre>
   *
   * <p>NOTE: Subqueries that reference correlating variables are not considered constant:
   * <pre>SELECT x, y FROM table A WHERE x = (SELECT MAX(x) FROM table B WHERE A.y = B.y)</pre>
   */
  static ImmutableBitSet getConstantColumnSet(RelOptPredicateList relOptPredicateList) {
    ImmutableBitSet.Builder builder = ImmutableBitSet.builder();
    relOptPredicateList.constantMap.keySet()
        .stream()
        .filter(RexInputRef.class::isInstance)
        .map(ref -> ((RexInputRef) ref).getIndex())
        .forEach(builder::set);

    relOptPredicateList.pulledUpPredicates.forEach(rex -> {
      if (rex.getKind() == SqlKind.EQUALS
          || rex.getKind() == SqlKind.IS_NOT_DISTINCT_FROM) {
        List<RexNode> ops = ((RexCall) rex).getOperands();
        RexNode op0 = ops.get(0);
        RexNode op1 = ops.get(1);
        addInputRefIfOtherConstant(builder, op0, op1);
        addInputRefIfOtherConstant(builder, op1, op0);
      }
    });

    return builder.build();
  }

  private static void addInputRefIfOtherConstant(ImmutableBitSet.Builder builder, RexNode inputRef,
      RexNode other) {
    if (inputRef instanceof RexInputRef
        && (other.getKind() == SqlKind.LITERAL || isConstantScalarQuery(other))) {
      builder.set(((RexInputRef) inputRef).getIndex());
    }
  }

  /**
   * Returns whether the supplied {@link RexNode} is a constant scalar subquery - one that does not
   * reference any correlating variables.
   */
  private static boolean isConstantScalarQuery(RexNode rexNode) {
    if (rexNode.getKind() == SqlKind.SCALAR_QUERY) {
      final boolean[] hasCorrelatingVars = {false};
      ((RexSubQuery) rexNode).rel.accept(new RelShuttleImpl() {
        @Override public RelNode visit(final LogicalFilter filter) {
          if (RexUtil.containsCorrelation(filter.getCondition())) {
            hasCorrelatingVars[0] = true;
            return filter;
          }
          return super.visit(filter);
        }
      });
      return !hasCorrelatingVars[0];
    }
    return false;
  }
}
