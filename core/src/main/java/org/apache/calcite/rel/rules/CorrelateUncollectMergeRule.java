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
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.type.MapSqlType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql2rel.CorrelateProjectExtractor;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;

import org.immutables.value.Value;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Rule that converts a {@link Correlate} over an {@link Uncollect} into a
 * single, generalized {@link Uncollect} that reads directly from the
 * correlate's left input, when possible.
 *
 * <p>Input plan:
 * <pre>
 * LogicalCorrelate(cor=[$cor0], joinType=[inner|left])
 *   left (any RelNode)
 *   LogicalProject($i, $j, ...)  (optional; field references only)
 *     Uncollect
 *       LogicalProject($cor0.f_i, $cor0.f_j, ...)  (innerProject)
 *         LogicalValues
 * </pre>
 *
 * <p>Converted to:
 * <pre>
 * LogicalProject (restores the correlate's columns)
 *   Uncollect(passthrough=[all left fields], collectionFields=[f_i, f_j, ...])
 *     left
 * </pre>
 *
 * <p>Every left field becomes a passthrough field, so the merged
 * {@code Uncollect} preserves the correlate's full output; a LEFT correlate
 * folds into {@code isOuter}. The merged {@code Uncollect} expands
 * collections in ascending input-index order; the projection on top restores
 * the order in which {@code innerProject} lists them (collections may
 * repeat).
 *
 * <p>The merge requires every expression in {@code innerProject} to be a
 * direct field access on the correlation variable (no nested struct paths,
 * no computed collections).  This can be done using {@link CorrelateProjectExtractor}.
 *
 * <p>The merge accepts a {@code Project} between the {@code Correlate} and
 * the {@code Uncollect} (for example, a {@code Project} that renames the
 * unnested columns) if each expression of the {@code Project} is a field
 * reference.
 *
 * <p>The {@code Uncollect} can have pass-through fields, for example after
 * this rule merges a nested {@code Correlate}. The rule does not merge a LEFT
 * correlate over such an {@code Uncollect} if the {@code Uncollect} is not
 * outer. For an empty collection, the LEFT correlate gives NULL in the
 * pass-through columns, but the merged outer {@code Uncollect} keeps their
 * values.
 *
 * <p>With {@link Config#OUTER} ({@link CoreRules#CORRELATE_UNCOLLECT_OUTER})
 * the rule instead performs a smaller rewrite that has no such requirement:
 * it moves the outer join semantics of a LEFT correlate onto the
 * {@code Uncollect}, leaving an INNER {@code Correlate} that
 * {@link UnnestDecorrelateRule} may then remove.
 *
 * <p>This rule is a generalization of {@link UnnestDecorrelateRule}.
 */
@Value.Enclosing
public class CorrelateUncollectMergeRule
    extends RelRule<CorrelateUncollectMergeRule.Config>
    implements TransformationRule {

  protected CorrelateUncollectMergeRule(Config config) {
    super(config);
  }

  /** The right input of a Correlate that this rule can convert. */
  private static class RightInput {
    /** Project between the Correlate and the Uncollect, or null. */
    final @Nullable Project project;
    final Uncollect uncollect;
    /** Input of the Uncollect. */
    final Project innerProject;

    private RightInput(@Nullable Project project, Uncollect uncollect,
        Project innerProject) {
      this.project = project;
      this.uncollect = uncollect;
      this.innerProject = innerProject;
    }

    private static boolean isValuesWithOneRow(RelNode rel) {
      return rel instanceof LogicalValues
          && ((LogicalValues) rel).getTuples().size() == 1;
    }

    /** Returns the parts of the right input of the matched Correlate if it
     * has the form [Project] - Uncollect - Project - Values with one row,
     * or null. If there is a Project above the Uncollect, the Values is not
     * an operand of the rule. */
    static @Nullable RightInput of(RelOptRuleCall call) {
      final RelNode rel2 = call.rel(2);
      final RelNode rel3 = call.rel(3);
      final RelNode rel4 = call.rel(4);
      if (rel2 instanceof Uncollect
          && rel3 instanceof Project
          && isValuesWithOneRow(rel4)) {
        return new RightInput(null, (Uncollect) rel2, (Project) rel3);
      }
      if (rel2 instanceof Project
          && rel3 instanceof Uncollect
          && rel4 instanceof Project
          && isValuesWithOneRow(((Project) rel4).getInput().stripped())) {
        return new RightInput((Project) rel2, (Uncollect) rel3, (Project) rel4);
      }
      return null;
    }
  }

  @Override public boolean matches(RelOptRuleCall call) {
    // Only INNER and LEFT join types should be possible.
    // Other kinds of join should have been rejected by the validator.
    final Correlate correlate = call.rel(0);
    final JoinRelType joinType = correlate.getJoinType();
    if (config.outerOnly()
        ? joinType != JoinRelType.LEFT
        : joinType != JoinRelType.INNER && joinType != JoinRelType.LEFT) {
      return false;
    }
    final RightInput right = RightInput.of(call);
    // The outer rewrite needs the Uncollect directly below the Correlate
    return right != null && (!config.outerOnly() || right.project == null);
  }

  /** Returns the number of output columns produced by unnesting a collection
   * of {@code type}, which must be a collection.
   *
   * <p>Must mirror the row-type derivation of {@link Uncollect}: a SQL MAP expands to
   * a key and a value column; a ROW element expands to one column per
   * ROW field when {@code expandStructFields}, else to a single column. */
  private static int expansionWidth(RelDataType type, boolean expandStructFields) {
    if (type instanceof MapSqlType) {
      return 2;
    }
    final RelDataType componentType = type.getComponentType();
    assert componentType != null : type + " is not a collection";
    if (expandStructFields && componentType.isStruct()) {
      return componentType.getFieldCount();
    }
    return 1;
  }

  @Override public void onMatch(RelOptRuleCall call) {
    if (config.outerOnly()) {
      pushOuterSemantics(call);
    } else {
      merge(call);
    }
  }

  private static void merge(RelOptRuleCall call) {
    final Correlate correlate = call.rel(0);
    final RelNode left = call.rel(1);
    final RightInput right = requireNonNull(RightInput.of(call));
    final Project rightProject = right.project;
    final Uncollect uncollect = right.uncollect;
    final Project innerProject = right.innerProject;
    final JoinRelType joinType = correlate.getJoinType();

    final CorrelationId corId = correlate.getCorrelationId();
    final int leftCount = left.getRowType().getFieldCount();

    if (joinType == JoinRelType.LEFT && !uncollect.isOuter
        && !uncollect.getPassthroughFieldIndices().isEmpty()) {
      return;
    }

    // Check that each expression in innerProject is a direct $cor0.field access;
    // bail out if not. For each expression, the left field that it reads.
    final List<Integer> leftFieldIndices = new ArrayList<>();
    for (RexNode expr : innerProject.getProjects()) {
      if (!(expr instanceof RexFieldAccess)) {
        return;
      }
      final RexFieldAccess fa = (RexFieldAccess) expr;
      if (!(fa.getReferenceExpr() instanceof RexCorrelVariable)) {
        return;
      }
      if (((RexCorrelVariable) fa.getReferenceExpr()).id != corId) {
        return;
      }
      leftFieldIndices.add(fa.getField().getIndex());
    }

    final ImmutableBitSet.Builder collBuilder = ImmutableBitSet.builder();
    for (int i : uncollect.getCollectionFieldIndices()) {
      collBuilder.set(leftFieldIndices.get(i));
    }
    final ImmutableBitSet collBitSet = collBuilder.build();
    final List<RelDataTypeField> leftFields = left.getRowType().getFieldList();
    final boolean expandStructFields = uncollect.expandStructFields;

    // Start offset of each collection's expansion block in the merged
    // Uncollect's output, which expands collections in ascending input-index
    // order after the passthrough fields.
    final int[] blockStart = new int[leftCount];
    int nextStart = leftCount;
    for (int c : collBitSet) {
      final RelDataType collType = leftFields.get(c).getType();
      if (collType.getSqlTypeName() == SqlTypeName.ANY) {
        // If type is not precisely known bail out
        return;
      }
      blockStart[c] = nextStart;
      nextStart += expansionWidth(collType, expandStructFields);
    }
    final int mergedOrdinality = nextStart;

    // For each output column of the right input, the source column that
    // produces it. The merged Uncollect passes each left field through at the
    // same index.
    List<Integer> rightSource = new ArrayList<>();
    for (int i : uncollect.getPassthroughFieldIndices()) {
      rightSource.add(leftFieldIndices.get(i));
    }
    for (int i : uncollect.getCollectionFieldIndices()) {
      final int c = leftFieldIndices.get(i);
      final int width = expansionWidth(leftFields.get(c).getType(), expandStructFields);
      for (int j = 0; j < width; j++) {
        rightSource.add(blockStart[c] + j);
      }
    }
    if (uncollect.withOrdinality) {
      rightSource.add(mergedOrdinality);
    }
    if (rightProject != null) {
      // The NULL values that a LEFT correlate adds for an empty collection
      // are the same before and after a field reference, but not before and
      // after other expressions
      final List<Integer> projectSource = new ArrayList<>();
      for (RexNode expr : rightProject.getProjects()) {
        if (!(expr instanceof RexInputRef)) {
          return;
        }
        projectSource.add(rightSource.get(((RexInputRef) expr).getIndex()));
      }
      rightSource = projectSource;
    }

    // For each output column the source column that produces it
    final List<Integer> outputSource = new ArrayList<>();
    for (int i = 0; i < leftCount; i++) {
      outputSource.add(i);
    }
    outputSource.addAll(rightSource);

    final List<RelDataTypeField> corFields = correlate.getRowType().getFieldList();
    if (outputSource.size() != corFields.size()) {
      return;
    }

    // An outer Uncollect emits a NULL-padded row for an empty collection even
    // under an INNER correlate, so the merged Uncollect must stay outer.
    final boolean isOuter = uncollect.isOuter || joinType == JoinRelType.LEFT;
    final RelBuilder builder = call.builder();
    builder.push(left)
        .uncollect(ImmutableBitSet.range(leftCount), collBitSet,
            uncollect.withOrdinality, expandStructFields, isOuter);

    final RexBuilder rexBuilder = correlate.getCluster().getRexBuilder();
    final List<RelDataTypeField> mergedFields = builder.peek().getRowType().getFieldList();
    final List<RexNode> exprs = new ArrayList<>();
    for (int i = 0; i < outputSource.size(); i++) {
      final int source = outputSource.get(i);
      final RelDataType mergedType = mergedFields.get(source).getType();
      final RelDataType corType = corFields.get(i).getType();
      RexNode ref = rexBuilder.makeInputRef(mergedType, source);
      if (!mergedType.equals(corType)) {
        if (!corType.isNullable()
            || !SqlTypeUtil.equalSansNullability(
                correlate.getCluster().getTypeFactory(), mergedType, corType)) {
          // Type derived for result is unexpected -- bail out
          return;
        }
        ref = rexBuilder.makeCast(corType, ref);
      }
      exprs.add(ref);
    }

    // Restore the correlate's column order and field names
    if (RexUtil.isIdentity(exprs, builder.peek().getRowType())) {
      builder.rename(correlate.getRowType().getFieldNames());
    } else {
      builder.project(exprs, correlate.getRowType().getFieldNames());
    }
    call.transformTo(builder.build());
  }

  /** Convert a Correlate[join=left]+Unnest into Correlate[join=inner]+Unnest(isOuter). */
  private static void pushOuterSemantics(RelOptRuleCall call) {
    final Correlate correlate = call.rel(0);
    if (correlate.getJoinType() != JoinRelType.LEFT) {
      return;
    }
    final Uncollect uncollect = call.rel(2);
    if (!uncollect.isOuter && !uncollect.getPassthroughFieldIndices().isEmpty()) {
      return;
    }
    // Note: this is correct even if uncollect(isOuter=[true]) already
    final Uncollect outerUncollect =
        Uncollect.create(uncollect.getTraitSet(), uncollect.getInput(),
            uncollect.withOrdinality, uncollect.getItemAliases(),
            uncollect.getPassthroughFieldIndices(),
            uncollect.getCollectionFieldIndices(),
            uncollect.expandStructFields, true);
    final RelNode newCorrelate =
        correlate.copy(correlate.getTraitSet(), correlate.getLeft(),
            outerUncollect, correlate.getCorrelationId(),
            correlate.getRequiredColumns(), JoinRelType.INNER);
    call.transformTo(newCorrelate);
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config {
    /** The operands accept both forms of the right input,
     * Uncollect - Project - Values and Project - Uncollect - Project, because
     * the Project above the Uncollect is optional; {@link #matches} checks
     * that the operands have one of these forms. */
    Config DEFAULT = ImmutableCorrelateUncollectMergeRule.Config.of()
        .withOperandSupplier(b0 -> b0.operand(Correlate.class)
            .inputs(
                b1 -> b1.operand(RelNode.class).anyInputs(),
                b2 -> b2.operand(RelNode.class)
                    .predicate(r -> r instanceof Project || r instanceof Uncollect)
                    .oneInput(b3 -> b3.operand(RelNode.class)
                        .predicate(r -> r instanceof Uncollect || r instanceof Project)
                        .oneInput(b4 -> b4.operand(RelNode.class)
                            .predicate(r -> r instanceof Project || r instanceof LogicalValues)
                            .anyInputs()))))
        .as(Config.class);

    /** Configuration that only moves the outer join semantics of a LEFT
     * correlate onto the {@code Uncollect}, without eliminating the
     * correlate. */
    Config OUTER = DEFAULT
        .withDescription("CorrelateUncollectMergeRule(outer)")
        .as(Config.class)
        .withOuterOnly(true);

    /** Whether to only push the outer join semantics of a LEFT correlate
     * into the {@link Uncollect}, keeping the correlate; by default the rule
     * eliminates the correlate entirely. */
    @Value.Default default boolean outerOnly() {
      return false;
    }

    Config withOuterOnly(boolean outerOnly);

    @Override default CorrelateUncollectMergeRule toRule() {
      return new CorrelateUncollectMergeRule(this);
    }
  }
}
