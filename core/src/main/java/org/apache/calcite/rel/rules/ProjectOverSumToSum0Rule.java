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
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

import org.immutables.value.Value;

/**
 * Planner rule that converts a windowed SUM to SUM0 in a {@link Project}
 * if the result of the SUM is not nullable.
 *
 * <p>SUM returns null if the frame is empty or all arguments are null,
 * whereas SUM0 returns zero.
 */
public class ProjectOverSumToSum0Rule
    extends RelRule<ProjectOverSumToSum0Rule.Config>
    implements TransformationRule {

  /** Creates a ProjectOverSumToSum0Rule. */
  protected ProjectOverSumToSum0Rule(ProjectOverSumToSum0Rule.Config config) {
    super(config);
  }

  @Override public boolean matches(RelOptRuleCall call) {
    final Project project = call.rel(0);
    return project.getVariablesSet().isEmpty();
  }

  @Override public void onMatch(final RelOptRuleCall call) {
    final Project project = call.rel(0);
    final RelNode result = project.accept(new RexShuttle() {
      @Override protected SqlAggFunction visitOverAggFunction(RexOver over) {
        final SqlAggFunction op = over.getAggOperator();
        return op == SqlStdOperatorTable.SUM && !over.getType().isNullable()
            ? SqlStdOperatorTable.SUM0 : op;
      }
    });
    if (result != project) {
      call.transformTo(result);
    }
  }

  /** Rule configuration. */
  @Value.Immutable
  public interface Config extends RelRule.Config {
    ProjectOverSumToSum0Rule.Config DEFAULT =
        ImmutableConfig.of()
            .withOperandSupplier(b ->
                b.operand(Project.class)
                    .predicate(Project::containsOver)
                    .anyInputs())
            .withDescription("ProjectOverSumToSum0Rule");

    @Override default ProjectOverSumToSum0Rule toRule() {
      return new ProjectOverSumToSum0Rule(this);
    }
  }
}
