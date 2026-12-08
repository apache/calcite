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
package org.apache.calcite.rex;

import org.apache.calcite.linq4j.Ord;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.Litmus;

import com.google.common.collect.ImmutableList;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Represents a lambda expression.
 */
public class RexLambda extends RexNode {
  //~ Instance fields --------------------------------------------------------

  private final List<RexLambdaRef> parameters;
  private final RexNode expression;

  //~ Constructors -----------------------------------------------------------

  /** Checks the de Bruijn indexes of a lambda (see {@link RexLambdaRef}):
   * parameter i has index i, and each reference in {@code expression} to a
   * parameter of this lambda has the name of that parameter.
   *
   * <p>For example, the outer lambda {@code x -> ...} contains the inner
   * lambda {@code y -> y > x}. The scope of a lambda is its body, marked
   * with {@code ^}:
   *
   * <pre>{@code
   * x -> EXISTS(b, y -> y > x) AND x > 0
   *                     ^^^^^             scope of the inner lambda
   *      ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^  scope of the outer lambda
   * }</pre>
   *
   * <p>In the scope of the outer lambda, outside the scope of the inner
   * lambda, X has index 0, as in {@code x > 0}. In the scope of the inner
   * lambda, Y has index 0 and X has index 1, as in {@code y > x}: the
   * reference to X passes the parameter of the inner lambda. */
  private static void checkParameterIndexes(List<RexLambdaRef> parameters,
      RexNode expression) {
    for (Ord<RexLambdaRef> parameter : Ord.zip(parameters)) {
      Litmus.THROW.check(parameter.e.getIndex() == parameter.i,
          "Parameter {} of a lambda has index {}", parameter.e.getName(),
          parameter.e.getIndex());
    }
    expression.accept(new RexVisitorImpl<@Nullable Void>(true) {
      /** Number of parameters of the inner lambdas in {@code expression}
       * whose scope contains the current node. In the example above, 1 in
       * the scope of the inner lambda, else 0. */
      int nestedParameterCount = 0;

      @Override public @Nullable Void visitLambda(RexLambda lambda) {
        final int count = lambda.getParameters().size();
        nestedParameterCount += count;
        lambda.getExpression().accept(this);
        nestedParameterCount -= count;
        return null;
      }

      @Override public @Nullable Void visitLambdaRef(RexLambdaRef ref) {
        // The ordinal of the parameter of this lambda that the reference
        // refers to. There are three cases:
        // * ordinal < 0: the reference refers to a parameter of an inner
        //   lambda, such as Y in the example above. The inner lambda
        //   checks it.
        // * ordinal >= the number of parameters of this lambda: the
        //   reference refers to a parameter of an outer lambda. For
        //   example, if this lambda is the inner lambda "y -> y > x", it
        //   has one parameter, and X has index 1, thus ordinal 1. The
        //   outer lambda checks it.
        // * else, the reference refers to the parameter of this lambda with
        //   this ordinal, and must have its name.
        final int ordinal = ref.getIndex() - nestedParameterCount;
        if (ordinal >= 0 && ordinal < parameters.size()) {
          final RexLambdaRef parameter = parameters.get(ordinal);
          Litmus.THROW.check(ref.getName().equals(parameter.getName()),
              "Lambda reads {} with index {}, which refers to its parameter {}",
              ref.getName(), ref.getIndex(), parameter.getName());
        }
        return null;
      }
    });
  }

  RexLambda(List<RexLambdaRef> parameters, RexNode expression) {
    this.parameters = ImmutableList.copyOf(parameters);
    this.expression = requireNonNull(expression, "expression");
    checkParameterIndexes(this.parameters, expression);
  }

  //~ Methods ----------------------------------------------------------------

  @Override public RelDataType getType() {
    return expression.getType();
  }

  @Override public SqlKind getKind() {
    return SqlKind.LAMBDA;
  }

  @Override public <R extends @Nullable Object> R accept(RexVisitor<R> visitor) {
    return visitor.visitLambda(this);
  }

  @Override public <R extends @Nullable Object, P extends @Nullable Object> R accept(
      RexBiVisitor<R, P> visitor, P arg) {
    return visitor.visitLambda(this, arg);
  }

  public RexNode getExpression() {
    return expression;
  }

  public List<RexLambdaRef> getParameters() {
    return parameters;
  }

  /** Returns the names used in the body of this lambda
   * (see {@link #withParameterNames}): the names of the parameters of the
   * inner lambdas, and the names of the references to parameters of outer
   * lambdas. For the lambda {@code x -> EXISTS(b, y -> y > w)} in
   * {@code w -> EXISTS(a, x -> EXISTS(b, y -> y > w))}, they are Y and W. */
  public Set<String> getUsedNames() {
    final Set<String> parameterNames = new HashSet<>();
    for (RexLambdaRef parameter : parameters) {
      parameterNames.add(parameter.getName());
    }
    final Set<String> names = new HashSet<>();
    expression.accept(new RexVisitorImpl<@Nullable Void>(true) {
      @Override public @Nullable Void visitLambda(RexLambda lambda) {
        for (RexLambdaRef parameter : lambda.getParameters()) {
          names.add(parameter.getName());
        }
        return super.visitLambda(lambda);
      }

      @Override public @Nullable Void visitLambdaRef(RexLambdaRef ref) {
        // A reference with another name refers to a parameter of an inner
        // lambda, whose name is added above, or of an outer lambda
        if (!parameterNames.contains(ref.getName())) {
          names.add(ref.getName());
        }
        return null;
      }
    });
    return names;
  }

  /** Returns this lambda with its parameters alpha-renamed.
   *
   * <p>Each new name must be fresh, unless it is the current name of the
   * parameter: it differs from the other new names and from the names in
   * {@link #getUsedNames()}, that is, from the names of the parameters of
   * inner lambdas and of the references to parameters of outer lambdas.
   * A name that is not fresh would capture references. Renaming X to Y in
   * {@code x -> EXISTS(b, y -> y > x)} would give
   * {@code y -> EXISTS(b, y -> y > y)}, where the inner lambda captures the
   * renamed reference. Renaming X to W in {@code w -> EXISTS(b, x -> x > w)}
   * would give {@code w -> EXISTS(b, w -> w > w)}, where the renamed
   * parameter captures the reference to W. This method throws if a name is
   * not fresh.
   *
   * <p>Each reference in the body to a parameter of this lambda gets the new
   * name, and keeps its index. For example, renaming X in
   * {@code x -> EXISTS(b, y -> y > x)} renames the reference to X in
   * {@code y > x}.
   *
   * @param freshNames New names of the parameters, one for each parameter,
   *                   in order */
  public RexLambda withParameterNames(List<String> freshNames) {
    final Set<String> usedNames = getUsedNames();
    final Set<String> newNames = new HashSet<>();
    for (Ord<RexLambdaRef> p : Ord.zip(parameters)) {
      final String name = freshNames.get(p.i);
      Litmus.THROW.check(newNames.add(name),
          "Cannot give the name {} to two parameters of a lambda", name);
      Litmus.THROW.check(name.equals(p.e.getName())
              || !usedNames.contains(name),
          "Cannot rename lambda parameter {} to {}: the name is not fresh",
          p.e.getName(), name);
    }
    final List<RexLambdaRef> newParameters = new ArrayList<>();
    for (Ord<RexLambdaRef> p : Ord.zip(parameters)) {
      newParameters.add(
          new RexLambdaRef(p.e.getIndex(), freshNames.get(p.i),
              p.e.getType()));
    }
    final RexNode newExpression = expression.accept(new RexShuttle() {
      // TODO: remove innerNames when it's known that it's illegal to build a
      // lambda whose parameter has the name of a parameter of an inner lambda

      /** Names of the parameters of the inner lambdas whose scope contains
       * the current node. */
      final List<String> innerNames = new ArrayList<>();

      @Override public RexNode visitLambda(RexLambda lambda) {
        final int size = innerNames.size();
        for (RexLambdaRef parameter : lambda.getParameters()) {
          innerNames.add(parameter.getName());
        }
        final RexNode e = super.visitLambda(lambda);
        // Remove the names added above: outside the scope of the inner
        // lambda, its parameters are not visible
        innerNames.subList(size, innerNames.size()).clear();
        return e;
      }

      @Override public RexNode visitLambdaRef(RexLambdaRef ref) {
        if (innerNames.contains(ref.getName())) {
          // A parameter of an inner lambda has this name and hides the
          // parameter of this lambda
          return ref;
        }
        for (int i = 0; i < parameters.size(); i++) {
          if (parameters.get(i).getName().equals(ref.getName())) {
            // Change only the name: the index of the reference may differ
            // from the index of the parameter
            return new RexLambdaRef(ref.getIndex(), freshNames.get(i),
                ref.getType());
          }
        }
        return ref;
      }
    });
    return new RexLambda(newParameters, newExpression);
  }

  @Override public boolean equals(@Nullable Object o) {
    return this == o
        || o instanceof RexLambda
        && expression.equals(((RexLambda) o).expression)
        && parameters.equals(((RexLambda) o).parameters);
  }

  @Override public int hashCode() {
    return Objects.hash(expression, parameters);
  }

  @Override public String toString() {
    if (digest == null) {
      StringBuilder sb = new StringBuilder();
      sb.append("(");
      for (Ord<RexLambdaRef> ord : Ord.zip(parameters)) {
        final RexLambdaRef parameter = ord.e;
        if (ord.i != 0) {
          sb.append(", ");
        }
        sb.append(parameter.getName());
      }
      sb.append(") -> ");
      sb.append(expression);
      digest = sb.toString();
    }
    return digest;
  }
}
