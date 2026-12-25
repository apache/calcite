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
package org.apache.calcite.sql.validate;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.schema.Function;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.type.SqlOperandMetadata;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlOperandTypeInference;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.util.Util;

import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;

/**
 * User-defined scalar function.
 *
 * <p>Created by the validator, after resolving a function call to a function
 * defined in a Calcite schema.
 *
 * <p>Operators of this class are equal only if they wrap an equal
 * {@link Function}. The standard {@code Function} implementations, such as
 * {@link org.apache.calcite.schema.impl.ScalarFunctionImpl}, are equal if they
 * are based on the same Java method. If a {@code Function} class does not
 * override {@code equals}, two operators that wrap different instances are
 * equal if the instances have the same class and the operators have the same
 * qualified name, as written in the call; so {@code f(x)} and {@code s.f(x)}
 * are not equal even if both resolve to {@code s.f}.
 * {@code org.apache.calcite.piglet.PigUserDefinedFunction} is the exception:
 * Piglet builds a new {@code Function} for every call, and that subclass
 * compares the name, kind, and Pig function spec instead.
 */
public class SqlUserDefinedFunction extends SqlFunction {
  /** Whether the class of a function overrides {@link Object#equals}. */
  private static final ClassValue<Boolean> OVERRIDES_EQUALS =
      new ClassValue<Boolean>() {
        @Override protected Boolean computeValue(Class<?> type) {
          try {
            return type.getMethod("equals", Object.class).getDeclaringClass()
                != Object.class;
          } catch (NoSuchMethodException e) {
            return false;
          }
        }
      };

  public final Function function;

  public final SqlSyntax syntax;

  @Deprecated // to be removed before 2.0
  public SqlUserDefinedFunction(SqlIdentifier opName,
      SqlReturnTypeInference returnTypeInference,
      @Nullable SqlOperandTypeInference operandTypeInference,
      @Nullable SqlOperandTypeChecker operandTypeChecker,
      List<RelDataType> paramTypes,
      Function function) {
    this(opName, SqlKind.OTHER_FUNCTION, returnTypeInference,
        operandTypeInference,
        operandTypeChecker instanceof SqlOperandMetadata
            ? (SqlOperandMetadata) operandTypeChecker : null, function);
    Util.discard(paramTypes); // no longer used
  }

  /** Creates a {@link SqlUserDefinedFunction}. */
  public SqlUserDefinedFunction(SqlIdentifier opName, SqlKind kind,
      SqlReturnTypeInference returnTypeInference,
      @Nullable SqlOperandTypeInference operandTypeInference,
      @Nullable SqlOperandMetadata operandMetadata,
      Function function) {
    this(opName, kind, returnTypeInference, operandTypeInference,
        operandMetadata, function, SqlFunctionCategory.USER_DEFINED_FUNCTION, SqlSyntax.FUNCTION);
  }

  /** Creates a {@link SqlUserDefinedFunction} with sql syntax. */
  public SqlUserDefinedFunction(SqlIdentifier opName, SqlKind kind,
      SqlReturnTypeInference returnTypeInference,
      @Nullable SqlOperandTypeInference operandTypeInference,
      @Nullable SqlOperandMetadata operandMetadata,
      Function function, SqlSyntax syntax) {
    this(opName, kind, returnTypeInference, operandTypeInference,
        operandMetadata, function, SqlFunctionCategory.USER_DEFINED_FUNCTION, syntax);
  }

  /** Constructor used internally and by derived classes. */
  protected SqlUserDefinedFunction(SqlIdentifier opName, SqlKind kind,
      SqlReturnTypeInference returnTypeInference,
      @Nullable SqlOperandTypeInference operandTypeInference,
      @Nullable SqlOperandMetadata operandMetadata,
      Function function,
      SqlFunctionCategory category, SqlSyntax syntax) {
    super(Util.last(opName.names), opName, kind, returnTypeInference,
        operandTypeInference, operandMetadata, category);
    this.function = function;
    this.syntax = syntax;
  }

  @Override public @Nullable SqlOperandMetadata getOperandTypeChecker() {
    return (SqlOperandMetadata) super.getOperandTypeChecker();
  }

  @Override public SqlSyntax getSyntax() {
    return syntax;
  }

  /**
   * Returns function that implements given operator call.
   *
   * @return function that implements given operator call
   */
  public Function getFunction() {
    return function;
  }

  /** Includes the wrapped {@link Function}. {@code SqlOperator.equals}
   * compares only class, simple name, and kind, so two user-defined
   * operators such as {@code A.F} and {@code B.F} would otherwise be equal.
   *
   * @see #sameFunction */
  @Override public boolean equals(@Nullable Object obj) {
    return obj instanceof SqlUserDefinedFunction
        && super.equals(obj)
        && sameFunction(this, function, (SqlUserDefinedFunction) obj,
            ((SqlUserDefinedFunction) obj).function);
  }

  @Override public int hashCode() {
    return Objects.hash(super.hashCode(), functionHash(function));
  }

  /** Returns whether two user-defined operators wrap the same function.
   *
   * <p>If the function's class overrides {@code equals}, as
   * {@link org.apache.calcite.schema.impl.ScalarFunctionImpl} and the other
   * standard implementations do, uses it. Otherwise, a schema may create a
   * new function object each time it is looked up, so two functions are the
   * same if they have the same class and the operators have the same
   * qualified name.
   *
   * <p>Used by the {@code equals} methods of this class,
   * {@link SqlUserDefinedAggFunction} and {@link SqlUserDefinedTableMacro};
   * pair with {@link #functionHash}. */
  static boolean sameFunction(SqlFunction op1, Object function1,
      SqlFunction op2, Object function2) {
    if (function1 == function2) {
      return true;
    }
    if (function1.getClass() != function2.getClass()) {
      return false;
    }
    if (OVERRIDES_EQUALS.get(function1.getClass())) {
      return function1.equals(function2);
    }
    return op1.getNameAsId().names.equals(op2.getNameAsId().names);
  }

  /** Returns a hash code consistent with {@link #sameFunction}. */
  static int functionHash(Object function) {
    return OVERRIDES_EQUALS.get(function.getClass())
        ? function.hashCode()
        : function.getClass().hashCode();
  }

  @SuppressWarnings("deprecation")
  @Override public List<String> getParamNames() {
    return Util.transform(function.getParameters(), FunctionParameter::getName);
  }
}
