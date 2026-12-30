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
package org.apache.calcite.piglet;

import org.apache.calcite.schema.Function;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlOperandMetadata;
import org.apache.calcite.sql.type.SqlOperandTypeInference;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

import org.apache.pig.FuncSpec;

import com.google.common.collect.ImmutableList;

import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Objects;

/** Pig user-defined function. */
public class PigUserDefinedFunction extends SqlUserDefinedFunction {
  public final @Nullable FuncSpec funcSpec;

  private PigUserDefinedFunction(SqlIdentifier opName,
      SqlReturnTypeInference returnTypeInference,
      @Nullable SqlOperandTypeInference operandTypeInference,
      SqlOperandMetadata operandMetadata,
      Function function,
      @Nullable FuncSpec funcSpec) {
    super(opName, SqlKind.OTHER_FUNCTION, returnTypeInference,
        operandTypeInference, operandMetadata, function,
        SqlFunctionCategory.USER_DEFINED_CONSTRUCTOR, SqlSyntax.FUNCTION);
    this.funcSpec = funcSpec;
  }

  public PigUserDefinedFunction(String name,
      SqlReturnTypeInference returnTypeInference,
      SqlOperandMetadata operandMetadata, Function function,
      @Nullable FuncSpec funcSpec) {
    this(new SqlIdentifier(ImmutableList.of(name), SqlParserPos.ZERO),
        returnTypeInference, null, operandMetadata, function, funcSpec);
  }

  public PigUserDefinedFunction(String name,
      SqlReturnTypeInference returnTypeInference,
      SqlOperandMetadata operandMetadata, Function function) {
    this(name, returnTypeInference, operandMetadata, function, null);
  }

  /** {@inheritDoc}
   *
   * <p>Piglet creates a new {@link Function} each time it converts a call to a
   * Pig UDF, so, unlike other user-defined function operators, two Pig UDF
   * operators are equal when they have the same name, {@link SqlKind kind},
   * and {@link FuncSpec}. They are not required to wrap the same
   * {@code Function} instance.
   *
   * <p>{@code FuncSpec} does not implement {@code equals}. Equality uses its
   * class name and constructor arguments, which identify the UDF. Operators
   * without a {@code FuncSpec}, such as {@code PIG_TUPLE} and {@code PIG_BAG},
   * are equal when their names match. */
  @Override public boolean equals(@Nullable Object obj) {
    if (this == obj) {
      return true;
    }
    if (!(obj instanceof PigUserDefinedFunction)) {
      return false;
    }
    final PigUserDefinedFunction that = (PigUserDefinedFunction) obj;
    return getName().equals(that.getName())
        && getKind() == that.getKind()
        && equalSpec(funcSpec, that.funcSpec);
  }

  @Override public int hashCode() {
    return Objects.hash(getName(), getKind(), specHash(funcSpec));
  }

  /** {@code FuncSpec} has no {@code equals}, so compare the fields that
   * identify the UDF. */
  private static boolean equalSpec(@Nullable FuncSpec a, @Nullable FuncSpec b) {
    if (a == b) {
      return true;
    }
    if (a == null || b == null) {
      return false;
    }
    return Objects.equals(a.getClassName(), b.getClassName())
        && Arrays.equals(a.getCtorArgs(), b.getCtorArgs());
  }

  private static int specHash(@Nullable FuncSpec funcSpec) {
    if (funcSpec == null) {
      return 0;
    }
    return Objects.hash(funcSpec.getClassName(),
        Arrays.hashCode(funcSpec.getCtorArgs()));
  }
}
