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
package org.apache.calcite.sql;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.AggregateFunction;
import org.apache.calcite.schema.Function;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlUserDefinedAggFunction;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;
import org.apache.calcite.util.Optionality;

import com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;

/** Test cases for
 * <a href="https://issues.apache.org/jira/browse/CALCITE-8083">[CALCITE-8083]
 * SqlFunction equality should include its qualified identifier</a>.
 * */
class SqlFunctionTest {
  private static final Function FUNCTION =
      new Function() {
        @Override public List<FunctionParameter> getParameters() {
          return ImmutableList.of();
        }
      };

  private static final AggregateFunction AGGREGATE_FUNCTION =
      new AggregateFunction() {
        @Override public List<FunctionParameter> getParameters() {
          return ImmutableList.of();
        }

        @Override public RelDataType getReturnType(RelDataTypeFactory typeFactory) {
          return typeFactory.createSqlType(SqlTypeName.INTEGER);
        }
      };

  @Test void testFunctionIdentifierAffectsEquality() {
    final SqlFunction db1Function = userDefinedFunction("db1", "f");
    final SqlFunction db1FunctionCopy = userDefinedFunction("db1", "f");
    final SqlFunction db2Function = userDefinedFunction("db2", "f");

    assertThat(db1Function, equalTo(db1FunctionCopy));
    assertThat(db1Function.hashCode(), equalTo(db1FunctionCopy.hashCode()));
    assertThat(db1Function, not(equalTo(db2Function)));
    assertThat(db1Function, not(equalTo(userDefinedFunction("f"))));
  }

  @Test void testAggregateFunctionIdentifierAffectsEquality() {
    final SqlFunction db1Function = userDefinedAggregateFunction("db1", "agg");
    final SqlFunction db1FunctionCopy = userDefinedAggregateFunction("db1", "agg");
    final SqlFunction db2Function = userDefinedAggregateFunction("db2", "agg");

    assertThat(db1Function, equalTo(db1FunctionCopy));
    assertThat(db1Function.hashCode(), equalTo(db1FunctionCopy.hashCode()));
    assertThat(db1Function, not(equalTo(db2Function)));
    assertThat(db1Function, not(equalTo(userDefinedAggregateFunction("agg"))));
  }

  @Test void testBuiltInFunctionWithoutIdentifierKeepsEquality() {
    final SqlFunction builtIn1 =
        new SqlFunction("f", SqlKind.OTHER_FUNCTION, ReturnTypes.ARG0, null,
            null, SqlFunctionCategory.USER_DEFINED_FUNCTION);
    final SqlFunction builtIn2 =
        new SqlFunction("f", SqlKind.OTHER_FUNCTION, ReturnTypes.ARG0, null,
            null, SqlFunctionCategory.USER_DEFINED_FUNCTION);

    assertThat(builtIn1, equalTo(builtIn2));
    assertThat(builtIn1.hashCode(), is(builtIn2.hashCode()));
    assertThat(builtIn1, not(equalTo(userDefinedFunction("f"))));
  }

  private static SqlFunction userDefinedFunction(String... names) {
    return new SqlUserDefinedFunction(
        identifier(names), SqlKind.OTHER_FUNCTION, ReturnTypes.ARG0, null, null,
        FUNCTION);
  }

  private static SqlFunction userDefinedAggregateFunction(String... names) {
    return new SqlUserDefinedAggFunction(
        identifier(names), SqlKind.OTHER_FUNCTION, ReturnTypes.ARG0, null, null,
        AGGREGATE_FUNCTION, false, false, Optionality.FORBIDDEN);
  }

  private static SqlIdentifier identifier(String... names) {
    return new SqlIdentifier(ImmutableList.copyOf(names), SqlParserPos.ZERO);
  }
}
