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

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.AggregateFunction;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.schema.ScalarFunction;
import org.apache.calcite.schema.TableMacro;
import org.apache.calcite.schema.TranslatableTable;
import org.apache.calcite.schema.impl.AggregateFunctionImpl;
import org.apache.calcite.schema.impl.ScalarFunctionImpl;
import org.apache.calcite.schema.impl.TableMacroImpl;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.util.Optionality;

import com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;

import static java.util.Objects.requireNonNull;

/**
 * Tests the equality of user-defined operators: operators with the same name
 * that wrap different {@link org.apache.calcite.schema.Function}s are not
 * equal, and operators that wrap the same function are equal even if the
 * schema created a new {@code Function} object for each.
 *
 * <p>For example, {@code a.f(1)} and {@code b.f(1)} are calls to two different
 * functions that happen to share a simple name. Operator equality must tell
 * them apart, otherwise {@code RexCall.equals} and
 * {@code RelNode.deepEquals} treat them as the same call.
 */
class SqlUserDefinedFunctionEqualityTest {

  /** Two methods standing in for two different functions called "f". */
  public static class Fns {
    public static int one(int x) {
      return 1;
    }

    public static int two(int x) {
      return 2;
    }
  }

  private static ScalarFunction scalar(String method) {
    try {
      return ScalarFunctionImpl.create(Fns.class.getMethod(method, int.class));
    } catch (NoSuchMethodException e) {
      throw new AssertionError(e);
    }
  }

  private static SqlUserDefinedFunction scalarOp(String schema,
      ScalarFunction function) {
    return new SqlUserDefinedFunction(
        new SqlIdentifier(ImmutableList.of(schema, "F"), SqlParserPos.ZERO),
        SqlKind.OTHER_FUNCTION, ReturnTypes.INTEGER, null, null, function);
  }

  @Test void testScalarSameFunctionIsEqual() {
    final ScalarFunction f = scalar("one");
    final SqlUserDefinedFunction op1 = scalarOp("A", f);
    final SqlUserDefinedFunction op2 = scalarOp("A", f);
    assertThat(op1.equals(op2), is(true));
    assertThat(op1.hashCode(), is(op2.hashCode()));
  }

  /** A schema that creates a new {@code ScalarFunctionImpl} on each lookup
   * must still produce equal operators and equal calls. */
  @Test void testScalarFreshFunctionFromSameMethodIsEqual() {
    final SqlUserDefinedFunction op1 = scalarOp("A", scalar("one"));
    final SqlUserDefinedFunction op2 = scalarOp("A", scalar("one"));
    assertThat(op1.equals(op2), is(true));
    assertThat(op1.hashCode(), is(op2.hashCode()));

    final RexBuilder rexBuilder = new RexBuilder(new JavaTypeFactoryImpl());
    final RexNode one = rexBuilder.makeExactLiteral(java.math.BigDecimal.ONE);
    assertThat(rexBuilder.makeCall(op1, ImmutableList.of(one)),
        is(rexBuilder.makeCall(op2, ImmutableList.of(one))));
  }

  /** Same for aggregate functions and table macros created by reflection. */
  @Test void testAggAndMacroFreshFunctionFromSameClassIsEqual() {
    final AggregateFunction agg1 =
        requireNonNull(AggregateFunctionImpl.create(MySum.class));
    final AggregateFunction agg2 =
        requireNonNull(AggregateFunctionImpl.create(MySum.class));
    assertThat(agg1 == agg2, is(false));
    assertThat(aggOp("A", agg1).equals(aggOp("A", agg2)), is(true));
    assertThat(aggOp("A", agg1).hashCode(), is(aggOp("A", agg2).hashCode()));

    final TableMacro macro1 = requireNonNull(TableMacroImpl.create(MyMacro.class));
    final TableMacro macro2 = requireNonNull(TableMacroImpl.create(MyMacro.class));
    assertThat(macro1 == macro2, is(false));
    assertThat(macroOp("A", macro1).equals(macroOp("A", macro2)), is(true));
    assertThat(macroOp("A", macro1).hashCode(),
        is(macroOp("A", macro2).hashCode()));
  }

  /** Aggregate function implemented by reflection. */
  public static class MySum {
    public static long init() {
      return 0L;
    }

    public static long add(long accumulator, int v) {
      return accumulator + v;
    }
  }

  /** Table macro implemented by reflection. */
  public static class MyMacro {
    public static TranslatableTable eval(String s) {
      throw new UnsupportedOperationException();
    }
  }

  /** Same simple name, different functions: must not be equal. */
  @Test void testScalarDifferentFunctionIsNotEqual() {
    final SqlUserDefinedFunction a = scalarOp("A", scalar("one"));
    final SqlUserDefinedFunction b = scalarOp("B", scalar("two"));
    assertThat(a.getName(), is(b.getName()));
    assertThat(a.equals(b), is(false));
  }

  /** Same qualified name, different functions. Comparing only
   * {@code sqlIdentifier} would not tell these apart. */
  @Test void testScalarSameQualifiedNameDifferentFunctionIsNotEqual() {
    final SqlUserDefinedFunction a = scalarOp("A", scalar("one"));
    final SqlUserDefinedFunction b = scalarOp("A", scalar("two"));
    assertThat(a.getName(), is(b.getName()));
    assertThat(a.getNameAsId().names, is(b.getNameAsId().names));
    assertThat(a.equals(b), is(false));
  }

  /** The impact: calls to different functions must not be equal. */
  @Test void testRexCallsToDifferentFunctionsAreNotEqual() {
    final RelDataTypeFactory typeFactory = new JavaTypeFactoryImpl();
    final RexBuilder rexBuilder = new RexBuilder(typeFactory);
    final RexNode one = rexBuilder.makeExactLiteral(java.math.BigDecimal.ONE);
    final RexNode callA =
        rexBuilder.makeCall(scalarOp("A", scalar("one")), ImmutableList.of(one));
    final RexNode callB =
        rexBuilder.makeCall(scalarOp("B", scalar("two")), ImmutableList.of(one));
    assertThat(callA.equals(callB), is(false));
    assertThat(callA, not(callB));
  }

  @Test void testAggSameFunctionIsEqual() {
    final AggregateFunction f = aggFunction();
    final SqlUserDefinedAggFunction op1 = aggOp("A", f);
    final SqlUserDefinedAggFunction op2 = aggOp("A", f);
    assertThat(op1.equals(op2), is(true));
    assertThat(op1.hashCode(), is(op2.hashCode()));
  }

  /** Same qualified name, different function classes: not equal. */
  @Test void testAggDifferentFunctionIsNotEqual() {
    final SqlUserDefinedAggFunction a = aggOp("A", aggFunction());
    final SqlUserDefinedAggFunction b = aggOp("A", otherAggFunction());
    assertThat(a.getName(), is(b.getName()));
    assertThat(a.getNameAsId().names, is(b.getNameAsId().names));
    assertThat(a.equals(b), is(false));
  }

  /** A schema may create a new instance of a function class that does not
   * override {@code equals} on each lookup. Instances of the same class
   * with the same qualified name are the same function; with a different
   * qualified name they are not. */
  @Test void testAggFreshCustomFunctionIsEqual() {
    final SqlUserDefinedAggFunction a1 = aggOp("A", aggFunction());
    final SqlUserDefinedAggFunction a2 = aggOp("A", aggFunction());
    assertThat(a1.equals(a2), is(true));
    assertThat(a1.hashCode(), is(a2.hashCode()));
    assertThat(a1.equals(aggOp("B", aggFunction())), is(false));
  }

  @Test void testTableMacroSameFunctionIsEqual() {
    final TableMacro macro = tableMacro();
    final SqlUserDefinedTableMacro op1 = macroOp("A", macro);
    final SqlUserDefinedTableMacro op2 = macroOp("A", macro);
    assertThat(op1.equals(op2), is(true));
    assertThat(op1.hashCode(), is(op2.hashCode()));
  }

  /** Same qualified name, different macro classes: not equal. */
  @Test void testTableMacroDifferentFunctionIsNotEqual() {
    final SqlUserDefinedTableMacro a = macroOp("A", tableMacro());
    final SqlUserDefinedTableMacro b = macroOp("A", otherTableMacro());
    assertThat(a.getName(), is(b.getName()));
    assertThat(a.getNameAsId().names, is(b.getNameAsId().names));
    assertThat(a.equals(b), is(false));
  }

  @Test void testTableMacroFreshCustomFunctionIsEqual() {
    final SqlUserDefinedTableMacro a1 = macroOp("A", tableMacro());
    final SqlUserDefinedTableMacro a2 = macroOp("A", tableMacro());
    assertThat(a1.equals(a2), is(true));
    assertThat(a1.hashCode(), is(a2.hashCode()));
    assertThat(a1.equals(macroOp("B", tableMacro())), is(false));
  }

  /** The case from the review: a custom scalar function, created anew on
   * each lookup, called twice, as in {@code SELECT myf(x), myf(x)}. */
  @Test void testScalarFreshCustomFunctionIsEqual() {
    final SqlUserDefinedFunction op1 = scalarOp("A", new MyScalarFunction());
    final SqlUserDefinedFunction op2 = scalarOp("A", new MyScalarFunction());
    assertThat(op1.equals(op2), is(true));
    assertThat(op1.hashCode(), is(op2.hashCode()));
    assertThat(op1.equals(scalarOp("B", new MyScalarFunction())), is(false));

    final RexBuilder rexBuilder = new RexBuilder(new JavaTypeFactoryImpl());
    final RexNode one = rexBuilder.makeExactLiteral(java.math.BigDecimal.ONE);
    assertThat(rexBuilder.makeCall(op1, ImmutableList.of(one)),
        is(rexBuilder.makeCall(op2, ImmutableList.of(one))));
  }

  /** Scalar function that does not override {@code equals}. */
  private static class MyScalarFunction implements ScalarFunction {
    @Override public List<FunctionParameter> getParameters() {
      return ImmutableList.of();
    }

    @Override public RelDataType getReturnType(RelDataTypeFactory tf) {
      return tf.createJavaType(int.class);
    }
  }

  private static SqlUserDefinedAggFunction aggOp(String schema,
      AggregateFunction function) {
    return new SqlUserDefinedAggFunction(
        new SqlIdentifier(ImmutableList.of(schema, "F"), SqlParserPos.ZERO),
        SqlKind.OTHER_FUNCTION, ReturnTypes.INTEGER, null, null, function,
        false, false, Optionality.FORBIDDEN);
  }

  private static SqlUserDefinedTableMacro macroOp(String schema,
      TableMacro macro) {
    return new SqlUserDefinedTableMacro(
        new SqlIdentifier(ImmutableList.of(schema, "F"), SqlParserPos.ZERO),
        SqlKind.OTHER_FUNCTION, ReturnTypes.CURSOR, null, null, macro);
  }

  /** Distinct instance on each call, as a schema that builds a new function
   * per lookup would produce. */
  private static AggregateFunction aggFunction() {
    return new AggregateFunction() {
      @Override public List<FunctionParameter> getParameters() {
        return ImmutableList.of();
      }

      @Override public RelDataType getReturnType(RelDataTypeFactory tf) {
        return tf.createJavaType(int.class);
      }
    };
  }

  private static TableMacro tableMacro() {
    return new TableMacro() {
      @Override public TranslatableTable apply(List<? extends Object> arguments) {
        throw new UnsupportedOperationException();
      }

      @Override public List<FunctionParameter> getParameters() {
        return ImmutableList.of();
      }
    };
  }

  /** Like {@link #aggFunction()}, but a different class. */
  private static AggregateFunction otherAggFunction() {
    return new AggregateFunction() {
      @Override public List<FunctionParameter> getParameters() {
        return ImmutableList.of();
      }

      @Override public RelDataType getReturnType(RelDataTypeFactory tf) {
        return tf.createJavaType(long.class);
      }
    };
  }

  /** Like {@link #tableMacro()}, but a different class. */
  private static TableMacro otherTableMacro() {
    return new TableMacro() {
      @Override public TranslatableTable apply(List<? extends Object> arguments) {
        throw new IllegalStateException();
      }

      @Override public List<FunctionParameter> getParameters() {
        return ImmutableList.of();
      }
    };
  }
}
