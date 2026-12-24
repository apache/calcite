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
package org.apache.calcite.test;

import org.apache.calcite.piglet.PigUserDefinedFunction;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.impl.ScalarFunctionImpl;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;

import org.apache.pig.FuncSpec;

import com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;

/**
 * Tests the equality of {@link PigUserDefinedFunction} operators.
 */
class PigUserDefinedFunctionTest {
  /** Like Piglet, each call builds a new {@code Function} and a new
   * {@code FuncSpec}. */
  private static PigUserDefinedFunction op(String name, FuncSpec funcSpec)
      throws NoSuchMethodException {
    return new PigUserDefinedFunction(name, ReturnTypes.INTEGER, null,
        ScalarFunctionImpl.createUnsafe(Math.class.getMethod("abs", int.class)),
        funcSpec);
  }

  /** Two operators for the same UDF are equal even though Piglet created a
   * fresh function and a fresh spec for each one. */
  @Test void testSameUdfWithFreshFunctionIsEqual() throws Exception {
    final PigUserDefinedFunction a = op("MyUdf", new FuncSpec("MyUdf"));
    final PigUserDefinedFunction b = op("MyUdf", new FuncSpec("MyUdf"));
    assertThat(a.equals(b), is(true));
    assertThat(a.hashCode(), is(b.hashCode()));

    final RexBuilder rexBuilder =
        new RexBuilder(new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT));
    final RexNode one = rexBuilder.makeExactLiteral(BigDecimal.ONE);
    assertThat(
        rexBuilder.makeCall(a, ImmutableList.of(one)).equals(
        rexBuilder.makeCall(b, ImmutableList.of(one))), is(true));
  }

  /** Same name, different Pig function class: not equal. */
  @Test void testDifferentFuncSpecIsNotEqual() throws Exception {
    assertThat(
        op("MyUdf", new FuncSpec("com.a.MyUdf"))
            .equals(op("MyUdf", new FuncSpec("com.b.MyUdf"))),
        is(false));
  }

  /** Constructor arguments are part of the spec. {@code FuncSpec} itself
   * does not implement {@code equals}. */
  @Test void testDifferentConstructorArgsAreNotEqual() throws Exception {
    assertThat(
        op("Jython", new FuncSpec("Jython", new String[] {"a.py", "f"}))
            .equals(op("Jython", new FuncSpec("Jython", new String[] {"b.py", "f"}))),
        is(false));
  }

  @Test void testDifferentNameIsNotEqual() throws Exception {
    final FuncSpec funcSpec = new FuncSpec("MyUdf");
    assertThat(op("MyUdf", funcSpec).equals(op("OtherUdf", funcSpec)), is(false));
  }

  /** Operators without a spec, such as {@code PIG_TUPLE}, are equal when the
   * name matches, even if each call wrapped a new function. */
  @Test void testSameNameWithoutFuncSpecIsEqual() throws Exception {
    final PigUserDefinedFunction a = op("PIG_TUPLE", null);
    final PigUserDefinedFunction b = op("PIG_TUPLE", null);
    assertThat(a.equals(b), is(true));
    assertThat(a.hashCode(), is(b.hashCode()));
    assertThat(a.equals(op("PIG_BAG", null)), is(false));
  }
}
