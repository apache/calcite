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

import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPredicateList;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.Strong;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.metadata.NullSentinel;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeImpl;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.sql.SqlBasicFunction;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpecialOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlOperandTypeInference;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.type.SqlTypeAssignmentRule;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.RangeSets;
import org.apache.calcite.util.Sarg;
import org.apache.calcite.util.TestUtil;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.calcite.util.TimestampWithTimeZoneString;
import org.apache.calcite.util.Util;

import com.google.common.collect.Collections2;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;

import org.hamcrest.Matcher;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;

import static org.apache.calcite.test.Matchers.hasRex;
import static org.apache.calcite.test.Matchers.isRangeSet;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.lessThan;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import static java.util.Objects.requireNonNull;

/**
 * Unit tests for {@link RexProgram} and
 * {@link org.apache.calcite.rex.RexProgramBuilder}.
 */
class RexProgramTest extends RexProgramTestBase {
  /**
   * Tests construction of a RexProgram.
   */
  @Test void testBuildProgram() {
    final RexProgramBuilder builder = createProg(0);
    final RexProgram program = builder.getProgram(false);
    final String programString = program.toString();
    TestUtil.assertEqualsVerbose(
        "(expr#0..1=[{inputs}], expr#2=[+($0, 1)], expr#3=[77], "
            + "expr#4=[+($0, $1)], expr#5=[+($0, $0)], expr#6=[+($t4, $t2)], "
            + "a=[$t6], b=[$t5])",
        programString);

    // Normalize the program using the RexProgramBuilder.normalize API.
    // Note that unused expression '77' is eliminated, input refs (e.g. $0)
    // become local refs (e.g. $t0), and constants are assigned to locals.
    final RexProgram normalizedProgram = program.normalize(rexBuilder, null);
    final String normalizedProgramString = normalizedProgram.toString();
    TestUtil.assertEqualsVerbose(
        "(expr#0..1=[{inputs}], expr#2=[+($t0, $t1)], expr#3=[1], "
            + "expr#4=[+($t0, $t3)], expr#5=[+($t2, $t4)], "
            + "expr#6=[+($t0, $t0)], a=[$t5], b=[$t6])",
        normalizedProgramString);
  }

  /**
   * Tests construction and normalization of a RexProgram.
   */
  @Test void testNormalize() {
    final RexProgramBuilder builder = createProg(0);
    final String program = builder.getProgram(true).toString();
    TestUtil.assertEqualsVerbose(
        "(expr#0..1=[{inputs}], expr#2=[+($t0, $t1)], expr#3=[1], "
            + "expr#4=[+($t0, $t3)], expr#5=[+($t2, $t4)], "
            + "expr#6=[+($t0, $t0)], a=[$t5], b=[$t6])",
        program);
  }

  /**
   * Tests construction and normalization of a RexProgram.
   */
  @Test void testElimDups() {
    final RexProgramBuilder builder = createProg(1);
    final String unnormalizedProgram = builder.getProgram(false).toString();
    TestUtil.assertEqualsVerbose(
        "(expr#0..1=[{inputs}], expr#2=[+($0, 1)], expr#3=[77], "
            + "expr#4=[+($0, $1)], expr#5=[+($0, 1)], expr#6=[+($0, $t5)], "
            + "expr#7=[+($t4, $t2)], a=[$t7], b=[$t6])",
        unnormalizedProgram);

    // normalize eliminates duplicates (specifically "+($0, $1)")
    final RexProgramBuilder builder2 = createProg(1);
    final String program2 = builder2.getProgram(true).toString();
    TestUtil.assertEqualsVerbose(
        "(expr#0..1=[{inputs}], expr#2=[+($t0, $t1)], expr#3=[1], "
            + "expr#4=[+($t0, $t3)], expr#5=[+($t2, $t4)], "
            + "expr#6=[+($t0, $t4)], a=[$t5], b=[$t6])",
        program2);
  }

  /**
   * Tests how the condition is simplified.
   */
  @Test void testSimplifyCondition() {
    final RexProgram program = createProg(3).getProgram(false);
    assertThat(program,
        hasToString("(expr#0..1=[{inputs}], expr#2=[+($0, 1)], expr#3=[77], "
            + "expr#4=[+($0, $1)], expr#5=[+($0, 1)], expr#6=[+($0, $t5)], "
            + "expr#7=[+($t4, $t2)], expr#8=[5], expr#9=[>($t2, $t8)], "
            + "expr#10=[true], expr#11=[IS NOT NULL($t5)], expr#12=[false], "
            + "expr#13=[null:BOOLEAN], expr#14=[CASE($t9, $t10, $t11, $t12, $t13)], "
            + "expr#15=[NOT($t14)], a=[$t7], b=[$t6], $condition=[$t15])"));

    assertThat(program.normalize(rexBuilder, simplify),
        hasToString("(expr#0..1=[{inputs}], expr#2=[+($t0, $t1)], expr#3=[1], "
            + "expr#4=[+($t0, $t3)], expr#5=[+($t2, $t4)], "
            + "expr#6=[+($t0, $t4)], expr#7=[5], expr#8=[<=($t4, $t7)], "
            + "a=[$t5], b=[$t6], $condition=[$t8])"));
  }

  /**
   * Tests how the condition is simplified.
   */
  @Test void testSimplifyCondition2() {
    final RexProgram program = createProg(4).getProgram(false);
    assertThat(program,
        hasToString("(expr#0..1=[{inputs}], expr#2=[+($0, 1)], expr#3=[77], "
            + "expr#4=[+($0, $1)], expr#5=[+($0, 1)], expr#6=[+($0, $t5)], "
            + "expr#7=[+($t4, $t2)], expr#8=[5], expr#9=[>($t2, $t8)], "
            + "expr#10=[true], expr#11=[IS NOT NULL($t5)], expr#12=[false], "
            + "expr#13=[null:BOOLEAN], expr#14=[CASE($t9, $t10, $t11, $t12, $t13)], "
            + "expr#15=[NOT($t14)], expr#16=[IS TRUE($t15)], a=[$t7], b=[$t6], "
            + "$condition=[$t16])"));

    assertThat(program.normalize(rexBuilder, simplify),
        hasToString("(expr#0..1=[{inputs}], expr#2=[+($t0, $t1)], expr#3=[1], "
            + "expr#4=[+($t0, $t3)], expr#5=[+($t2, $t4)], "
            + "expr#6=[+($t0, $t4)], expr#7=[5], expr#8=[<=($t4, $t7)], "
            + "a=[$t5], b=[$t6], $condition=[$t8])"));
  }

  /**
   * Checks translation of AND(x, x).
   */
  @Test void testDuplicateAnd() {
    // RexProgramBuilder used to translate AND(x, x) to x.
    // Now it translates it to AND(x, x).
    // The optimization of AND(x, x) => x occurs at a higher level.
    final RexProgramBuilder builder = createProg(2);
    final String program = builder.getProgram(true).toString();
    TestUtil.assertEqualsVerbose(
        "(expr#0..1=[{inputs}], expr#2=[+($t0, $t1)], expr#3=[1], "
            + "expr#4=[+($t0, $t3)], expr#5=[+($t2, $t4)], "
            + "expr#6=[+($t0, $t0)], expr#7=[>($t2, $t0)], "
            + "a=[$t5], b=[$t6], $condition=[$t7])",
        program);
  }

  /**
   * Creates one of several programs. The program generated depends on the
   * {@code variant} parameter, as follows:
   *
   * <ol>
   * <li><code>select (x + y) + (x + 1) as a, (x + x) as b from t(x, y)</code>
   * <li><code>select (x + y) + (x + 1) as a, (x + (x + 1)) as b
   * from t(x, y)</code>
   * <li><code>select (x + y) + (x + 1) as a, (x + x) as b from t(x, y)
   * where ((x + y) &gt; x and (x + y) &gt; x) and (x + y) &gt; x</code>
   * <li><code>select (x + y) + (x + 1) as a, (x + (x + 1)) as b
   * from t(x, y)
   * where not case
   *           when x + 1 &gt; 5 then true
   *           when x + 1 is not null then false
   *           else null
   *           end</code>
   * <li>The same query, but the condition is
   * <code>(not case ... end) is true</code>
   * </ol>
   */
  private RexProgramBuilder createProg(int variant) {
    assert variant >= 0 && variant <= 4;
    List<RelDataType> types =
        Arrays.asList(
            typeFactory.createSqlType(SqlTypeName.INTEGER),
            typeFactory.createSqlType(SqlTypeName.INTEGER));
    List<String> names = Arrays.asList("x", "y");
    RelDataType inputRowType = typeFactory.createStructType(types, names);
    final RexProgramBuilder builder =
        new RexProgramBuilder(inputRowType, rexBuilder);
    // $t0 = x
    // $t1 = y
    // $t2 = $t0 + 1 (i.e. x + 1)
    final RexNode i0 = rexBuilder.makeInputRef(types.get(0), 0);
    RexLocalRef t2 =
        builder.addExpr(
            rexBuilder.makeCall(SqlStdOperatorTable.PLUS, i0, literal(1)));
    // $t3 = 77 (not used)
    RexLocalRef t3 = builder.addExpr(literal(77));
    Util.discard(t3);
    // $t4 = $t0 + $t1 (i.e. x + y)
    final RexNode i1 = rexBuilder.makeInputRef(types.get(1), 1);
    RexLocalRef t4 =
        builder.addExpr(rexBuilder.makeCall(SqlStdOperatorTable.PLUS, i0, i1));
    RexLocalRef t5;
    final @Nullable RexLocalRef t1;
    switch (variant) {
    case 0:
    case 2:
      // $t5 = $t0 + $t0 (i.e. x + x)
      t5 =
          builder.addExpr(
              rexBuilder.makeCall(SqlStdOperatorTable.PLUS, i0, i0));
      t1 = null;
      break;
    case 1:
    case 3:
    case 4:
      // $tx = $t0 + 1
      t1 =
          builder.addExpr(
              rexBuilder.makeCall(
                  SqlStdOperatorTable.PLUS,
                  i0, literal(1)));
      // $t5 = $t0 + $tx (i.e. x + (x + 1))
      t5 =
          builder.addExpr(
              rexBuilder.makeCall(
                  SqlStdOperatorTable.PLUS,
                  i0,
                  t1));
      break;
    default:
      throw new AssertionError("unexpected variant " + variant);
    }
    // $t6 = $t4 + $t2 (i.e. (x + y) + (x + 1))
    RexLocalRef t6 =
        builder.addExpr(
            rexBuilder.makeCall(
                SqlStdOperatorTable.PLUS,
                t4,
                t2));
    builder.addProject(t6.getIndex(), "a");
    builder.addProject(t5.getIndex(), "b");

    final RexLocalRef t7;
    final RexLocalRef t8;
    switch (variant) {
    case 2:
      // $t7 = $t4 > $i0 (i.e. (x + y) > x)
      t7 =
          builder.addExpr(
              rexBuilder.makeCall(
                  SqlStdOperatorTable.GREATER_THAN,
                  t4,
                  i0));
      // $t8 = $t7 AND $t7
      t8 =
          builder.addExpr(
              and(t7, t7));
      builder.addCondition(t8);
      builder.addCondition(t7);
      break;
    case 3:
    case 4:
      // $t7 = 5
      t7 = builder.addExpr(literal(5));
      // $t8 = $t2 > $t7 (i.e. (x + 1) > 5)
      t8 = builder.addExpr(gt(t2, t7));
      // $t9 = true
      final RexLocalRef t9 =
          builder.addExpr(trueLiteral);
      // $t10 = $t1 is not null (i.e. (x + 1) is not null)
      requireNonNull(t1, "t1");
      final RexLocalRef t10 =
          builder.addExpr(
              rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, t1));
      // $t11 = false
      final RexLocalRef t11 =
          builder.addExpr(falseLiteral);
      // $t12 = unknown
      final RexLocalRef t12 =
          builder.addExpr(nullBool);
      // $t13 = case when $t8 then $t9 when $t10 then $t11 else $t12 end
      final RexLocalRef t13 =
          builder.addExpr(case_(t8, t9, t10, t11, t12));
      // $t14 = not $t13 (i.e. not case ... end)
      final RexLocalRef t14 =
          builder.addExpr(not(t13));
      // don't add 't14 is true' - that is implicit
      if (variant == 3) {
        builder.addCondition(t14);
      } else {
        // $t15 = $14 is true
        final RexLocalRef t15 =
            builder.addExpr(
                isTrue(t14));
        builder.addCondition(t15);
      }
    }
    return builder;
  }

  /** Unit test for {@link org.apache.calcite.plan.Strong}. */
  @Test void testStrong() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);

    final ImmutableBitSet c = ImmutableBitSet.of();
    final ImmutableBitSet c0 = ImmutableBitSet.of(0);
    final ImmutableBitSet c1 = ImmutableBitSet.of(1);
    final ImmutableBitSet c01 = ImmutableBitSet.of(0, 1);
    final ImmutableBitSet c13 = ImmutableBitSet.of(1, 3);

    // input ref
    final RexInputRef i0 = rexBuilder.makeInputRef(intType, 0);
    final RexInputRef i1 = rexBuilder.makeInputRef(intType, 1);

    assertThat(Strong.isNull(i0, c0), is(true));
    assertThat(Strong.isNull(i0, c1), is(false));
    assertThat(Strong.isNull(i0, c01), is(true));
    assertThat(Strong.isNull(i0, c13), is(false));

    // literals are strong iff they are always null
    assertThat(Strong.isNull(trueLiteral, c), is(false));
    assertThat(Strong.isNull(trueLiteral, c13), is(false));
    assertThat(Strong.isNull(falseLiteral, c13), is(false));
    assertThat(Strong.isNull(nullInt, c), is(true));
    assertThat(Strong.isNull(nullInt, c13), is(true));
    assertThat(Strong.isNull(nullBool, c13), is(true));

    // AND is strong if one of its arguments is strong
    final RexNode andUnknownTrue = and(nullBool, trueLiteral);
    final RexNode andTrueUnknown = and(trueLiteral, nullBool);
    final RexNode andFalseTrue = and(falseLiteral, trueLiteral);

    assertThat(Strong.isNull(andUnknownTrue, c), is(false));
    assertThat(Strong.isNull(andTrueUnknown, c), is(false));
    assertThat(Strong.isNull(andFalseTrue, c), is(false));

    // If i0 is null, "i0 and i1 is null" is not necessarily null
    assertThat(Strong.isNull(and(i0, isNull(i1)), c0), is(false));
    // If i1 is null, "i0 and i1 is null" is not necessarily null
    assertThat(Strong.isNull(and(i0, isNull(i1)), c1), is(false));
    // If i0 and i1 are both null, "i0 and i1" is null
    assertThat(Strong.isNull(and(i0, i1), c01), is(true));
    assertThat(Strong.isNull(and(i0, i1), c1), is(false));
    // If i0 and i1 are both null, Strong does not decide "i0 and i1 is null"
    assertThat(Strong.isNull(and(i0, isNull(i1)), c01), is(false));
    // If i0 and i1 are both null, "i0 or i1" is null
    assertThat(Strong.isNull(or(i0, i1), c01), is(true));
    // If i0 is null, "i0 or i1" is not necessarily null
    assertThat(Strong.isNull(or(i0, i1), c0), is(false));
    assertThat(Strong.isNull(or(i0, i1), c1), is(false));

    // If i0 is null, then "i0 is not null" is false
    RexNode i0NotNull = isNotNull(i0);
    RexNode i1NotNull = isNotNull(i1);
    assertThat(Strong.isNull(i0NotNull, c0), is(false));
    assertThat(Strong.isNotTrue(i0NotNull, c0), is(true));
    assertThat(Strong.isNotTrue(or(i0NotNull, i1NotNull), c01), is(true));
    assertThat(Strong.isNotTrue(and(i0NotNull, i1NotNull), c1), is(true));

    // If i0 is null, then "not(i0 is not null)" is true.
    // Join-strengthening relies on this.
    RexNode notI0NotNull = not(isNotNull(i0));
    assertThat(Strong.isNull(notI0NotNull, c0), is(false));
    assertThat(Strong.isNotTrue(notI0NotNull, c0), is(false));

    // NULLIF(null, null): null
    // NULLIF(null, X): null
    // NULLIF(X, X/Y): null or X
    // NULLIF(X, null): X
    assertThat(Strong.isNull(nullIf(nullInt, nullInt), c), is(true));
    assertThat(Strong.isNull(nullIf(nullInt, trueLiteral), c), is(true));
    assertThat(Strong.isNull(nullIf(trueLiteral, trueLiteral), c), is(false));
    assertThat(Strong.isNull(nullIf(trueLiteral, falseLiteral), c), is(false));
    assertThat(Strong.isNull(nullIf(trueLiteral, nullInt), c), is(false));

    // ISNULL(null) is true, ISNULL(not null value) is false
    assertThat(Strong.isNull(isNull(nullInt), c01), is(false));
    assertThat(Strong.isNull(isNull(trueLiteral), c01), is(false));

    // CASE ( <predicate1> <value1> <predicate2> <value2> <predicate3> <value3> ...)
    // only definitely null if all values are null.
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), nullInt, ge(i0, i1), nullInt, nullInt), c01),
        is(true));
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), i0, ge(i0, i1), nullInt, nullInt), c01),
        is(true));
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), i0, ge(i0, i1), nullInt, nullInt), c1),
        is(false));
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), nullInt, ge(i0, i1), i0, nullInt), c01),
        is(true));
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), nullInt, ge(i0, i1), i0, nullInt), c1),
        is(false));
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), nullInt, ge(i0, i1), nullInt, i0), c01),
        is(true));
    assertThat(
        Strong.isNull(
            case_(eq(i0, i1), nullInt, ge(i0, i1), nullInt, i0), c1),
        is(false));
    assertThat(
        Strong.isNull(
            case_(isNotNull(i0), i0, i1), c),
        is(false));
    assertThat(
        Strong.isNull(
            case_(isNotNull(i0), i0, i1), c0),
        is(false));
    assertThat(
        Strong.isNull(
            case_(isNotNull(i0), i0, i1), c1),
        is(false));
    assertThat(
        Strong.isNull(
            case_(isNotNull(i0), i0, i1), c01),
        is(true));

  }

  @Test void testItemStrong() {
    final ImmutableBitSet c0 = ImmutableBitSet.of(0);
    RexNode item = item(input(tArray(tInt()), 0), literal(0));

    assertThat(Strong.isStrong(item), is(true));
    assertThat(Strong.isNull(item, c0), is(true));

    RelDataType mapType = typeFactory.createMapType(tVarchar(), tVarchar());
    item = item(input(mapType, 0), literal("abc"));

    assertThat(Strong.isStrong(item), is(true));
    assertThat(Strong.isNull(item, c0), is(true));
  }

  @Test void xAndNotX() {
    checkSimplify2(
        and(vBool(), not(vBool()),
            vBool(1), not(vBool(1))),
        "AND(null, IS NULL(?0.bool0), IS NULL(?0.bool1))",
        "false");

    checkSimplify2(
        and(vBool(),
            vBool(1), not(vBool(1))),
        "AND(?0.bool0, null, IS NULL(?0.bool1))",
        "false");

    checkSimplify(
        and(vBool(), not(vBool()),
            vBoolNotNull(1), not(vBoolNotNull(1))),
        "false");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7657">[CALCITE-7657]
   * Apply the absorption law to simplify boolean expressions</a>. */
  @Test void testAbsorptionLaw() {
    // AND absorption: a AND (a OR b) => a
    checkSimplify(and(vBool(), or(vBool(), vBool(1))), "?0.bool0");
    checkSimplify(and(or(vBool(), vBool(1)), vBool()), "?0.bool0");

    // OR absorption: a OR (a AND b) => a
    checkSimplify(or(vBool(), and(vBool(), vBool(1))), "?0.bool0");
    checkSimplify(or(and(vBool(), vBool(1)), vBool()), "?0.bool0");

    // with not-null booleans
    checkSimplify(and(vBoolNotNull(), or(vBoolNotNull(), vBoolNotNull(1))), "?0.notNullBool0");
    checkSimplify(or(vBoolNotNull(), and(vBoolNotNull(), vBoolNotNull(1))), "?0.notNullBool0");

    // filter mode (unknownAsFalse)
    checkSimplifyFilter(and(vBool(), or(vBool(), vBool(1))), "?0.bool0");
    checkSimplifyFilter(or(vBool(), and(vBool(), vBool(1))), "?0.bool0");
  }

  @Test void testAbsorptionLawWithNonDeterministic() {
    // a is a non-deterministic boolean ("NDC()")
    final SqlOperator ndc = getNoDeterministicOperator();
    final RexNode a = rexBuilder.makeCall(ndc);
    final RexNode b = gt(vInt(1), literal(1));

    // a AND (a OR b) must NOT be simplified to a
    checkSimplifyUnchanged(and(a, or(a, b)));
    // a OR (a AND b) must NOT be simplified to a
    checkSimplifyUnchanged(or(a, and(a, b)));

    // Sanity check: when a is deterministic, absorption does apply.
    final SqlOperator dc = getDeterministicOperator();
    final RexNode da = rexBuilder.makeCall(dc);
    checkSimplify(and(da, or(da, b)), "DC()");
    checkSimplify(or(da, and(da, b)), "DC()");
  }

  @Disabled("CALCITE-3457: AssertionError in RexSimplify.validateStrongPolicy")
  @Test void reproducerFor3457() {
    // Identified with RexProgramFuzzyTest#testFuzzy, seed=4887662474363391810L
    checkSimplify(
        eq(unaryMinus(abstractCast(literal(1), tInt(true))),
          unaryMinus(abstractCast(literal(1), tInt(true)))),
        "true");
  }

  @Test void testNoCommonReturnTypeFails() {
    try {
      final RexNode node = coalesce(vVarchar(1), vInt(2));
      fail("expected exception, got " + node);
    } catch (CalciteException e) {
      final String expected = "Cannot infer return type for COALESCE;"
          + " operand types: [VARCHAR, INTEGER]";
      assertThat(e.getMessage(), containsString(expected));
    }
  }

  /** Unit test for {@link org.apache.calcite.rex.RexUtil#toCnf}. */
  @Test void testCnf() {
    final RelDataType booleanType =
        typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", booleanType)
        .add("b", booleanType)
        .add("c", booleanType)
        .add("d", booleanType)
        .add("e", booleanType)
        .add("f", booleanType)
        .add("g", booleanType)
        .add("h", intType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode cRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode dRef = rexBuilder.makeFieldAccess(range, 3);
    final RexNode eRef = rexBuilder.makeFieldAccess(range, 4);
    final RexNode fRef = rexBuilder.makeFieldAccess(range, 5);
    final RexNode gRef = rexBuilder.makeFieldAccess(range, 6);
    final RexNode hRef = rexBuilder.makeFieldAccess(range, 7);

    final RexNode hEqSeven = eq(hRef, literal(7));

    checkCnf(aRef, "?0.a");
    checkCnf(trueLiteral, "true");
    checkCnf(falseLiteral, "false");
    checkCnf(nullBool, "null:BOOLEAN");
    checkCnf(and(aRef, bRef), "AND(?0.a, ?0.b)");
    checkCnf(and(aRef, bRef, cRef), "AND(?0.a, ?0.b, ?0.c)");

    checkCnf(and(or(aRef, bRef), or(cRef, dRef)),
        "AND(OR(?0.a, ?0.b), OR(?0.c, ?0.d))");
    checkCnf(or(and(aRef, bRef), and(cRef, dRef)),
        "AND(OR(?0.a, ?0.c), OR(?0.a, ?0.d), OR(?0.b, ?0.c), OR(?0.b, ?0.d))");
    // Input has nested ORs, output ORs are flat
    checkCnf(or(and(aRef, bRef), or(cRef, dRef)),
        "AND(OR(?0.a, ?0.c, ?0.d), OR(?0.b, ?0.c, ?0.d))");

    checkCnf(or(aRef, not(and(bRef, not(hEqSeven)))),
        "OR(?0.a, NOT(?0.b), =(?0.h, 7))");

    // apply de Morgan's theorem
    checkCnf(not(or(aRef, not(bRef))), "AND(NOT(?0.a), ?0.b)");

    // apply de Morgan's theorem,
    // filter out 'OR ... FALSE' and 'AND ... TRUE'
    checkCnf(not(or(and(aRef, trueLiteral), not(bRef), falseLiteral)),
        "AND(NOT(?0.a), ?0.b)");

    checkCnf(and(aRef, or(bRef, and(cRef, dRef))),
        "AND(?0.a, OR(?0.b, ?0.c), OR(?0.b, ?0.d))");

    checkCnf(
        and(aRef, or(bRef, and(cRef, or(dRef, and(eRef, or(fRef, gRef)))))),
        "AND(?0.a, OR(?0.b, ?0.c), OR(?0.b, ?0.d, ?0.e), OR(?0.b, ?0.d, ?0.f, ?0.g))");

    checkCnf(
        and(aRef,
            or(bRef,
                and(cRef,
                    or(dRef,
                        and(eRef,
                            or(fRef,
                                and(gRef, or(trueLiteral, falseLiteral)))))))),
        "AND(?0.a, OR(?0.b, ?0.c), OR(?0.b, ?0.d, ?0.e), OR(?0.b, ?0.d, ?0.f, ?0.g))");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-394">[CALCITE-394]
   * Add RexUtil.toCnf, to convert expressions to conjunctive normal form
   * (CNF)</a>. */
  @Test void testCnf2() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("x", intType)
        .add("y", intType)
        .add("z", intType)
        .add("a", intType)
        .add("b", intType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode xRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode yRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode zRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 3);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 4);

    checkCnf(
        or(
            and(eq(xRef, literal(1)),
                eq(yRef, literal(1)),
                eq(zRef, literal(1))),
            and(eq(xRef, literal(2)),
                eq(yRef, literal(2)),
                eq(aRef, literal(2))),
            and(eq(xRef, literal(3)),
                eq(aRef, literal(3)),
                eq(bRef, literal(3)))),
        "AND("
            + "OR(=(?0.x, 1), =(?0.x, 2), =(?0.x, 3)), "
            + "OR(=(?0.x, 1), =(?0.x, 2), =(?0.a, 3)), "
            + "OR(=(?0.x, 1), =(?0.x, 2), =(?0.b, 3)), "
            + "OR(=(?0.x, 1), =(?0.y, 2), =(?0.x, 3)), "
            + "OR(=(?0.x, 1), =(?0.y, 2), =(?0.a, 3)), "
            + "OR(=(?0.x, 1), =(?0.y, 2), =(?0.b, 3)), "
            + "OR(=(?0.x, 1), =(?0.a, 2), =(?0.x, 3)), "
            + "OR(=(?0.x, 1), =(?0.a, 2), =(?0.a, 3)), "
            + "OR(=(?0.x, 1), =(?0.a, 2), =(?0.b, 3)), "
            + "OR(=(?0.y, 1), =(?0.x, 2), =(?0.x, 3)), "
            + "OR(=(?0.y, 1), =(?0.x, 2), =(?0.a, 3)), "
            + "OR(=(?0.y, 1), =(?0.x, 2), =(?0.b, 3)), "
            + "OR(=(?0.y, 1), =(?0.y, 2), =(?0.x, 3)), "
            + "OR(=(?0.y, 1), =(?0.y, 2), =(?0.a, 3)), "
            + "OR(=(?0.y, 1), =(?0.y, 2), =(?0.b, 3)), "
            + "OR(=(?0.y, 1), =(?0.a, 2), =(?0.x, 3)), "
            + "OR(=(?0.y, 1), =(?0.a, 2), =(?0.a, 3)), "
            + "OR(=(?0.y, 1), =(?0.a, 2), =(?0.b, 3)), "
            + "OR(=(?0.z, 1), =(?0.x, 2), =(?0.x, 3)), "
            + "OR(=(?0.z, 1), =(?0.x, 2), =(?0.a, 3)), "
            + "OR(=(?0.z, 1), =(?0.x, 2), =(?0.b, 3)), "
            + "OR(=(?0.z, 1), =(?0.y, 2), =(?0.x, 3)), "
            + "OR(=(?0.z, 1), =(?0.y, 2), =(?0.a, 3)), "
            + "OR(=(?0.z, 1), =(?0.y, 2), =(?0.b, 3)), "
            + "OR(=(?0.z, 1), =(?0.a, 2), =(?0.x, 3)), "
            + "OR(=(?0.z, 1), =(?0.a, 2), =(?0.a, 3)), "
            + "OR(=(?0.z, 1), =(?0.a, 2), =(?0.b, 3)))");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1290">[CALCITE-1290]
   * When converting to CNF, fail if the expression exceeds a threshold</a>. */
  @Test void testThresholdCnf() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("x", intType)
        .add("y", intType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode xRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode yRef = rexBuilder.makeFieldAccess(range, 1);

    // Expression
    //   OR(=(?0.x, 1), AND(=(?0.x, 2), =(?0.y, 3)))
    // transformation creates 7 nodes
    //   AND(OR(=(?0.x, 1), =(?0.x, 2)), OR(=(?0.x, 1), =(?0.y, 3)))
    // Thus, it is triggered.
    checkThresholdCnf(
        or(eq(xRef, literal(1)),
            and(eq(xRef, literal(2)), eq(yRef, literal(3)))),
        8, "AND(OR(=(?0.x, 1), =(?0.x, 2)), OR(=(?0.x, 1), =(?0.y, 3)))");

    // Expression
    //   OR(=(?0.x, 1), =(?0.x, 2), AND(=(?0.x, 3), =(?0.y, 4)))
    // transformation creates 9 nodes
    //   AND(OR(=(?0.x, 1), =(?0.x, 2), =(?0.x, 3)),
    //       OR(=(?0.x, 1), =(?0.x, 2), =(?0.y, 4)))
    // Thus, it is NOT triggered.
    checkThresholdCnf(
        or(eq(xRef, literal(1)), eq(xRef, literal(2)),
            and(eq(xRef, literal(3)), eq(yRef, literal(4)))),
                8, "OR(=(?0.x, 1), =(?0.x, 2), AND(=(?0.x, 3), =(?0.y, 4)))");
  }

  /** Tests formulas of various sizes whose size is exponential when converted
   * to CNF. */
  @Test void testCnfExponential() {
    // run out of memory if limit is higher than about 20
    int limit = 16;
    for (int i = 2; i < limit; i++) {
      checkExponentialCnf(i);
    }
  }

  private void checkExponentialCnf(int n) {
    final RelDataType booleanType =
        typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataTypeFactory.Builder builder = typeFactory.builder();
    for (int i = 0; i < n; i++) {
      builder.add("x" + i, booleanType)
          .add("y" + i, booleanType);
    }
    final RelDataType rowType3 = builder.build();
    final RexDynamicParam range3 = rexBuilder.makeDynamicParam(rowType3, 0);
    final List<RexNode> list = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      list.add(
          and(rexBuilder.makeFieldAccess(range3, i * 2),
              rexBuilder.makeFieldAccess(range3, i * 2 + 1)));
    }
    final RexNode cnf = RexUtil.toCnf(rexBuilder, or(list));
    final int nodeCount = cnf.nodeCount();
    assertThat((n + 1) * (int) Math.pow(2, n) + 1, equalTo(nodeCount));
    if (n == 3) {
      assertThat(cnf,
          hasToString("AND(OR(?0.x0, ?0.x1, ?0.x2), OR(?0.x0, ?0.x1, ?0.y2),"
              + " OR(?0.x0, ?0.y1, ?0.x2), OR(?0.x0, ?0.y1, ?0.y2),"
              + " OR(?0.y0, ?0.x1, ?0.x2), OR(?0.y0, ?0.x1, ?0.y2),"
              + " OR(?0.y0, ?0.y1, ?0.x2), OR(?0.y0, ?0.y1, ?0.y2))"));
    }
  }

  /** Unit test for {@link org.apache.calcite.rex.RexUtil#pullFactors}. */
  @Test void testPullFactors() {
    final RelDataType booleanType =
        typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType varcharType = typeFactory.createSqlType(SqlTypeName.VARCHAR);
    final RelDataType rowType = typeFactory.builder()
        .add("a", booleanType)
        .add("b", booleanType)
        .add("c", booleanType)
        .add("d", booleanType)
        .add("e", booleanType)
        .add("f", booleanType)
        .add("g", booleanType)
        .add("h", intType)
        .add("i", varcharType)
        .add("j", varcharType)
        .add("k", varcharType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode cRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode dRef = rexBuilder.makeFieldAccess(range, 3);
    final RexNode eRef = rexBuilder.makeFieldAccess(range, 4);
    final RexNode fRef = rexBuilder.makeFieldAccess(range, 5);
    final RexNode gRef = rexBuilder.makeFieldAccess(range, 6);
    final RexNode hRef = rexBuilder.makeFieldAccess(range, 7);
    final RexNode iRef = rexBuilder.makeFieldAccess(range, 8);
    final RexNode jRef = rexBuilder.makeFieldAccess(range, 9);
    final RexNode kRef = rexBuilder.makeFieldAccess(range, 10);

    final RexNode hEqSeven = eq(hRef, literal(7));

    // Most of the expressions in testCnf are unaffected by pullFactors.
    checkPullFactors(
        or(and(aRef, bRef),
            and(cRef, aRef, dRef, aRef)),
        "AND(?0.a, OR(?0.b, AND(?0.c, ?0.d)))");

    checkPullFactors(aRef, "?0.a");
    checkPullFactors(trueLiteral, "true");
    checkPullFactors(falseLiteral, "false");
    checkPullFactors(nullBool, "null:BOOLEAN");
    checkPullFactors(and(aRef, bRef), "AND(?0.a, ?0.b)");
    checkPullFactors(and(aRef, bRef, cRef), "AND(?0.a, ?0.b, ?0.c)");

    checkPullFactorsUnchanged(and(or(aRef, bRef), or(cRef, dRef)));
    checkPullFactorsUnchanged(or(and(aRef, bRef), and(cRef, dRef)));
    // Input has nested ORs, output ORs are flat; different from CNF
    checkPullFactors(or(and(aRef, bRef), or(cRef, dRef)),
        "OR(AND(?0.a, ?0.b), ?0.c, ?0.d)");

    checkPullFactorsUnchanged(or(aRef, not(and(bRef, not(hEqSeven)))));
    checkPullFactorsUnchanged(not(or(aRef, not(bRef))));
    checkPullFactorsUnchanged(
        not(or(and(aRef, trueLiteral), not(bRef), falseLiteral)));
    checkPullFactorsUnchanged(and(aRef, or(bRef, and(cRef, dRef))));

    checkPullFactorsUnchanged(
        and(aRef,
            or(bRef,
                and(cRef,
                    or(dRef, and(eRef, or(fRef, gRef)))))));

    checkPullFactorsUnchanged(
        and(aRef,
            or(bRef,
                and(cRef,
                    or(dRef,
                        and(eRef,
                            or(fRef,
                               and(gRef, or(trueLiteral, falseLiteral)))))))));

    // In order to test the pullFactors RexNode operands in deterministic order
    checkPullFactors(
        or(
            and(eq(aRef, bRef), eq(jRef, literal("Brand#12")), ge(hRef, literal(1)),
                le(hRef, literal(11)), cRef, rexBuilder.makeIn(
                    iRef, ImmutableList.of(literal("AIR"), literal("AIR REG"))),
                rexBuilder.makeIn(
                    kRef, ImmutableList.of(literal("SM BOX"),
                    literal("SM CASE"), literal("SM PACK"), literal("SM PKG")))),

            and(eq(aRef, bRef), eq(jRef, literal("Brand#13")), ge(hRef, literal(10)),
                le(hRef, literal(20)), cRef, rexBuilder.makeIn(
                    iRef, ImmutableList.of(literal("AIR"), literal("AIR REG"))),
                rexBuilder.makeIn(
                    kRef, ImmutableList.of(literal("MED BOX"),
                    literal("MED CASE"), literal("MED PACK"), literal("MED PKG")))),

            and(eq(aRef, bRef), eq(jRef, literal("Brand#14")), ge(hRef, literal(20)),
                le(hRef, literal(30)), cRef, rexBuilder.makeIn(
                    iRef, ImmutableList.of(literal("AIR"), literal("AIR REG"))),
                rexBuilder.makeIn(
                    kRef, ImmutableList.of(literal("LG BOX"),
                    literal("LG CASE"), literal("LG PACK"), literal("LG PKG"))))),

        "AND(=(?0.a, ?0.b), ?0.c, "
            + "SEARCH(?0.i, Sarg['AIR':CHAR(7), 'AIR REG']:CHAR(7)), "
            + "OR(AND(=(?0.j, 'Brand#12'), >=(?0.h, 1), <=(?0.h, 11),"
            + " SEARCH(?0.k, Sarg['SM BOX':CHAR(7), 'SM CASE', 'SM PACK', "
            + "'SM PKG':CHAR(7)]:CHAR(7))), AND(=(?0.j, 'Brand#13'), >=(?0.h, 10), "
            + "<=(?0.h, 20), SEARCH(?0.k, Sarg['MED BOX':CHAR(8), 'MED CASE', 'MED PACK',"
            + " 'MED PKG':CHAR(8)]:CHAR(8))), AND(=(?0.j, 'Brand#14'), "
            + ">=(?0.h, 20), <=(?0.h, 30), SEARCH(?0.k, Sarg['LG BOX':CHAR(7),"
            + " 'LG CASE', 'LG PACK', 'LG PKG':CHAR(7)]:CHAR(7)))))");

    final RexNode ref3 = rexBuilder.makeInputRef(intType, 3);
    final RexNode ref6 = rexBuilder.makeInputRef(intType, 6);
    final RexNode bool0 = rexBuilder.makeInputRef(booleanType, 0);
    final RexNode bool1 = rexBuilder.makeInputRef(booleanType, 1);
    final RexNode seven = literal(7);
    checkPullFactors(eq(ref6, ref3), "=($6, $3)");
    checkPullFactors(gt(ref6, ref3), ">($6, $3)");
    checkPullFactors(le(seven, ref3), "<=(7, $3)");
    checkPullFactors(
        or(and(eq(ref6, ref3), bool0),
            and(eq(ref3, ref6), bool1)),
        "AND(=($6, $3), OR($0, $1))");
  }

  @Test void testSimplify() {
    final RelDataType booleanType =
        typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType intNullableType =
        typeFactory.createTypeWithNullability(intType, true);
    final RelDataType rowType = typeFactory.builder()
        .add("a", booleanType)
        .add("b", booleanType)
        .add("c", booleanType)
        .add("d", booleanType)
        .add("e", booleanType)
        .add("f", booleanType)
        .add("g", booleanType)
        .add("h", intType)
        .add("i", intNullableType)
        .add("j", intType)
        .add("k", intType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode cRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode dRef = rexBuilder.makeFieldAccess(range, 3);
    final RexNode eRef = rexBuilder.makeFieldAccess(range, 4);
    final RexNode hRef = rexBuilder.makeFieldAccess(range, 7);
    final RexNode iRef = rexBuilder.makeFieldAccess(range, 8);
    final RexNode jRef = rexBuilder.makeFieldAccess(range, 9);
    final RexNode kRef = rexBuilder.makeFieldAccess(range, 10);

    // and: remove duplicates
    checkSimplify(and(aRef, bRef, aRef), "AND(?0.a, ?0.b)");

    // and: remove true
    checkSimplify(and(aRef, bRef, trueLiteral),
        "AND(?0.a, ?0.b)");

    // and: false falsifies
    checkSimplify(and(aRef, bRef, falseLiteral),
        "false");

    // and: remove duplicate "not"s
    checkSimplify(and(not(aRef), bRef, not(cRef), not(aRef)),
        "AND(?0.b, NOT(?0.a), NOT(?0.c))");

    // and: "not true" falsifies
    checkSimplify(and(not(aRef), bRef, not(trueLiteral)),
        "false");

    // and: flatten and remove duplicates
    checkSimplify(
        and(aRef, and(and(bRef, not(cRef), dRef, not(eRef)), not(eRef))),
        "AND(?0.a, ?0.b, ?0.d, NOT(?0.c), NOT(?0.e))");

    // and: expand "... and not(or(x, y))" to "... and not(x) and not(y)"
    checkSimplify(and(aRef, bRef, not(or(cRef, or(dRef, eRef)))),
        "AND(?0.a, ?0.b, NOT(?0.c), NOT(?0.d), NOT(?0.e))");

    checkSimplify(and(aRef, bRef, not(or(not(cRef), dRef, not(eRef)))),
        "AND(?0.a, ?0.b, ?0.c, ?0.e, NOT(?0.d))");

    // or: remove duplicates
    checkSimplify(or(aRef, bRef, aRef), "OR(?0.a, ?0.b)");

    // or: remove false
    checkSimplify(or(aRef, bRef, falseLiteral),
        "OR(?0.a, ?0.b)");

    // or: true makes everything true
    checkSimplify(or(aRef, bRef, trueLiteral), "true");

    // case: remove false branches
    checkSimplify(case_(eq(bRef, cRef), dRef, falseLiteral, aRef, eRef),
        "OR(AND(=(?0.b, ?0.c), ?0.d), AND(?0.e, <>(?0.b, ?0.c)))");

    // case: true branches become the last branch
    checkSimplify(
        case_(eq(bRef, cRef), dRef, trueLiteral, aRef, eq(cRef, dRef), eRef, cRef),
        "OR(AND(=(?0.b, ?0.c), ?0.d), AND(?0.a, <>(?0.b, ?0.c)))");

    // case: singleton
    checkSimplify(case_(trueLiteral, aRef, eq(cRef, dRef), eRef, cRef), "?0.a");

    // case: always same value
    checkSimplify(
        case_(aRef, literal(1), bRef, literal(1), cRef, literal(1), dRef,
            literal(1), literal(1)), "1");

    // case: trailing false and null, no simplification
    checkSimplify3(
        case_(aRef, trueLiteral, bRef, trueLiteral, cRef, falseLiteral, nullBool),
        "OR(?0.a, ?0.b, AND(null, NOT(?0.a), NOT(?0.b), NOT(?0.c)))",
        "OR(?0.a, ?0.b)",
        "OR(?0.a, ?0.b, NOT(?0.c))");

    // case: form an AND of branches that return true
    checkSimplify(
        case_(aRef, trueLiteral, bRef,
            falseLiteral, cRef,
            falseLiteral, dRef, trueLiteral,
            falseLiteral),
        "OR(?0.a, AND(?0.d, NOT(?0.b), NOT(?0.c)))");

    checkSimplify(
        case_(aRef, trueLiteral, bRef,
            falseLiteral, cRef,
            falseLiteral, dRef, trueLiteral, eRef,
            falseLiteral, trueLiteral),
        "OR(?0.a, AND(?0.d, NOT(?0.b), NOT(?0.c)), AND(NOT(?0.b), NOT(?0.c), NOT(?0.e)))");

    checkSimplify(
        case_(eq(falseLiteral, falseLiteral), falseLiteral,
              eq(falseLiteral, falseLiteral), trueLiteral,
              trueLiteral),
        "false");

    // is null, applied to not-null value
    checkSimplify(rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL, aRef),
        "false");

    // is not null, applied to not-null value
    checkSimplify(rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_NULL, aRef),
        "true");

    // condition, and the inverse
    checkSimplify3(and(le(hRef, literal(1)), gt(hRef, literal(1))),
        "<>(?0.h, ?0.h)",
        "false",
        "false");

    checkSimplify(and(le(hRef, literal(1)), ge(hRef, literal(1))), "=(?0.h, 1)");

    checkSimplify3(and(lt(hRef, literal(1)), eq(hRef, literal(1)), ge(hRef, literal(1))),
        "<>(?0.h, ?0.h)",
        "false",
        "false");

    checkSimplify(and(lt(hRef, literal(1)), or(falseLiteral, falseLiteral)),
        "false");
    checkSimplify(and(lt(hRef, literal(1)), or(falseLiteral, gt(jRef, kRef))),
        "AND(<(?0.h, 1), >(?0.j, ?0.k))");
    checkSimplify(or(lt(hRef, literal(1)), and(trueLiteral, trueLiteral)),
        "true");
    checkSimplify(
        or(lt(hRef, literal(1)),
            and(trueLiteral, or(trueLiteral, falseLiteral))),
        "true");
    checkSimplify(
        or(lt(hRef, literal(1)),
            and(trueLiteral, and(trueLiteral, falseLiteral))),
        "<(?0.h, 1)");
    checkSimplify(
        or(lt(hRef, literal(1)),
            and(trueLiteral, or(falseLiteral, falseLiteral))),
        "<(?0.h, 1)");

    // "x = x" simplifies to "x is not null"
    checkSimplify(eq(literal(1), literal(1)), "true");
    checkSimplify(eq(hRef, hRef), "true");
    checkSimplify3(eq(iRef, iRef), "OR(null, IS NOT NULL(?0.i))", "IS NOT NULL(?0.i)", "true");
    checkSimplifyUnchanged(eq(iRef, hRef));

    // "x <= x" simplifies to "x is not null"
    checkSimplify(le(literal(1), literal(1)), "true");
    checkSimplify(le(hRef, hRef), "true");
    checkSimplify3(le(iRef, iRef), "OR(null, IS NOT NULL(?0.i))", "IS NOT NULL(?0.i)", "true");
    checkSimplifyUnchanged(le(iRef, hRef));

    // "x >= x" simplifies to "x is not null"
    checkSimplify(ge(literal(1), literal(1)), "true");
    checkSimplify(ge(hRef, hRef), "true");
    checkSimplify3(ge(iRef, iRef), "OR(null, IS NOT NULL(?0.i))", "IS NOT NULL(?0.i)", "true");
    checkSimplifyUnchanged(ge(iRef, hRef));

    // "x <> x" simplifies to "false"
    checkSimplify(ne(literal(1), literal(1)), "false");
    checkSimplify(ne(hRef, hRef), "false");
    checkSimplify3(ne(iRef, iRef), "AND(null, IS NULL(?0.i))",
        "false", "IS NULL(?0.i)");
    checkSimplifyUnchanged(ne(iRef, hRef));

    // "x < x" simplifies to "false"
    checkSimplify(lt(literal(1), literal(1)), "false");
    checkSimplify(lt(hRef, hRef), "false");
    checkSimplify3(lt(iRef, iRef), "AND(null, IS NULL(?0.i))",
        "false", "IS NULL(?0.i)");
    checkSimplifyUnchanged(lt(iRef, hRef));

    // "x > x" simplifies to "false"
    checkSimplify(gt(literal(1), literal(1)), "false");
    checkSimplify(gt(hRef, hRef), "false");
    checkSimplify3(gt(iRef, iRef), "AND(null, IS NULL(?0.i))",
        "false", "IS NULL(?0.i)");
    checkSimplifyUnchanged(gt(iRef, hRef));

    // "x = 1 or not x = 1 or x is null" simplifies to "true"
    checkSimplify(or(eq(hRef, literal(1)), not(eq(hRef, literal(1))), isNull(hRef)), "true");
    checkSimplify(or(eq(iRef, literal(1)), not(eq(iRef, literal(1))), isNull(iRef)), "true");

    // "(not x) is null" to "x is null"
    checkSimplify(isNull(not(vBool())), "IS NULL(?0.bool0)");
    checkSimplify(isNull(not(vBoolNotNull())), "false");

    // "(not x) is not null" to "x is not null"
    checkSimplify(isNotNull(not(vBool())), "IS NOT NULL(?0.bool0)");
    checkSimplify(isNotNull(not(vBoolNotNull())), "true");

    // "null is null" to "true"
    checkSimplify(isNull(nullBool), "true");
    // "(x + y) is null" simplifies to "x is null or y is null"
    checkSimplify(isNull(plus(vInt(0), vInt(1))),
        "OR(IS NULL(?0.int0), IS NULL(?0.int1))");
    checkSimplify(isNull(plus(vInt(0), vIntNotNull(1))), "IS NULL(?0.int0)");
    checkSimplify(isNull(plus(vIntNotNull(0), vIntNotNull(1))), "false");
    checkSimplify(isNull(plus(vIntNotNull(0), vInt(1))), "IS NULL(?0.int1)");

    // "(x + y) is not null" simplifies to "x is not null and y is not null"
    checkSimplify(isNotNull(plus(vInt(0), vInt(1))),
        "AND(IS NOT NULL(?0.int0), IS NOT NULL(?0.int1))");
    checkSimplify(isNotNull(plus(vInt(0), vIntNotNull(1))),
        "IS NOT NULL(?0.int0)");
    checkSimplify(isNotNull(plus(vIntNotNull(0), vIntNotNull(1))), "true");
    checkSimplify(isNotNull(plus(vIntNotNull(0), vInt(1))),
        "IS NOT NULL(?0.int1)");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7263">[CALCITE-7263]
   * Combine RexSimplify.simplifyIsNull and simplifyIsNotNull</a>. */
  @Test void testSimplifyIs() {
    // "null is null" to "true"; "null is not null" to "false"
    checkSimplify(isNull(nullInt), "true");
    checkSimplify(isNotNull(nullInt), "false");

    // "1 is null" to "false"; "1 is not null" to "true"
    checkSimplify(isNull(literal(1)), "false");
    checkSimplify(isNotNull(literal(1)), "true");

    // "(CASE WHEN FALSE THEN 1 ELSE 2) is null" to "false";
    // "(CASE WHEN FALSE THEN 1 ELSE 2) is not null" to "true":
    // the argument is simplified first
    checkSimplify(isNull(case_(falseLiteral, literal(1), literal(2))), "false");
    checkSimplify(isNotNull(case_(falseLiteral, literal(1), literal(2))), "true");

    // "(x * y) is null" simplifies to "x is null or y is null";
    // "(x * y) is not null" simplifies to "x is not null and y is not null"
    checkSimplify(isNull(mul(vInt(0), vInt(1))),
        "OR(IS NULL(?0.int0), IS NULL(?0.int1))");
    checkSimplify(isNotNull(mul(vInt(0), vInt(1))),
        "AND(IS NOT NULL(?0.int0), IS NOT NULL(?0.int1))");
    checkSimplify(isNull(mul(vIntNotNull(0), vInt(1))), "IS NULL(?0.int1)");
    checkSimplify(isNotNull(mul(vIntNotNull(0), vInt(1))), "IS NOT NULL(?0.int1)");
  }

  @Test void simplifyStrong() {
    checkSimplify(ge(trueLiteral, falseLiteral), "true");
    checkSimplify3(ge(trueLiteral, nullBool), "null:BOOLEAN", "false", "true");
    checkSimplify3(ge(nullBool, nullBool), "null:BOOLEAN", "false", "true");
    checkSimplify3(gt(trueLiteral, nullBool), "null:BOOLEAN", "false", "true");
    checkSimplify3(le(trueLiteral, nullBool), "null:BOOLEAN", "false", "true");
    checkSimplify3(lt(trueLiteral, nullBool), "null:BOOLEAN", "false", "true");

    checkSimplify3(not(nullBool), "null:BOOLEAN", "false", "true");
    checkSimplify3(ne(vInt(), nullBool), "null:BOOLEAN", "false", "true");
    checkSimplify3(eq(vInt(), nullBool), "null:BOOLEAN", "false", "true");

    checkSimplify(plus(vInt(), nullInt), "null:INTEGER");
    checkSimplify(sub(vInt(), nullInt), "null:INTEGER");
    checkSimplify(mul(vInt(), nullInt), "null:INTEGER");
    checkSimplify(div(vInt(), nullInt), "null:INTEGER");
  }

  @Test void testSimplifyFilter() {
    final RelDataType booleanType =
        typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType)
        .add("b", intType)
        .add("c", booleanType)
        .add("d", booleanType)
        .add("e", booleanType)
        .add("f", booleanType)
        .add("g", booleanType)
        .add("h", intType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode cRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode dRef = rexBuilder.makeFieldAccess(range, 3);
    final RexNode eRef = rexBuilder.makeFieldAccess(range, 4);
    final RexNode fRef = rexBuilder.makeFieldAccess(range, 5);

    // condition, and the inverse
    checkSimplifyFilter(and(le(aRef, literal(1)), gt(aRef, literal(1))),
        "false");

    checkSimplifyFilter(and(le(aRef, literal(1)), ge(aRef, literal(1))),
        "=(?0.a, 1)");

    checkSimplifyFilter(
        and(lt(aRef, literal(1)), eq(aRef, literal(1)), ge(aRef, literal(1))),
        "false");

    // simplify equals boolean
    final ImmutableList<RexNode> args =
        ImmutableList.of(eq(eq(aRef, literal(1)), trueLiteral),
            eq(bRef, literal(1)));
    checkSimplifyFilter(and(args),
        "AND(=(?0.a, 1), =(?0.b, 1))");

    // as previous, using simplifyFilterPredicates
    assertThat(simplify
            .simplifyFilterPredicates(args),
        hasToString("AND(=(?0.a, 1), =(?0.b, 1))"));

    // "a = 1 and a = 10" is always false
    final ImmutableList<RexNode> args2 =
        ImmutableList.of(eq(aRef, literal(1)), eq(aRef, literal(10)));
    checkSimplifyFilter(and(args2), "false");

    assertThat(simplify
            .simplifyFilterPredicates(args2),
        nullValue());

    // equality on constants, can remove the equality on the variables
    checkSimplifyFilter(and(eq(aRef, literal(1)), eq(bRef, literal(1)), eq(aRef, bRef)),
        "AND(=(?0.a, 1), =(?0.b, 1))");

    // condition not satisfiable
    checkSimplifyFilter(and(eq(aRef, literal(1)), eq(bRef, literal(10)), eq(aRef, bRef)),
        "false");

    // condition not satisfiable
    checkSimplifyFilter(and(gt(aRef, literal(10)), ge(bRef, literal(1)), lt(aRef, literal(10))),
        "false");

    // one "or" containing three terms, where two are the same
    checkSimplifyFilter(
        or(gt(aRef, literal(10)), gt(bRef, literal(1)), gt(aRef, literal(10))),
        "OR(>(?0.a, 10), >(?0.b, 1))");

    // case: trailing false and null, remove
    checkSimplifyFilter(
        case_(cRef, trueLiteral, dRef, trueLiteral, eRef, falseLiteral, fRef,
            falseLiteral, nullBool),
        "OR(?0.c, ?0.d)");

    // condition with null value for range
    checkSimplifyFilter(and(gt(aRef, nullBool), ge(bRef, literal(1))), "false");

    // condition "1 < a && 5 < a" yields "5 < a"
    checkSimplifyFilter(
        and(lt(literal(1), aRef), lt(literal(5), aRef)),
        RelOptPredicateList.EMPTY,
        ">(?0.a, 5)");

    // condition "1 < a && a < 5" is converted to a Sarg
    checkSimplifyFilter(
        and(lt(literal(1), aRef), lt(aRef, literal(5))),
        RelOptPredicateList.EMPTY,
        "SEARCH(?0.a, Sarg[(1..5)])");

    // condition "1 > a && 5 > a" yields "1 > a"
    checkSimplifyFilter(
        and(gt(literal(1), aRef), gt(literal(5), aRef)),
        RelOptPredicateList.EMPTY,
        ">(1, ?0.a)");

    // condition "1 > a && a > 5" yields false
    checkSimplifyFilter(
        and(gt(literal(1), aRef), gt(aRef, literal(5))),
        RelOptPredicateList.EMPTY,
        "false");

    // range with no predicates;
    // condition "a > 1 && a < 10 && a < 5" yields "a > 1 && a < 5"
    checkSimplifyFilter(
        and(gt(aRef, literal(1)), lt(aRef, literal(10)), lt(aRef, literal(5))),
        RelOptPredicateList.EMPTY,
        "SEARCH(?0.a, Sarg[(1..5)])");

    // condition "a > 1 && a < 10 && a < 5"
    // with pre-condition "a > 5"
    // yields "false"
    checkSimplifyFilter(
        and(gt(aRef, literal(1)), lt(aRef, literal(10)), lt(aRef, literal(5))),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(gt(aRef, literal(5)))),
        "false");

    // condition "a > 1 && a < 10 && a <= 5"
    // with pre-condition "a >= 5"
    // yields "a = 5"
    // "a <= 5" would also be correct, just a little less concise.
    checkSimplifyFilter(
        and(gt(aRef, literal(1)), lt(aRef, literal(10)), le(aRef, literal(5))),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(ge(aRef, literal(5)))),
        "=(?0.a, 5)");

    // condition "a > 1 && a < 10 && a < 5"
    // with pre-condition "b < 10 && a >= 1"
    // yields "a > 1 and a < 5"
    checkSimplifyFilter(
        and(gt(aRef, literal(1)), lt(aRef, literal(10)), lt(aRef, literal(5))),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(lt(bRef, literal(10)), ge(aRef, literal(1)))),
        "SEARCH(?0.a, Sarg[(1..5)])");

    // condition "a > 1"
    // with pre-condition "b < 10 && a > 5"
    // yields "true"
    checkSimplifyFilter(gt(aRef, literal(1)),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(lt(bRef, literal(10)), gt(aRef, literal(5)))),
        "true");

    // condition "a < 1"
    // with pre-condition "b < 10 && a > 5"
    // yields "false"
    checkSimplifyFilter(lt(aRef, literal(1)),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(lt(bRef, literal(10)), gt(aRef, literal(5)))),
        "false");

    // condition "a > 5"
    // with pre-condition "b < 10 && a >= 5"
    // yields "a > 5"
    checkSimplifyFilter(gt(aRef, literal(5)),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(lt(bRef, literal(10)), ge(aRef, literal(5)))),
        ">(?0.a, 5)");

    // condition "a > 5"
    // with pre-condition "a <= 5"
    // yields "false"
    checkSimplifyFilter(gt(aRef, literal(5)),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(le(aRef, literal(5)))),
        "false");

    // condition "a > 5"
    // with pre-condition "a <= 5 and b <= 5"
    // yields "false"
    checkSimplifyFilter(gt(aRef, literal(5)),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(le(aRef, literal(5)), le(bRef, literal(5)))),
        "false");

    // condition "a > 5 or b > 5"
    // with pre-condition "a <= 5 and b <= 5"
    // yields "false"
    checkSimplifyFilter(or(gt(aRef, literal(5)), gt(bRef, literal(5))),
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(le(aRef, literal(5)), le(bRef, literal(5)))),
        "false");

    // condition "(a >= 1 and a <= 3) or (a >= 2 and a <= 4)"
    // yelds "a >= 1 and a <= 4"
    checkSimplifyFilter(
        or(and(ge(aRef, literal(1)), le(aRef, literal(3))),
            and(ge(aRef, literal(2)), le(aRef, literal(4)))),
        "SEARCH(?0.a, Sarg[[1..4]])");

    // condition "(a >= 1 and a <= 3) or (a >= 0 and a <= 2)"
    // yelds "a >= 0 and a <= 3"
    checkSimplifyFilter(
        or(and(ge(aRef, literal(1)), le(aRef, literal(3))),
            and(ge(aRef, literal(0)), le(aRef, literal(2)))),
        "SEARCH(?0.a, Sarg[[0..3]])");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3198">[CALCITE-3198]
   * Enhance RexSimplify to handle (x&lt;&gt;a or x&lt;&gt;b)</a>. */
  @Test void testSimplifyOrNotEqualsNotNullable() {
    checkSimplify(
        or(
            ne(vIntNotNull(), literal(1)),
            ne(vIntNotNull(), literal(2))),
        "true");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3198">[CALCITE-3198]
   * Enhance RexSimplify to handle (x&lt;&gt;a or x&lt;&gt;b)</a>. */
  @Test void testSimplifyOrNotEqualsNotNullable2() {
    checkSimplify(
        or(
            ne(vIntNotNull(0), literal(1)),
            eq(vIntNotNull(1), literal(10)),
            ne(vIntNotNull(0), literal(2))),
        "true");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3198">[CALCITE-3198]
   * Enhance RexSimplify to handle (x&lt;&gt;a or x&lt;&gt;b)</a>. */
  @Test void testSimplifyOrNotEqualsNullable() {
    checkSimplify3(
        or(
            ne(vInt(), literal(1)),
            ne(vInt(), literal(2))),
        "OR(IS NOT NULL(?0.int0), null)",
        "IS NOT NULL(?0.int0)",
        "true");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3198">[CALCITE-3198]
   * Enhance RexSimplify to handle (x&lt;&gt;a or x&lt;&gt;b)</a>. */
  @Test void testSimplifyOrNotEqualsNullable2() {
    checkSimplify3(
        or(
            ne(vInt(0), literal(1)),
            eq(vInt(1), literal(10)),
            ne(vInt(0), literal(2))),
        "OR(IS NOT NULL(?0.int0), null, =(?0.int1, 10))",
        "OR(IS NOT NULL(?0.int0), =(?0.int1, 10))",
        "true");
  }

  @Test void testSimplifyOrNotEqualsNull() {
    checkSimplify3(
        or(
            ne(vInt(0), literal(1)),
            eq(vInt(1), nullInt),
            ne(vInt(0), literal(2))),
        "OR(IS NOT NULL(?0.int0), null)",
        "IS NOT NULL(?0.int0)",
        "true");
  }

  @Test void testSimplifyAndPush() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType)
        .add("b", intType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);

    checkSimplifyFilter(
        or(
            or(eq(aRef, literal(1)),
                eq(aRef, literal(1))),
            eq(aRef, literal(1))),
        "=(?0.a, 1)");

    checkSimplifyFilter(
        or(
            and(eq(aRef, literal(1)),
                eq(aRef, literal(1))),
            and(eq(aRef, literal(10)),
                eq(aRef, literal(1)))),
        "=(?0.a, 1)");

    checkSimplifyFilter(
        and(
            eq(aRef, literal(1)),
            or(eq(aRef, literal(1)),
                eq(aRef, literal(10)))),
        "=(?0.a, 1)");
    checkSimplifyFilter(
        and(
            or(eq(aRef, literal(1)),
                eq(aRef, literal(10))),
            eq(aRef, literal(1))),
        "=(?0.a, 1)");

    checkSimplifyFilter(
        and(gt(aRef, literal(10)),
            gt(aRef, literal(1))),
        ">(?0.a, 10)");

    checkSimplifyFilter(
        and(gt(aRef, literal(1)),
            gt(aRef, literal(10))),
        ">(?0.a, 10)");

    // "null AND NOT(null OR x)" => "null AND NOT(x)"
    checkSimplify3(
        and(nullBool,
            not(or(nullBool, vBool()))),
        "AND(null, NOT(?0.bool0))",
        "false",
        "NOT(?0.bool0)");

    // "x1 AND x2 AND x3 AND NOT(x1) AND NOT(x2) AND NOT(x0)" =>
    // "x3 AND null AND x1 IS NULL AND x2 IS NULL AND NOT(x0)"
    checkSimplify2(
        and(vBool(1), vBool(2),
            vBool(3), not(vBool(1)),
            not(vBool(2)), not(vBool())),
        "AND(?0.bool3, null, IS NULL(?0.bool1),"
            + " IS NULL(?0.bool2), NOT(?0.bool0))",
        "false");
  }

  @Test void testRangeSetMinus() {
    final RangeSet<Integer> setNone = ImmutableRangeSet.of();
    final RangeSet<Integer> setAll = setNone.complement();
    final RangeSet<Integer> setGt2 = ImmutableRangeSet.of(Range.greaterThan(2));
    final RangeSet<Integer> setGt1 = ImmutableRangeSet.of(Range.greaterThan(1));
    final RangeSet<Integer> setGe1 = ImmutableRangeSet.of(Range.atLeast(1));
    final RangeSet<Integer> setGt0 = ImmutableRangeSet.of(Range.greaterThan(0));
    final RangeSet<Integer> setComplex =
        ImmutableRangeSet.<Integer>builder()
            .add(Range.closed(0, 2))
            .add(Range.singleton(3))
            .add(Range.greaterThan(5))
            .build();
    assertThat(setComplex, isRangeSet("[[0..2], [3..3], (5..+\u221e)]"));

    assertThat(RangeSets.minus(setAll, Range.singleton(1)),
        isRangeSet("[(-\u221e..1), (1..+\u221e)]"));
    assertThat(RangeSets.minus(setNone, Range.singleton(1)), is(setNone));
    assertThat(RangeSets.minus(setGt2, Range.singleton(1)), is(setGt2));
    assertThat(RangeSets.minus(setGt1, Range.singleton(1)), is(setGt1));
    assertThat(RangeSets.minus(setGe1, Range.singleton(1)), is(setGt1));
    assertThat(RangeSets.minus(setGt0, Range.singleton(1)),
        isRangeSet("[(0..1), (1..+\u221e)]"));
    assertThat(RangeSets.minus(setComplex, Range.singleton(1)),
        isRangeSet("[[0..1), (1..2], [3..3], (5..+\u221e)]"));
    assertThat(RangeSets.minus(setComplex, Range.singleton(2)),
        isRangeSet("[[0..2), [3..3], (5..+\u221e)]"));
    assertThat(RangeSets.minus(setComplex, Range.singleton(3)),
        isRangeSet("[[0..2], (5..+\u221e)]"));
    assertThat(RangeSets.minus(setComplex, Range.open(2, 3)),
        isRangeSet("[[0..2], [3..3], (5..+\u221e)]"));
    assertThat(RangeSets.minus(setComplex, Range.closed(2, 3)),
        isRangeSet("[[0..2), (5..+\u221e)]"));
    assertThat(RangeSets.minus(setComplex, Range.closed(2, 7)),
        isRangeSet("[[0..2), (7..+\u221e)]"));
  }

  @Test void testSimplifyOrTerms() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType boolType = typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType).nullable(false)
        .add("b", intType).nullable(true)
        .add("c", intType).nullable(true)
        .add("d", boolType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode cRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode dRef = rexBuilder.makeFieldAccess(range, 3);
    final RexLiteral literal1 = rexBuilder.makeExactLiteral(BigDecimal.ONE);
    final RexLiteral literal2 = rexBuilder.makeExactLiteral(BigDecimal.valueOf(2));
    final RexLiteral literal3 = rexBuilder.makeExactLiteral(BigDecimal.valueOf(3));
    final RexLiteral literal4 = rexBuilder.makeExactLiteral(BigDecimal.valueOf(4));
    final RexLiteral literal5 = rexBuilder.makeExactLiteral(BigDecimal.valueOf(5));

    // "a <> 1 or a = 1" ==> "true"
    checkSimplifyFilter(
        or(ne(aRef, literal1),
            eq(aRef, literal1)),
        "true");

    // "a = 1 or a <> 1" ==> "true"
    checkSimplifyFilter(
        or(eq(aRef, literal1),
            ne(aRef, literal1)),
        "true");

    // "a = 1 or a <> 2" could (and should) be simplified to "a <> 2"
    checkSimplifyFilter(
        or(eq(aRef, literal1),
            ne(aRef, literal2)),
        "<>(?0.a, 2)");

    // "a < 1 or a > 1" ==> "a <> 1"
    checkSimplifyFilter(
        or(lt(aRef, literal1),
            gt(aRef, literal1)),
        "<>(?0.a, 1)");

    // "(a >= 1 and a <= 3) or a <> 2", or equivalently
    // "a between 1 and 3 or a <> 2" ==> "true"
    checkSimplifyFilter(
        or(
            and(ge(aRef, literal1),
                le(aRef, literal3)),
            ne(aRef, literal2)),
        "true");

    // "(a >= 1 and a <= 3) or a < 4" ==> "a < 4"
    checkSimplifyFilter(
        or(
            and(ge(aRef, literal1),
                le(aRef, literal3)),
            lt(aRef, literal4)),
        "<(?0.a, 4)");

    // "(a >= 1 and a <= 2) or (a >= 4 and a <= 5) or a <> 3" ==> "a <> 3"
    checkSimplifyFilter(
        or(
            and(ge(aRef, literal1),
                le(aRef, literal2)),
            and(ge(aRef, literal4),
                le(aRef, literal5)),
            ne(aRef, literal3)),
        "<>(?0.a, 3)");

    // "(a >= 1 and a <= 2) or (a >= 4 and a <= 5) or a <> 4" ==> "true"
    checkSimplifyFilter(
        or(
            and(ge(aRef, literal1),
                le(aRef, literal2)),
            and(ge(aRef, literal4),
                le(aRef, literal5)),
            ne(aRef, literal4)),
        "true");

    // "(a >= 1 and a <= 2) or (a > 4 and a <= 5) or a <> 4" ==> "a <> 4"
    checkSimplifyFilter(
        or(
            and(ge(aRef, literal1),
                le(aRef, literal2)),
            and(gt(aRef, literal4),
                le(aRef, literal5)),
            ne(aRef, literal4)),
        "<>(?0.a, 4)");

    // "b <> 1 or b = 1" ==> "b is not null" with unknown as false
    final RexNode neOrEq =
        or(ne(bRef, literal(1)),
            eq(bRef, literal(1)));
    checkSimplifyFilter(neOrEq, "IS NOT NULL(?0.b)");

    // Careful of the excluded middle!
    // We cannot simplify "b <> 1 or b = 1" to "true" because if b is null, the
    // result is unknown.
    // TODO: "b = b" would be the best simplification.
    final RexNode simplified =
        this.simplify.simplifyUnknownAs(neOrEq, RexUnknownAs.UNKNOWN);
    assertThat(simplified,
        hasToString("OR(IS NOT NULL(?0.b), null)"));

    // "a is null or a is not null" ==> "true"
    checkSimplifyFilter(
        or(isNull(aRef),
            isNotNull(aRef)),
        "true");

    // "a is not null or a is null" ==> "true"
    checkSimplifyFilter(
        or(isNotNull(aRef),
            isNull(aRef)),
        "true");

    // "b is not null or b is null" ==> "true" (valid even though b nullable)
    checkSimplifyFilter(
        or(isNotNull(bRef),
            isNull(bRef)),
        "true");

    // "b is null or b > 1 or b <= 1" ==> "true"
    checkSimplifyFilter(
        or(isNull(bRef),
            gt(bRef, literal(1)),
            le(bRef, literal(1))),
        "true");

    // "b > 1 or b <= 1 or b is null" ==> "true"
    checkSimplifyFilter(
        or(gt(bRef, literal(1)),
            le(bRef, literal(1)),
            isNull(bRef)),
        "true");

    // "b <= 1 or b > 1 or b is null" ==> "true"
    checkSimplifyFilter(
        or(le(bRef, literal(1)),
            gt(bRef, literal(1)),
            isNull(bRef)),
        "true");

    // "b < 2 or b > 0 or b is null" ==> "true"
    checkSimplifyFilter(
        or(lt(bRef, literal(2)),
            gt(bRef, literal(0)),
            isNull(bRef)),
        "true");

    // "b is not null or c is null" unchanged,
    // but "c is null" is moved to front
    checkSimplifyFilter(
        or(isNotNull(bRef),
            isNull(cRef)),
        "OR(IS NULL(?0.c), IS NOT NULL(?0.b))");

    // "d is null or d is not false" => "d is null or d"
    // (because after the first term we know that d cannot be null)
    checkSimplifyFilter(
        or(isNull(dRef),
            isNotFalse(dRef)),
        "OR(IS NULL(?0.d), ?0.d)");

    // multiple predicates are handled correctly
    checkSimplifyFilter(
        and(
            or(eq(bRef, literal(1)),
                eq(bRef, literal(2))),
            eq(bRef, literal(2)),
            eq(aRef, literal(3)),
            or(eq(aRef, literal(3)),
                eq(aRef, literal(4)))),
        "AND(=(?0.b, 2), =(?0.a, 3))");

    checkSimplify3(
        or(lt(vInt(), nullInt),
            ne(literal(0), vInt())),
        "OR(null, <>(0, ?0.int0))",
        "<>(0, ?0.int0)",
        "true");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5780">[CALCITE-5780]
   * Simplify '1 > x OR 1 <= x OR x IS NULL' to TRUE</a>. */
  @Test void testSimplifyOrTermsWithReverseOrderComparison() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "1 > a or 1 <= a or a is null" ==> "true"
    checkSimplifyFilter(
        or(gt(literal(1), aRef),
            le(literal(1), aRef),
            isNull(aRef)),
        "true");

    // "1 <= a or 1 > a or a is null" ==> "true"
    checkSimplifyFilter(
        or(le(literal(1), aRef),
            gt(literal(1), aRef),
            isNull(aRef)),
        "true");

    // "a is null or 1 > a or 1 <= a" ==> "true"
    checkSimplifyFilter(
        or(isNull(aRef),
            gt(literal(1), aRef),
            le(literal(1), aRef)),
        "true");

    // "2 > a or 0 < a or a is null" ==> "true"
    checkSimplifyFilter(
        or(gt(literal(2), aRef),
            lt(literal(0), aRef),
            isNull(aRef)),
        "true");

    // "1 > a or a >= 1 or a is null" ==> "true"
    checkSimplifyFilter(
        or(gt(literal(1), aRef),
            ge(aRef, literal(1)),
            isNull(aRef)),
        "true");

    // "1 <= a or a < 1 or a is null" ==> "true"
    checkSimplifyFilter(
        or(le(literal(1), aRef),
            lt(aRef, literal(1)),
            isNull(aRef)),
        "true");

    // "a >= 1 or 1 > a or a is null" ==> "true"
    checkSimplifyFilter(
        or(ge(aRef, literal(1)),
            gt(literal(1), aRef),
            isNull(aRef)),
        "true");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6638">[CALCITE-6638]
   * Optimization that simplifies expressions such as
   * '1 > a or 1 <= a or a is null' to TRUE is incorrect
   * when it requires casts that are not lossless</a>. */
  @Test void testSimplifyOrTermsWithLosslessCasts() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType).nullable(true)
        .build();

    final RelDataType intNullType = typeFactory.createTypeWithNullability(intType, true);
    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER), >=(1, CAST(?0.a):INTEGER))"
    // when (?0.a) is INTEGER
    // ==> "TRUE"
    checkSimplifyFilter(
        or(isNull(aRef),
            lt(literal(1), rexBuilder.makeCast(intNullType, aRef)),
            ge(literal(1), rexBuilder.makeCast(intNullType, aRef))),
        "true");
  }

  @Test void testSimplifyOrTermsWithLosslessCasts1() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "IS NULL(?0.a), <(1, CAST(?0.a):INTEGER NOT NULL), >=(1, CAST(?0.a):INTEGER NOT NULL)"
    // when (?0.a) is INTEGER
    // ==> "TRUE"
    checkSimplifyFilter(
        or(isNull(aRef),
            lt(literal(1), rexBuilder.makeCast(intType, aRef)),
            ge(literal(1), rexBuilder.makeCast(intType, aRef))),
        "true");
  }

  @Test void testSimplifyOrTermsWithLosslessCasts2() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType bigIntType = typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RelDataType rowType = typeFactory.builder()
        .add("a", bigIntType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER NOT NULL), >=(1, CAST(?0.a):INTEGER NOT NULL))"
    // when (?0.a) is BIGINT
    // ==>
    // "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER NOT NULL), >=(1, CAST(?0.a):INTEGER NOT NULL))"
    checkSimplifyFilter(
        or(isNull(aRef),
            lt(literal(1), rexBuilder.makeCast(intType, aRef)),
            ge(literal(1), rexBuilder.makeCast(intType, aRef))),
        "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER NOT NULL), >=(1, CAST(?0.a):INTEGER NOT NULL))");
  }

  @Test void testSimplifyOrTermsWithLosslessCasts3() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType intNullType = typeFactory.createTypeWithNullability(intType, true);
    final RelDataType bigIntType = typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RelDataType rowType = typeFactory.builder()
        .add("a", bigIntType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER), >=(1, CAST(?0.a):INTEGER))"
    // when (?0.a) is BIGINT
    // ==> "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER), >=(1, CAST(?0.a):INTEGER))"
    checkSimplifyFilter(
        or(isNull(aRef),
            lt(literal(1), rexBuilder.makeCast(intNullType, aRef)),
            ge(literal(1), rexBuilder.makeCast(intNullType, aRef))),
        "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER), >=(1, CAST(?0.a):INTEGER))");
  }

  @Test void testSimplifyOrTermsWithLosslessCasts4() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType tinyIntType = typeFactory.createSqlType(SqlTypeName.TINYINT);
    final RelDataType rowType = typeFactory.builder()
        .add("a", tinyIntType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER NOT NULL), >=(1, CAST(?0.a):INTEGER NOT NULL))"
    // when (?0.a) is TINYINT
    // ==> "true"
    checkSimplifyFilter(
        or(isNull(aRef),
            lt(literal(1), rexBuilder.makeCast(intType, aRef)),
            ge(literal(1), rexBuilder.makeCast(intType, aRef))),
        "true");
  }

  @Test void testSimplifyOrTermsWithLosslessCasts5() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType intNullType = typeFactory.createTypeWithNullability(intType, true);
    final RelDataType tinyIntType = typeFactory.createSqlType(SqlTypeName.TINYINT);
    final RelDataType rowType = typeFactory.builder()
        .add("a", tinyIntType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    // "OR(IS NULL(?0.a), <(1, CAST(?0.a):INTEGER), >=(1, CAST(?0.a):INTEGER))"
    // when (?0.a) is TINYINT
    // ==> "true"
    checkSimplifyFilter(
        or(isNull(aRef),
            lt(literal(1), rexBuilder.makeCast(intNullType, aRef)),
            ge(literal(1), rexBuilder.makeCast(intNullType, aRef))),
        "true");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8066">[CALCITE-8066]
   * RexSimplify output grows quadratically when simplifying a boolean CASE
   * with many equality branches on a nullable operand</a>. */
  @Test void testSimplifyLargeBooleanCaseOnVarcharEquality() {
    final int n = 400;
    final List<RexNode> operands = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      operands.add(eq(vVarchar(), rexBuilder.makeLiteral("K" + i)));
      operands.add(i % 8 == 0 ? trueLiteral : falseLiteral);
    }
    operands.add(falseLiteral);
    final RexNode simplified = simplify.simplifyUnknownAsFalse(case_(operands));
    assertThat(simplified.toString().length(), lessThan(50 * n));
  }

  /** A small instance of the boolean CASE in
   * {@link #testSimplifyLargeBooleanCaseOnVarcharEquality()}: the later branch
   * is implied by its own condition, so the earlier conditions drop out. */
  @Test void testSimplifySmallBooleanCaseOnIntEquality() {
    final List<RexNode> operands = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      operands.add(eq(vInt(), literal(i)));
      operands.add(i % 8 == 0 ? trueLiteral : falseLiteral);
    }
    operands.add(falseLiteral);
    checkSimplifyFilter(case_(operands), "SEARCH(?0.int0, Sarg[0, 8])");
  }

  /** Small instance of the CASE in CALCITE-8066 on a nullable VARCHAR
   * operand; the earlier false branches must not leave conjuncts behind. */
  @Test void testSimplifySmallBooleanCaseOnVarcharEquality() {
    final List<RexNode> operands = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      operands.add(eq(vVarchar(), rexBuilder.makeLiteral("K" + i)));
      operands.add(i % 8 == 0 ? trueLiteral : falseLiteral);
    }
    operands.add(falseLiteral);
    checkSimplifyFilter(case_(operands), "SEARCH(?0.varchar0, Sarg['K0', 'K8']:CHAR(2))");
  }

  /** Tests {@link RelOptPredicateList#isEffectivelyNotNull(RexNode)} for
   * CALCITE-8066: a true comparison implies its operands are not null. */
  @Test void testIsEffectivelyNotNullFromComparison() {
    final RexNode x = vInt();
    final RexNode y = vInt(1);
    for (RexNode p : ImmutableList.of(eq(x, literal(1)), ne(x, literal(1)),
        gt(x, literal(1)), ge(x, literal(1)), lt(x, literal(1)),
        le(x, literal(1)))) {
      final RelOptPredicateList predicates =
          RelOptPredicateList.of(rexBuilder, ImmutableList.of(p));
      assertTrue(predicates.isEffectivelyNotNull(x), p::toString);
      assertFalse(predicates.isEffectivelyNotNull(y), p::toString);
    }
    // IS NOT DISTINCT FROM can be true when the operand is null
    final RelOptPredicateList notDistinct =
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(isNotDistinctFrom(x, literal(1))));
    assertFalse(notDistinct.isEffectivelyNotNull(x));
  }

  /** Tests that a SEARCH is effectively not null only if its operand is. */
  @Test void testIsEffectivelyNotNullOfSearch() {
    final RexNode x = vInt();
    final RexNode search =
        rexBuilder.makeIn(x, ImmutableList.of(literal(1), literal(2)));
    assertThat(search.getKind(), is(SqlKind.SEARCH));
    assertFalse(RelOptPredicateList.EMPTY.isEffectivelyNotNull(search));
    final RelOptPredicateList predicates =
        RelOptPredicateList.of(rexBuilder, ImmutableList.of(isNotNull(x)));
    assertTrue(predicates.isEffectivelyNotNull(search));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8061">[CALCITE-8061]
   * SubQueryRemoveRule returns wrong results for a constant IN a sub-query with
   * NULLs under IS [NOT] TRUE</a>. */
  @Test void testIsEffectivelyNotNullOfInSubQuery() {
    final RelOptCluster cluster =
        RelOptCluster.create(new VolcanoPlanner(), rexBuilder);
    final RelNode nullableColumn =
        LogicalValues.createEmpty(cluster,
            typeFactory.builder().add("C", tInt(true)).build());
    final RelNode notNullColumn =
        LogicalValues.createEmpty(cluster,
            typeFactory.builder().add("C", tInt(false)).build());

    // "1 IN (sub-query)" can be UNKNOWN if the sub-query can return a NULL,
    // thus IS NOT TRUE cannot become NOT
    final RexNode in =
        RexSubQuery.in(nullableColumn, ImmutableList.of(literal(1)));
    assertFalse(RelOptPredicateList.EMPTY.isEffectivelyNotNull(in));
    assertThat(simplify.simplify(isNotTrue(in)), is(isNotTrue(in)));

    // "x IN (sub-query)" with a NOT NULL column is UNKNOWN only if x is NULL
    final RexNode x = vInt();
    final RexNode xIn = RexSubQuery.in(notNullColumn, ImmutableList.of(x));
    assertFalse(RelOptPredicateList.EMPTY.isEffectivelyNotNull(xIn));
    final RelOptPredicateList predicates =
        RelOptPredicateList.of(rexBuilder, ImmutableList.of(isNotNull(x)));
    assertTrue(predicates.isEffectivelyNotNull(xIn));
  }

  /** As {@link #testSimplifyLargeBooleanCaseOnVarcharEquality()} but each
   * branch value is a non-literal condition. */
  @Test void testSimplifyLargeBooleanCaseWithNonLiteralValues() {
    final int n = 400;
    final List<RexNode> operands = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      operands.add(eq(vInt(), literal(i)));
      operands.add(gt(vInt(1), literal(i)));
    }
    operands.add(falseLiteral);
    final RexNode simplified = simplify.simplifyUnknownAsFalse(case_(operands));
    assertThat(simplified.toString().length(), lessThan(200 * n));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7867">[CALCITE-7867]
   * RexSimplify takes cubic time on long IN and NOT IN lists</a>. An IN list
   * on a NOT NULL operand turns into a large OR of equalities. */
  @Test void testSimplifyLargeOrOfEqualitiesOnNotNullOperand() {
    final int n = 2_000;
    final List<RexNode> terms = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      terms.add(eq(vIntNotNull(), literal(i)));
    }
    final RexNode simplified = simplify.simplifyPreservingType(or(terms));
    assertThat(simplified.getKind(), is(SqlKind.SEARCH));
    final Sarg<?> sarg =
        ((RexLiteral) ((RexCall) simplified).getOperands().get(1))
            .getValueAs(Sarg.class);
    assertThat(sarg.pointCount, is(n));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7867">[CALCITE-7867]
   * RexSimplify takes cubic time on long IN and NOT IN lists</a>. A NOT IN
   * list in a filter turns into a large AND of inequalities, even on a
   * nullable operand. */
  @Test void testSimplifyLargeAndOfNotEqualsAsFilter() {
    final int n = 2_000;
    final List<RexNode> terms = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      terms.add(ne(vInt(), literal(i)));
    }
    final RexNode simplified = simplify.simplifyUnknownAsFalse(and(terms));
    assertThat(simplified.getKind(), is(SqlKind.SEARCH));
    final Sarg<?> sarg =
        ((RexLiteral) ((RexCall) simplified).getOperands().get(1))
            .getValueAs(Sarg.class);
    assertThat(sarg.isComplementedPoints(), is(true));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3178">[CALCITE-3178]
   * RexSimplify takes quadratic time on large OR expressions</a>. While
   * simplifying each term of an OR, RexSimplify used to add the negation of
   * every preceding term as a predicate, so a large IN list (which Druid, for
   * example, expands into an OR) took a long time to plan. Above a threshold,
   * RexSimplify no longer does this. If the threshold stops working, this test
   * will become noticeably slow. */
  @Test void testSimplifyLargeOr() {
    final int n = 20_000;
    final List<RexNode> terms = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      terms.add(eq(vIntNotNull(), literal(i)));
    }
    final RexNode simplified = simplify.simplifyPreservingType(or(terms));
    assertThat(simplified.getKind(), is(SqlKind.SEARCH));
    final Sarg<?> sarg =
        ((RexLiteral) ((RexCall) simplified).getOperands().get(1))
            .getValueAs(Sarg.class);
    assertThat(sarg.pointCount, is(n));
  }

  /** As {@link #testSimplifyLargeOr()}, but for a large AND in a filter. */
  @Test void testSimplifyLargeAnd() {
    final int n = 20_000;
    final List<RexNode> terms = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      terms.add(ne(vInt(), literal(i)));
    }
    final RexNode simplified = simplify.simplifyUnknownAsFalse(and(terms));
    assertThat(simplified.getKind(), is(SqlKind.SEARCH));
    final Sarg<?> sarg =
        ((RexLiteral) ((RexCall) simplified).getOperands().get(1))
            .getValueAs(Sarg.class);
    assertThat(sarg.isComplementedPoints(), is(true));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7032">[CALCITE-7032]
   * Simplify 'NULL > ALL (ARRAY[1,2,NULL])' to 'NULL'</a>. */
  @Test void testSimplifyQuantifyOperatorsWithArray() {
    RexNode operand1 = nullInt;
    RelDataType arrayType = tArray(tInt(true));
    RelDataType arrayType2 = tArray(tSmallInt(true));
    RexNode operand2 =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(literal(1), literal(2), nullInt));
    // "NULL > SOME (ARRAY[1,2,NULL])"
    // ==> "NULL"
    checkSimplify3(rexBuilder.makeCall(SqlStdOperatorTable.SOME_GT, operand1, operand2),
        "null:BOOLEAN", "false", "true");

    // "NULL > SOME (ARRAY[CAST(10 AS SMALLINT),2,NULL])"
    // ==> "NULL"
    operand2 =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(cast(literal(10), tSmallInt()), literal(2), nullInt));
    checkSimplify3(rexBuilder.makeCall(SqlStdOperatorTable.SOME_GT, operand1, operand2),
        "null:BOOLEAN", "false", "true");

    // "NULL > SOME (ARRAY[CAST(100000 AS SMALLINT),2,NULL])"
    // ==> "NULL > SOME (ARRAY[CAST(100000 AS SMALLINT),2,NULL])"
    operand2 =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(cast(literal(100000), tSmallInt()), literal(2), nullInt));
    checkSimplifyUnchanged(rexBuilder.makeCall(SqlStdOperatorTable.SOME_GT, operand1, operand2));

    // "NULL > SOME (CAST(ARRAY[100000,2,NULL] AS SMALLINT ARRAY))"
    // ==> "NULL > SOME (CAST(ARRAY[100000,2,NULL] AS SMALLINT ARRAY))"
    operand2 =
        cast(
            rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(literal(100000), literal(2), nullInt)), arrayType2);
    checkSimplifyUnchanged(rexBuilder.makeCall(SqlStdOperatorTable.SOME_GT, operand1, operand2));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5733">[CALCITE-5733]
   * Simplify 'a = ARRAY[1,2] AND a = ARRAY[2,3]' to 'false'</a>. */
  @Test void testSimplifyArrayEquality() {
    final RelDataType arrayType = tArray(tInt());
    final RexNode aRef = input(arrayType, 0);
    final RexNode array12 =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(literal(1), literal(2)));
    final RexNode array21 =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(literal(2), literal(1)));
    final RexNode array23 =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(literal(2), literal(3)));
    final RexNode array2Null =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(literal(2), nullInt));
    final RexNode arrayDoubleNull =
        rexBuilder.makeCall(arrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(nullInt, nullInt));

    // a = ARRAY[1,2] AND a = ARRAY[2,3]
    final RexNode condition = and(eq(aRef, array12), eq(aRef, array23));
    checkSimplifyFilter(condition, "false");

    // a = ARRAY[1,2] AND a = ARRAY[2,null]
    final RexNode condition2 = and(eq(aRef, array12), eq(aRef, array2Null));
    checkSimplifyFilter(condition2, "false");

    // a = ARRAY[1,2] AND a = ARRAY[null,null]
    final RexNode condition3 = and(eq(aRef, array12), eq(aRef, arrayDoubleNull));
    checkSimplifyFilter(condition3, "false");

    // a = ARRAY[null,null] AND a = ARRAY[null,null]
    final RexNode condition4 = and(eq(aRef, arrayDoubleNull), eq(aRef, arrayDoubleNull));
    checkSimplifyFilter(condition4, "=($0, ARRAY(null:INTEGER, null:INTEGER))");

    // a = ARRAY[1,2] AND a = ARRAY[2,1]
    final RexNode condition5 = and(eq(aRef, array12), eq(aRef, array21));
    checkSimplifyFilter(condition5, "false");

    // Nested type for Array
    final RelDataType nestedArrayType = tArray(arrayType);
    final RexNode nestedRef = input(nestedArrayType, 1);

    final RexNode nestedArray1212 =
        rexBuilder.makeCall(nestedArrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(array12, array12));
    final RexNode nestedArray1221 =
        rexBuilder.makeCall(nestedArrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(array12, array21));
    final RexNode nestedArray232Null =
        rexBuilder.makeCall(nestedArrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(array23, array2Null));
    final RexNode nestedArrayNulls =
        rexBuilder.makeCall(nestedArrayType, SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
            ImmutableList.of(arrayDoubleNull, arrayDoubleNull));

    // a = ARRAY[ARRAY[1,2], ARRAY[1,2]] and a = ARRAY[ARRAY[1,2], ARRAY[2,1]]
    final RexNode nestedCondition =
        and(eq(nestedRef, nestedArray1212), eq(nestedRef, nestedArray1221));
    checkSimplifyFilter(nestedCondition, "false");

    // a = ARRAY[ARRAY[1,2], ARRAY[1,2]] and a = ARRAY[ARRAY[2,3], ARRAY[2,null]]
    final RexNode nestedCondition2 =
        and(eq(nestedRef, nestedArray1212), eq(nestedRef, nestedArray232Null));
    checkSimplifyFilter(nestedCondition2, "false");

    // a = ARRAY[ARRAY[1,2], ARRAY[1,2]] and a = ARRAY[ARRAY[null,null], ARRAY[null,null]]
    final RexNode nestedCondition3 =
        and(eq(nestedRef, nestedArray1212), eq(nestedRef, nestedArrayNulls));
    checkSimplifyFilter(nestedCondition3, "false");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5733">[CALCITE-5733]
   * Simplify 'a = ARRAY[1,2] AND a = ARRAY[2,3]' to 'false'</a>. */
  @Test void testSimplifyMultisetEquality() {
    final RelDataType multisetType = typeFactory.createMultisetType(tInt(), -1);
    final RexNode aRef = input(multisetType, 0);
    final RexNode multiset12 =
        rexBuilder.makeCall(multisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(literal(1), literal(2)));
    final RexNode multiset21 =
        rexBuilder.makeCall(multisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(literal(2), literal(1)));
    final RexNode multiset23 =
        rexBuilder.makeCall(multisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(literal(2), literal(3)));
    final RexNode multiset2Null =
        rexBuilder.makeCall(multisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(literal(2), nullInt));
    final RexNode multisetDoubleNull =
        rexBuilder.makeCall(multisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(nullInt, nullInt));

    // a = MULTISET[1,2] AND a = MULTISET[2,3]
    final RexNode condition = and(eq(aRef, multiset12), eq(aRef, multiset23));
    checkSimplifyFilter(condition, "false");

    // a = MULTISET[1,2] AND a = MULTISET[2,null]
    final RexNode condition2 = and(eq(aRef, multiset12), eq(aRef, multiset2Null));
    checkSimplifyFilter(condition2, "false");

    // a = MULTISET[1,2] AND a = MULTISET[null,null]
    final RexNode condition3 = and(eq(aRef, multiset12), eq(aRef, multisetDoubleNull));
    checkSimplifyFilter(condition3, "false");

    // a = MULTISET[null,null] AND a = MULTISET[null,null]
    final RexNode condition4 = and(eq(aRef, multisetDoubleNull), eq(aRef, multisetDoubleNull));
    checkSimplifyFilter(condition4, "=($0, MULTISET(null:INTEGER, null:INTEGER))");

    // a = MULTISET[1,2] AND a = MULTISET[2,1]
    final RexNode condition5 = and(eq(aRef, multiset12), eq(aRef, multiset21));
    checkSimplifyFilter(condition5, "AND(=($0, MULTISET(1, 2)), =($0, MULTISET(2, 1)))");

    // Nested type for Multiset
    final RelDataType nestedMultisetType = typeFactory.createMultisetType(multisetType, -1);
    final RexNode nestedRef = input(nestedMultisetType, 1);

    final RexNode nestedMultiset1212 =
        rexBuilder.makeCall(nestedMultisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(multiset12, multiset12));
    final RexNode nestedMultiset1221 =
        rexBuilder.makeCall(nestedMultisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(multiset12, multiset21));
    final RexNode nestedMultiset232Null =
        rexBuilder.makeCall(nestedMultisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(multiset23, multiset2Null));
    final RexNode nestedMultisetNulls =
        rexBuilder.makeCall(nestedMultisetType, SqlStdOperatorTable.MULTISET_VALUE,
            ImmutableList.of(multisetDoubleNull, multisetDoubleNull));

    // a = MULTISET[MULTISET[1,2], MULTISET[1,2]] and a = MULTISET[MULTISET[1,2], MULTISET[2,1]]
    final RexNode nestedCondition =
        and(eq(nestedRef, nestedMultiset1212), eq(nestedRef, nestedMultiset1221));
    checkSimplifyFilter(nestedCondition,
        "AND(=($1, MULTISET(MULTISET(1, 2), MULTISET(1, 2))),"
            + " =($1, MULTISET(MULTISET(1, 2), MULTISET(2, 1))))");

    // a = MULTISET[MULTISET[1,2], MULTISET[1,2]] and a = MULTISET[MULTISET[2,3], MULTISET[2,null]]
    final RexNode nestedCondition2 =
        and(eq(nestedRef, nestedMultiset1212), eq(nestedRef, nestedMultiset232Null));
    checkSimplifyFilter(nestedCondition2, "false");

    // a = MULTISET[MULTISET[1,2], MULTISET[1,2]]
    // and a = MULTISET[MULTISET[null,null], MULTISET[null,null]]
    final RexNode nestedCondition3 =
        and(eq(nestedRef, nestedMultiset1212), eq(nestedRef, nestedMultisetNulls));
    checkSimplifyFilter(nestedCondition3, "false");
  }

  @Test void testSimplifyRange() {
    final RexNode aRef = input(tInt(), 0);
    // ((0 < a and a <= 10) or a >= 15) and a <> 6 and a <> 12
    RexNode expr =
        and(
            or(
                and(lt(literal(0), aRef),
                    le(aRef, literal(10))),
                ge(aRef, literal(15))),
            ne(aRef, literal(6)),
            ne(aRef, literal(12)));
    final String simplified =
        "SEARCH($0, Sarg[(0..6), (6..10], [15..+\u221e)])";
    final String expanded = "OR(AND(>($0, 0), <($0, 6)), AND(>($0, 6),"
        + " <=($0, 10)), >=($0, 15))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyRange2() {
    final RexNode aRef = input(tInt(true), 0);
    // a is null or a >= 15
    RexNode expr =
        or(isNull(aRef),
            ge(aRef, literal(15)));
    checkSimplify(expr, "SEARCH($0, Sarg[[15..+\u221e); NULL AS TRUE])")
        .expandedSearch("OR(IS NULL($0), >=($0, 15))");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4190">[CALCITE-4190]
   * OR simplification incorrectly loses term</a>. */
  @Test void testSimplifyRange3() {
    final RexNode aRef = input(tInt(true), 0);
    // (0 < a and a <= 10) or a is null or (8 < a and a < 12) or a >= 15
    RexNode expr =
        or(
            and(lt(literal(0), aRef),
                le(aRef, literal(10))),
            isNull(aRef),
            and(lt(literal(8), aRef),
                lt(aRef, literal(12))),
            ge(aRef, literal(15)));
    // [CALCITE-4190] causes "or a >= 15" to disappear from the simplified form.
    final String simplified =
        "SEARCH($0, Sarg[(0..12), [15..+\u221e); NULL AS TRUE])";
    final String expanded =
        "OR(IS NULL($0), AND(>($0, 0), <($0, 12)), >=($0, 15))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyRange4() {
    final RexNode aRef = input(tInt(true), 0);
    // not (a = 3 or a = 5)
    RexNode expr =
        not(
            or(eq(aRef, literal(3)),
                eq(aRef, literal(5))));
    final String expected =
        "SEARCH($0, Sarg[(-\u221e..3), (3..5), (5..+\u221e)])";
    final String expanded = "AND(<>($0, 3), <>($0, 5))";
    checkSimplify(expr, expected)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyRange5() {
    final RexNode aRef = input(tInt(true), 0);
    // not (a = 3 or a = 5) or a is null
    RexNode expr =
        or(
            not(
                or(eq(aRef, literal(3)),
                    eq(aRef, literal(5)))),
            isNull(aRef));
    final String simplified =
        "SEARCH($0, Sarg[(-\u221e..3), (3..5), (5..+\u221e); NULL AS TRUE])";
    final String expanded = "OR(IS NULL($0), AND(<>($0, 3), <>($0, 5)))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyRange6() {
    // An IS NULL condition would not usually become a Sarg,
    // but here it is combined with another condition, and together they cross
    // the complexity threshold.
    final RexNode aRef = input(tInt(true), 0);
    final RexNode bRef = input(tInt(true), 1);
    // a in (1, 2) or b is null
    RexNode expr = or(eq(aRef, literal(1)), eq(aRef, literal(2)), isNull(bRef));
    final String simplified =
        "OR(IS NULL($1), SEARCH($0, Sarg[1, 2]))";
    final String expanded = "OR(IS NULL($1), =($0, 1), =($0, 2))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyRange7() {
    final RexNode aRef = input(tInt(true), 0);
    // a is not null and a > 3 and a < 10
    RexNode expr =
        and(isNotNull(aRef),
            gt(aRef, literal(3)),
            lt(aRef, literal(10)));
    final String simplified = "SEARCH($0, Sarg[(3..10); NULL AS FALSE])";
    final String expanded = "AND(IS NOT NULL($0), AND(>($0, 3), <($0, 10)))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyRange8() {
    final RexNode aRef = input(tInt(true), 0);
    // a not in (1.0, 2.0)
    RexNode expr =
        not(
            in(aRef,
                literal(new BigDecimal("1.0")),
                literal(new BigDecimal("2.0"))));
    final String simplified = "SEARCH($0, "
        + "Sarg[(-\u221e..1.0:DECIMAL(2, 1)),"
        + " (1.0:DECIMAL(2, 1)..2.0:DECIMAL(2, 1)),"
        + " (2.0:DECIMAL(2, 1)..+\u221e)]:DECIMAL(2, 1))";
    checkSimplify(expr, simplified);

    // The following identical to previous, and simplifies to the same:
    //   a < 1.0 or (1.0 < a and a < 2.0) or 2.0 < a
    RexNode expr2 =
        or(lt(aRef, literal(new BigDecimal("1.0"))),
            and(lt(literal(new BigDecimal("1.0")), aRef),
                lt(aRef, literal(new BigDecimal("2.0")))),
            lt(literal(new BigDecimal("2.0")), aRef));
    checkSimplify(expr2, simplified);

    // Identical to previous, except one "2.0" is "2":
    //   a < 1.0 or (1.0 < a and a < 2.0) or 2 < a
    RexNode expr3 =
        or(lt(aRef, literal(new BigDecimal("1.0"))),
            and(lt(literal(new BigDecimal("1.0")), aRef),
                lt(aRef, literal(new BigDecimal("2.0")))),
            lt(literal(new BigDecimal("2")), aRef));
    final String simplified3 = "SEARCH($0, "
        + "Sarg[(-\u221e..1.0:DECIMAL(11, 1)),"
        + " (1.0:DECIMAL(11, 1)..2.0:DECIMAL(11, 1)),"
        + " (2:DECIMAL(11, 1)..+\u221e)]:DECIMAL(11, 1))";
    checkSimplify(expr3, simplified3);
  }

  @Test void testSimplifyRange9() {
    // Contiguous ranges can be merged:
    //   a > 1 and a <= 2 or a > 2.0 and a < 3
    // becomes
    //   a > 1 and a < 3
    final RexNode aRef = input(tInt(true), 0);
    RexNode expr =
        or(
            and(gt(aRef, literal(1)),
                le(aRef, literal(2))),
            and(gt(aRef, literal(new BigDecimal("2.0"))),
                lt(aRef, literal(3))));
    final String simplified = "SEARCH($0, "
        + "Sarg[(1:DECIMAL(11, 1)..3:DECIMAL(11, 1))]:DECIMAL(11, 1))";
    checkSimplify(expr, simplified);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8064">[CALCITE-8064]
   * RexSimplify throws ClassCastException when it combines comparisons with an
   * exact and an approximate literal</a>. The value of 1 is a BigDecimal and
   * the value of 0.01E0 is a Double, so RexSimplify cannot compare them, and
   * it keeps the comparisons as they are. */
  @Test void testSimplifyExactAndApproximateBounds() {
    // Paranoid mode cannot enumerate the values of a DOUBLE
    simplify = this.simplify.withParanoid(false);
    final RexNode x = input(tDouble(true), 0);
    final RexNode one = literal(1);
    final RexNode cent = literal(0.01d);
    // x > 1 AND x > 0.01E0
    checkSimplifyUnchanged(and(gt(x, one), gt(x, cent)));
    // x > 1 OR x <= 0.01E0
    checkSimplifyUnchanged(or(gt(x, one), le(x, cent)));
    // x <> 1 AND x <> 0.01E0
    checkSimplifyUnchanged(and(ne(x, one), ne(x, cent)));
    // x <> 1 OR x <> 0.01E0
    checkSimplifyUnchanged(or(ne(x, one), ne(x, cent)));
    // x = 1 AND x > 0.01E0
    checkSimplifyUnchanged(and(eq(x, one), gt(x, cent)));
    // x IN (1, 2) AND x > 0.01E0
    checkSimplifyUnchanged(and(in(x, one, literal(2)), gt(x, cent)));

    // "x > 1" as a predicate does not decide "x > 0.01E0".
    // x > 0.01E0, with the predicate x > 1
    final RelOptPredicateList predicates =
        RelOptPredicateList.of(rexBuilder, ImmutableList.of(gt(x, one)));
    checkSimplifyFilter(gt(x, cent), predicates, ">($0, 0.01E0)");

    // A DOUBLE literal can also hold a BigDecimal value
    final RexNode exactOne =
        rexBuilder.makeExactLiteral(BigDecimal.ONE, tDouble());
    // CAST(1 AS DOUBLE) = 0.01E0
    checkSimplifyUnchanged(eq(exactOne, cent));
    // CAST(1 AS DOUBLE) < 0.01E0
    checkSimplifyUnchanged(lt(exactOne, cent));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8063">[CALCITE-8063]
   * RexSimplify should not assume how the runtime treats special FP
   * values</a>. Floating-point values do not have a total order: the runtime
   * decides how NaN compares with every value, and how -0.0 compares with
   * 0.0. So RexSimplify keeps the comparisons whose result depends on the
   * runtime. */
  @Test void testSimplifyKeepsSpecialFloatingPointComparisons() {
    // Paranoid mode cannot enumerate the values of a DOUBLE
    simplify = this.simplify.withParanoid(false);
    final RexNode x = input(tDouble(true), 0);
    final RexNode nan = literal(Double.NaN);
    final RexNode zero = literal(0d);
    final RexNode negZero = literal(-0d);
    final RexNode one = literal(1d);

    // SQL has no literal for NaN. In the comments of this test, NaN means
    // CAST('NaN' AS DOUBLE).

    // If x is NaN, "x = x" need not be TRUE, and "x <> x" need not be FALSE.
    // x = x
    checkSimplifyUnchanged(eq(x, x));
    // x <> x
    checkSimplifyUnchanged(ne(x, x));
    // x <= x
    checkSimplifyUnchanged(le(x, x));
    // x < x
    checkSimplifyUnchanged(lt(x, x));

    // Comparisons of two literals.
    // NaN = NaN
    checkSimplifyUnchanged(eq(nan, nan));
    // NaN > 1E0
    checkSimplifyUnchanged(gt(nan, one));
    // -0E0 = 0E0
    checkSimplifyUnchanged(eq(negZero, zero));
    // -0E0 < 0E0
    checkSimplifyUnchanged(lt(negZero, zero));

    // Comparisons of x with NaN, or with both -0.0 and 0.0.
    // x < NaN OR x >= NaN
    checkSimplifyUnchanged(or(lt(x, nan), ge(x, nan)));
    // x = 0E0 AND x <> -0E0
    checkSimplifyUnchanged(and(eq(x, zero), ne(x, negZero)));
    // x = 0E0 AND x = -0E0
    checkSimplifyUnchanged(and(eq(x, zero), eq(x, negZero)));
    // x = -0E0 AND x < 0E0
    checkSimplifyUnchanged(and(eq(x, negZero), lt(x, zero)));
    // x <> 0E0 OR x <> -0E0
    checkSimplifyUnchanged(or(ne(x, zero), ne(x, negZero)));
    // x <> -0E0, with the predicate x = 0E0
    final RelOptPredicateList predicates =
        RelOptPredicateList.of(rexBuilder, ImmutableList.of(eq(x, zero)));
    checkSimplifyFilter(ne(x, negZero), predicates, "<>($0, -0.0E0)");

    // Comparisons of other literals do not depend on the runtime.
    // 0E0 < 1E0
    checkSimplify(lt(zero, one), "true");

    // "x = y" is redundant only if x and y are equal to the same constant. The
    // values of 1 (a BigDecimal) and 2.0E0 (a Double) cannot be compared, and
    // the runtime decides whether -0.0 = 0.0, so "x = y" must stay.
    final RexNode y = input(tDouble(true), 1);
    final RexNode two = literal(2d);
    final RexNode exactOne =
        rexBuilder.makeExactLiteral(BigDecimal.ONE, tDouble());
    // x = CAST(1 AS DOUBLE) AND y = 2E0 AND x = y
    checkSimplifyUnchanged(and(eq(x, exactOne), eq(y, two), eq(x, y)));
    // x = -0E0 AND y = 0E0 AND x = y
    checkSimplifyUnchanged(and(eq(x, negZero), eq(y, zero), eq(x, y)));
    // x = 1E0 AND y = 1E0 AND x = y
    checkSimplifyFilter(and(eq(x, one), eq(y, one), eq(x, y)),
        "AND(=($0, 1.0E0), =($1, 1.0E0))");
    // x = 1E0 AND y = 2E0 AND x = y
    checkSimplifyFilter(and(eq(x, one), eq(y, two), eq(x, y)), "false");

    // If x is NaN, "NOT (x < y)" can be TRUE when "x >= y" is FALSE.
    // NOT (x < y)
    checkSimplifyUnchanged(not(lt(x, y)));
    // NOT (x < x)
    checkSimplifyUnchanged(not(lt(x, x)));
    // NOT (NaN < 1E0)
    checkSimplifyUnchanged(not(lt(nan, one)));
    // NOT (x BETWEEN 1E0 AND 2E0)
    checkSimplifyUnchanged(not(rexBuilder.makeBetween(x, one, two)));
    // NOT (x >= 1E0 AND x <= 2E0)
    checkSimplify(not(and(ge(x, one), le(x, two))),
        "OR(NOT(>=($0, 1.0E0)), NOT(<=($0, 2.0E0)))");
    // "<>" is the negation of "=" for all values, including NaN.
    // NOT (x = y)
    checkSimplify(not(eq(x, y)), "<>($0, $1)");
    // NOT (x <> y)
    checkSimplify(not(ne(x, y)), "=($0, $1)");
    // NOT (x IN (1E0, 2E0)), where IN is a SEARCH
    checkSimplify(not(rexBuilder.makeIn(x, ImmutableList.of(one, two))),
        "SEARCH($0, Sarg[(-\u221e..1.0E0:DOUBLE), (1.0E0:DOUBLE..2.0E0:DOUBLE), "
            + "(2.0E0:DOUBLE..+\u221e)]:DOUBLE)");

    // If x is NaN, "x < 1" and "x >= 1" can both be FALSE, so these terms do
    // not cover all the values of x, and "x < 1 OR x > 1" is not "x <> 1".
    // x < 1E0 OR x >= 1E0
    checkSimplifyUnchanged(or(lt(x, one), ge(x, one)));
    // x < 1E0 OR x > 1E0
    checkSimplifyUnchanged(or(lt(x, one), gt(x, one)));
    // x > 0E0 AND x < 1E0
    checkSimplifyUnchanged(and(gt(x, zero), lt(x, one)));

    // For all values of x, including NaN, "x = 1" is TRUE or "x <> 1" is TRUE,
    // but not both. So "=" and "<>" can be combined, but not with ranges.
    // x = 1E0 OR x = 2E0
    checkSimplify(or(eq(x, one), eq(x, two)),
        "SEARCH($0, Sarg[1.0E0:DOUBLE, 2.0E0:DOUBLE]:DOUBLE)");
    // NOT (x = 1E0 OR x = 2E0)
    checkSimplify(not(or(eq(x, one), eq(x, two))),
        "SEARCH($0, Sarg[(-\u221e..1.0E0:DOUBLE), (1.0E0:DOUBLE..2.0E0:DOUBLE), "
            + "(2.0E0:DOUBLE..+\u221e)]:DOUBLE)");
    // x = 1E0 OR x <> 1E0
    checkSimplifyFilter(or(eq(x, one), ne(x, one)), "IS NOT NULL($0)");
    // x = 1E0 OR x = 2E0 OR x < 0E0
    checkSimplify(or(eq(x, one), eq(x, two), lt(x, zero)),
        "OR(SEARCH($0, Sarg[1.0E0:DOUBLE, 2.0E0:DOUBLE]:DOUBLE), <($0, 0.0E0))");
    // The value is UNKNOWN if x is NULL, and FALSE otherwise. For other types
    // this is simplified to "x <> x", but that can be TRUE if x is NaN.
    // x <> 1E0 AND x IS NULL
    checkSimplify3(and(ne(x, one), isNull(x)),
        "AND(null, IS NULL($0))", "false", "IS NULL($0)");

    // -0.0 + 0 is 0.0, so "x + 0" is not "x".
    // x + 0
    checkSimplifyUnchanged(plus(x, literal(0)));
    // 0 + x
    checkSimplifyUnchanged(plus(literal(0), x));
    // "x - 0" is "x" for all values, including -0.0 and NaN.
    // x - 0
    checkSimplify(sub(x, literal(0)), "$0");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8063">[CALCITE-8063]
   * RexSimplify should not assume how the runtime treats special FP
   * values</a>. At runtime, a value of type ANY or VARIANT can be a DOUBLE, so
   * it can be NaN. */
  @Test void testSimplifyKeepsComparisonsOfDynamicTypes() {
    // Paranoid mode cannot enumerate the values of these types
    simplify = this.simplify.withParanoid(false);
    final RexNode one = literal(1);
    final RexNode two = literal(2);
    for (SqlTypeName typeName
        : ImmutableList.of(SqlTypeName.ANY, SqlTypeName.VARIANT)) {
      final RelDataType type =
          typeFactory.createTypeWithNullability(
              typeFactory.createSqlType(typeName), true);
      final RexNode v = input(type, 0);
      final RexNode array = input(tArray(type), 0);
      // v = v
      checkSimplifyUnchanged(eq(v, v));
      // v <> v
      checkSimplifyUnchanged(ne(v, v));
      // array = array
      checkSimplifyUnchanged(eq(array, array));
      // NOT (v < 1)
      checkSimplifyUnchanged(not(lt(v, one)));
      // v < 1 OR v >= 1
      checkSimplifyUnchanged(or(lt(v, one), ge(v, one)));
      // v < 1 OR v > 1
      checkSimplifyUnchanged(or(lt(v, one), gt(v, one)));
      // v = 1 OR v = 2
      checkSimplify(or(eq(v, one), eq(v, two)), "SEARCH($0, Sarg[1, 2])");
      // NOT (v = 1 OR v = 2)
      checkSimplify(not(or(eq(v, one), eq(v, two))),
          "SEARCH($0, Sarg[(-\u221e..1), (1..2), (2..+\u221e)])");
    }
  }

  /** Creates an ARRAY constructor. */
  private RexNode array(RelDataType type, RexNode... elements) {
    return rexBuilder.makeCall(type,
        SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
        ImmutableList.copyOf(elements));
  }

  /** Creates a MULTISET constructor. */
  private RexNode multiset(RelDataType type, RexNode... elements) {
    return rexBuilder.makeCall(type, SqlStdOperatorTable.MULTISET_VALUE,
        ImmutableList.copyOf(elements));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8063">[CALCITE-8063]
   * RexSimplify should not assume how the runtime treats special FP
   * values</a>. Two constants that are different RexNodes can have the same
   * value. For example, the runtime can treat -0.0 and 0.0 as equal, so a value
   * can be equal to both, also if they are elements of an ARRAY. */
  @Test void testSimplifyConstantsThatCanBeEqual() {
    // Paranoid mode cannot enumerate the values of a DOUBLE
    simplify = this.simplify.withParanoid(false);
    final RexNode zero = literal(0d);
    final RexNode negZero = literal(-0d);
    final RexNode one = literal(1d);
    final RexNode two = literal(2d);

    // Comparisons of ROW and MULTISET literals. Their elements are RexLiterals,
    // which compareTo cannot compare.
    final RelDataType rowType =
        typeFactory.builder().add("A", tDouble()).build();
    final RelDataType intRowType =
        typeFactory.builder().add("A", tInt()).build();
    final RelDataType multisetType =
        typeFactory.createMultisetType(tDouble(), -1);
    final RexNode rowLiteral =
        rexBuilder.makeLiteral(ImmutableList.of(one), rowType, false);
    final RexNode multisetLiteral =
        rexBuilder.makeLiteral(ImmutableList.of(one), multisetType, false);
    final RexNode intRow1 =
        rexBuilder.makeLiteral(ImmutableList.of(literal(1)), intRowType, false);
    final RexNode intRow2 =
        rexBuilder.makeLiteral(ImmutableList.of(literal(2)), intRowType, false);
    // ROW(1E0) = ROW(1E0)
    checkSimplifyUnchanged(eq(rowLiteral, rowLiteral));
    // MULTISET[1E0] = MULTISET[1E0]
    checkSimplifyUnchanged(eq(multisetLiteral, multisetLiteral));
    // ROW(1) = ROW(2)
    checkSimplifyUnchanged(eq(intRow1, intRow2));

    // "a = c1 AND a = c2" is FALSE only if c1 and c2 are known to be different
    final RelDataType arrayType = tArray(tDouble());
    final RexNode a = input(arrayType, 0);
    final RexNode m = input(multisetType, 0);
    final RexNode r = input(intRowType, 0);
    // a = ARRAY[0E0] AND a = ARRAY[-0E0]
    checkSimplifyUnchanged(
        and(eq(a, array(arrayType, zero)), eq(a, array(arrayType, negZero))));
    // m = MULTISET[0E0, 1E0] AND m = MULTISET[1E0, -0E0]
    checkSimplifyUnchanged(
        and(eq(m, multiset(multisetType, zero, one)),
            eq(m, multiset(multisetType, one, negZero))));
    // a = ARRAY[0E0, 1E0] AND a = ARRAY[-0E0, 2E0]
    checkSimplifyFilter(
        and(eq(a, array(arrayType, zero, one)),
            eq(a, array(arrayType, negZero, two))), "false");
    // a = ARRAY[0E0] AND a = ARRAY[-0E0, 1E0]
    checkSimplifyFilter(
        and(eq(a, array(arrayType, zero)),
            eq(a, array(arrayType, negZero, one))), "false");
    // a = ARRAY[NULL, 0E0] AND a = ARRAY[NULL, -0E0]
    checkSimplifyUnchanged(
        and(eq(a, array(arrayType, nullDouble, zero)),
            eq(a, array(arrayType, nullDouble, negZero))));
    // The order of the elements of a multiset has no meaning, but the number of
    // equal elements has.
    // m = MULTISET[1E0, 1E0, 2E0] AND m = MULTISET[1E0, 2E0, 2E0]
    checkSimplifyFilter(
        and(eq(m, multiset(multisetType, one, one, two)),
            eq(m, multiset(multisetType, one, two, two))), "false");
    // m = MULTISET[1E0, NULL] AND m = MULTISET[NULL, 2E0]
    checkSimplifyFilter(
        and(eq(m, multiset(multisetType, one, nullDouble)),
            eq(m, multiset(multisetType, nullDouble, two))), "false");
    // m = MULTISET[1E0, NULL, 2E0] AND m = MULTISET[2E0, 1E0, NULL]
    checkSimplifyUnchanged(
        and(eq(m, multiset(multisetType, one, nullDouble, two)),
            eq(m, multiset(multisetType, two, one, nullDouble))));
    // Here each multiset is a literal and not a constructor call.
    // m = MULTISET[1E0, 2E0] AND m = MULTISET[2E0, 1E0]
    checkSimplifyUnchanged(
        and(eq(m, rexBuilder.makeLiteral(ImmutableList.of(one, two), multisetType, false)),
            eq(m, rexBuilder.makeLiteral(ImmutableList.of(two, one), multisetType, false))));
    // r = ROW(1) AND r = ROW(2)
    checkSimplifyFilter(and(eq(r, intRow1), eq(r, intRow2)), "false");
    // It is not known whether the constants 1 + 1 and 2 are different.
    // i = ARRAY[1 + 1] AND i = ARRAY[2]
    final RelDataType intArrayType = tArray(tInt());
    final RexNode i = input(intArrayType, 0);
    checkSimplifyUnchanged(
        and(eq(i, array(intArrayType, plus(literal(1), literal(1)))),
            eq(i, array(intArrayType, literal(2)))));

    // The condition of the first WHEN can be TRUE when the condition of the
    // second WHEN is TRUE, so it must stay.
    // CASE WHEN x = -0E0 THEN FALSE WHEN x = 0E0 THEN TRUE ELSE FALSE END
    final RexNode x = input(tDouble(), 0);
    checkSimplify(
        case_(eq(x, negZero), falseLiteral, eq(x, zero), trueLiteral,
            falseLiteral),
        "AND(=($0, 0.0E0), <>($0, -0.0E0))");
    // CASE WHEN x = 1E0 THEN FALSE WHEN x = 2E0 THEN TRUE ELSE FALSE END
    checkSimplify(
        case_(eq(x, one), falseLiteral, eq(x, two), trueLiteral, falseLiteral),
        "=($0, 2.0E0)");
    // An INTEGER 1 and a BIGINT 1 are different RexNodes with the same value.
    // CASE WHEN y = 1 THEN FALSE WHEN y = CAST(1 AS BIGINT) THEN TRUE
    //   ELSE FALSE END
    final RexNode y = input(tBigInt(), 0);
    final RexNode bigintOne = literal(BigDecimal.ONE, tBigInt());
    checkSimplifyFilter(
        case_(eq(y, literal(1)), falseLiteral, eq(y, bigintOne), trueLiteral,
            falseLiteral),
        "false");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7194">[CALCITE-7194]
   * Simplify comparisons between function calls and literals to SEARCH</a>. */
  @Test void testSimplifyComparisonsOfCallsWithLiteralsToSearch() {
    RexNode v1 = input(tInt(), 1);
    RexNode v2 = input(tInt(), 2);
    RexNode plus = plus(v1, v2);
    checkSimplify(and(gt(plus, literal(100000)), lt(plus, literal(200000))),
        "SEARCH(+($1, $2), Sarg[(100000..200000)])");
    checkSimplify(or(eq(plus, literal(100000)), eq(plus, literal(200000))),
        "SEARCH(+($1, $2), Sarg[100000, 200000])");
    RexNode ndc = rexBuilder.makeCall(getNoDeterministicOperator(), v1, v2);
    checkSimplifyUnchanged(or(eq(ndc, literal(100000)), eq(ndc, literal(200000))));
    checkSimplifyUnchanged(and(gt(ndc, literal(100000)), lt(ndc, literal(200000))));
  }

  @Test void testSimplifySearchWithSinglePointSargToEquals() {
    Range<BigDecimal> r100 = Range.singleton(BigDecimal.valueOf(100));
    RangeSet<BigDecimal> rangeSet = ImmutableRangeSet.<BigDecimal>builder().add(r100).build();
    Sarg<BigDecimal> sarg = Sarg.of(RexUnknownAs.UNKNOWN, rangeSet);
    RexLiteral searchLiteral = rexBuilder.makeSearchArgumentLiteral(sarg, tInt());
    RexNode searchCall = rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, vInt(), searchLiteral);
    checkSimplify(searchCall, "=(?0.int0, 100)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7747">[CALCITE-7747]
   * RexSimplify.simplifySearch does not simplify SEARCH(literal, Sarg) when
   * pointCount >= 2</a>. */
  @Test void testSimplifySearchWithLiteralOperandAndMultiPointSargNotFolded() {
    final RangeSet<BigDecimal> rangeSet =
        ImmutableRangeSet.<BigDecimal>builder()
            .add(Range.singleton(BigDecimal.valueOf(1)))
            .add(Range.singleton(BigDecimal.valueOf(2)))
            .build();
    final Sarg<BigDecimal> sarg = Sarg.of(RexUnknownAs.UNKNOWN, rangeSet);
    final RexLiteral searchLiteral =
        rexBuilder.makeSearchArgumentLiteral(sarg, tInt());
    final RexNode literalOperand = literal(5);
    final RexNode searchCall =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, literalOperand, searchLiteral);
    // Expected (and true pre-Sarg, when this was OR(=(5,1), =(5,2))): folds to "false".
    // Actual: simplifySearch returns the SEARCH call unchanged.
    checkSimplify(searchCall, "false");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5759">[CALCITE-5759]
   * 'SEARCH(1, Sarg[IS NOT NULL])' should be simplified to 'TRUE'</a>. */
  @Test void testSimplifySearchWithSpecialSargIsNotNull() {
    // "SEARCH(1, Sarg[IS NOT NULL])" simplifies to "true"
    RexNode intLiteral =
        rexBuilder.makeLiteral(1, typeFactory.createSqlType(SqlTypeName.INTEGER));
    final RangeSet<Integer> setNone = ImmutableRangeSet.of();
    final RangeSet<Integer> setAll = setNone.complement();
    final Sarg<Integer> sarg =
        Sarg.of(RexUnknownAs.FALSE, setAll);
    RexNode rexNode =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, intLiteral,
            rexBuilder.makeSearchArgumentLiteral(sarg, intLiteral.getType()));
    checkSimplify(rexNode, "true");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5759">[CALCITE-5759]
   * 'SEARCH(1, Sarg[IS NOT NULL])' should be simplified to 'TRUE'</a>. */
  @Test void testSimplifySearchWithSpecialSargIsNull() {
    // "SEARCH(1, Sarg[IS NULL])" simplifies to "false"
    RexNode intLiteral =
        rexBuilder.makeLiteral(1, typeFactory.createSqlType(SqlTypeName.INTEGER));
    final RangeSet<Integer> setNone = ImmutableRangeSet.of();
    final Sarg<Integer> sarg =
        Sarg.of(RexUnknownAs.TRUE, setNone);
    RexNode rexNode =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, intLiteral,
            rexBuilder.makeSearchArgumentLiteral(sarg, intLiteral.getType()));
    checkSimplify(rexNode, "false");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5759">[CALCITE-5759]
   * 'SEARCH(1, Sarg[IS NOT NULL])' should be simplified to 'TRUE'</a>. */
  @Test void testSimplifySearchWithSpecialSargEqual() {
    // "SEARCH(1, Sarg[=])" simplifies to "true"
    RexNode intLiteral =
        rexBuilder.makeLiteral(1, typeFactory.createSqlType(SqlTypeName.INTEGER));
    final RangeSet<Integer> setNone = ImmutableRangeSet.of();
    final RangeSet<Integer> setAll = setNone.complement();
    final Sarg<Integer> sarg =
        Sarg.of(RexUnknownAs.UNKNOWN, setAll);
    RexNode rexNode =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, intLiteral,
            rexBuilder.makeSearchArgumentLiteral(sarg, intLiteral.getType()));
    checkSimplify(rexNode, "true");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5759">[CALCITE-5759]
   * 'SEARCH(1, Sarg[IS NOT NULL])' should be simplified to 'TRUE'</a>. */
  @Test void testSimplifySearchWithSpecialSargNotEqual() {
    // "SEARCH(1, Sarg[<>])" simplifies to "false"
    RexNode intLiteral =
        rexBuilder.makeLiteral(1, typeFactory.createSqlType(SqlTypeName.INTEGER));
    final RangeSet<Integer> setNone = ImmutableRangeSet.of();
    final Sarg<Integer> sarg =
        Sarg.of(RexUnknownAs.UNKNOWN, setNone);
    RexNode rexNode =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, intLiteral,
            rexBuilder.makeSearchArgumentLiteral(sarg, intLiteral.getType()));
    checkSimplify(rexNode, "false");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7635">[CALCITE-7635]
   * Simplification result of conjunction of comparisons depends on terms order</a>. */
  @Test void testSimplifyAndComparison() {
    List<RexNode> args =
        ImmutableList.of(lt(vInt(), literal(10)),
        gt(vInt(), literal(0)),
        lt(vInt(), literal(20)));
    for (List<RexNode> params : Collections2.permutations(args)) {
      checkSimplifyFilter(
          and(params),
          "SEARCH(?0.int0, Sarg[(0..10)])");
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-739">[CALCITE-739]
   * Extend RexUtil.pullFactors to recognize additional common factors</a>. */
  @Test void testSimplifyComparisonSymmetry() {
    final RexNode ref3 = rexBuilder.makeInputRef(tInt(), 3);
    final RexNode ref6 = rexBuilder.makeInputRef(tInt(), 6);
    final RexNode bool0 = rexBuilder.makeInputRef(tBool(), 0);

    // Contradiction detection: "$6 = $3 AND $3 != $6" is not satisfiable.
    checkSimplifyFilter(and(eq(ref6, ref3), ne(ref3, ref6)), "false");

    // Absorption law: "a AND (a OR b) => a" where "a" is written once as
    // "$6 = $3" and once as "$3 = $6". The result keeps the first form.
    checkSimplify(and(eq(ref6, ref3), or(eq(ref3, ref6), bool0)),
        "=($6, $3)");

    // Same, but with an order-sensitive operator: "a" is "$6 > $3",
    // written inside the OR as "$3 < $6".
    checkSimplify(and(gt(ref6, ref3), or(lt(ref3, ref6), bool0)),
        ">($6, $3)");
  }

  @Test void testSimplifyComparisonWithPredicates() {
    RelOptPredicateList relOptPredicateList =
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(lt(vInt(), literal(10)), gt(vInt(), literal(0))));
    checkSimplifyWithPredicates(lt(vInt(), literal(20)), relOptPredicateList,
        RexUnknownAs.UNKNOWN, "IS NOT NULL(?0.int0)");
    checkSimplifyWithPredicates(lt(vInt(), literal(20)), relOptPredicateList,
        RexUnknownAs.FALSE, "true");
    checkSimplifyWithPredicates(lt(vInt(), literal(20)), relOptPredicateList,
        RexUnknownAs.TRUE, "true");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7160">[CALCITE-7160]
   * Simplify AND/OR with DISTINCT predicates to SEARCH</a>. */
  @Test void testSimplifyAndIsDistinctFrom() {
    RexNode aRef = input(tInt(true), 0);
    RexLiteral l10 = literal(10);
    RexLiteral l20 = literal(20);
    RexLiteral l30 = literal(30);

    checkSimplify(and(isDistinctFrom(aRef, l10), isDistinctFrom(aRef, l20)),
        "SEARCH($0, Sarg[(-\u221e..10), (10..20), (20..+\u221e); NULL AS TRUE])");
    checkSimplify(and(isDistinctFrom(aRef, l10), isDistinctFrom(aRef, l20), ne(aRef, l30)),
        "SEARCH($0, Sarg[(-\u221e..10), (10..20), (20..30), (30..+\u221e)])");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7160">[CALCITE-7160]
   * Simplify AND/OR with DISTINCT predicates to SEARCH</a>. */
  @Test void testSimplifyAndIsNotDistinctFrom() {
    RexNode aRef = input(tInt(true), 0);
    RexLiteral l10 = literal(10);
    RexLiteral l20 = literal(20);
    RexLiteral l30 = literal(30);

    checkSimplify(and(isNotDistinctFrom(aRef, l10), isNotDistinctFrom(aRef, l20)), "false");
    checkSimplify(and(isNotDistinctFrom(aRef, l10), isNotDistinctFrom(aRef, l20), eq(aRef, l30)),
        "false");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8050">[CALCITE-8050]
   * RexSimplify.simplifyComparison leaves a comparison with a NULL literal
   * when an operand simplifies to NULL</a>. */
  @Test void testSimplifyComparisonWithOperandSimplifiedToNull() {
    final RexNode k = vInt();
    final RexNode y = vIntNotNull();
    // (CASE WHEN -1 >= 1 AND -1 <= k THEN 0 END) < y; the CASE simplifies to NULL
    final RexNode e =
        lt(case_(and(ge(literal(-1), literal(1)), le(literal(-1), k)), literal(0), nullInt), y);
    checkSimplify2(e, "null:BOOLEAN", "false");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4352">[CALCITE-4352]
   * OR simplification incorrectly loses term</a>. */
  @Test void testSimplifyAndIsNotNull() {
    final RexNode aRef = input(tInt(true), 0);
    final RexNode bRef = input(tInt(true), 1);
    // (0 < a and a < 10) and b is not null
    RexNode expr =
        and(
            and(lt(literal(0), aRef),
                lt(aRef, literal(10))),
            isNotNull(bRef));
    // [CALCITE-4352] causes "and b is not null" to disappear from the expanded
    // form.
    final String simplified = "AND(SEARCH($0, Sarg[(0..10)]), IS NOT NULL($1))";
    final String expanded = "AND(>($0, 0), <($0, 10), IS NOT NULL($1))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyAndIsNotNullWithEquality() {
    // "AND(IS NOT NULL(x), =(x, y)) => AND(IS NOT NULL(x), =(x, y)) (unknownAsFalse=false),
    // "=(x, y)" (unknownAsFalse=true)
    checkSimplify2(and(isNotNull(vInt(0)), eq(vInt(0), vInt(1))),
        "AND(IS NOT NULL(?0.int0), =(?0.int0, ?0.int1))",
        "=(?0.int0, ?0.int1)");

    // "AND(IS NOT NULL(x), =(x, y)) => "=(x, y)"
    checkSimplify(and(isNotNull(vIntNotNull(0)), eq(vIntNotNull(0), vInt(1))),
        "=(?0.notNullInt0, ?0.int1)");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5907">[CALCITE-5907]
   * RexSimplify replaces a comparison with a BOOLEAN literal by a non-BOOLEAN
   * operand</a>.
   */
  @Test void testSimplifyAndEqualityTrue() {
    // "=(x, true)" simplifies to "x" only if x is BOOLEAN;
    // otherwise the AND would get a non-BOOLEAN operand
    //
    // With paranoid mode on, a wrong simplification of these non-BOOLEAN
    // inputs fails inside RexSimplify.verify with an exception that hides
    // the result; turn it off so that checkSimplifyUnchanged prints the
    // simplified expression
    simplify = this.simplify.withParanoid(false);
    checkSimplifyUnchanged(
        and(eq(vVarchar(0), trueLiteral),
            eq(vVarchar(1), trueLiteral)));
    checkSimplifyUnchanged(
        and(eq(vInt(0), trueLiteral),
            eq(vInt(1), trueLiteral)));
    // same, with NOT NULL variables
    checkSimplifyUnchanged(
        and(eq(vVarcharNotNull(0), trueLiteral),
            eq(vVarcharNotNull(1), trueLiteral)));
    checkSimplifyUnchanged(
        and(eq(vIntNotNull(0), trueLiteral),
            eq(vIntNotNull(1), trueLiteral)));
    // literal on the left (swapped) form
    checkSimplifyUnchanged(eq(trueLiteral, vVarchar(0)));
    checkSimplifyUnchanged(
        and(eq(trueLiteral, vVarchar(0)),
            eq(trueLiteral, vVarchar(1))));
    checkSimplifyUnchanged(
        and(eq(falseLiteral, vVarchar(0)),
            eq(falseLiteral, vVarchar(1))));
    checkSimplifyUnchanged(
        and(ne(falseLiteral, vVarchar(0)),
            ne(falseLiteral, vVarchar(1))));
    // "=($0, true)" stays when $0 has type ANY, since its value need not be
    // BOOLEAN; ITEM on a MAP<VARCHAR, ANY> column, such as MongoDB's _MAP,
    // has type ANY
    final RexNode anyRef = input(typeFactory.createSqlType(SqlTypeName.ANY), 0);
    checkSimplifyUnchanged(
        and(eq(anyRef, trueLiteral), vBool(1)));
    simplify = simplify.withParanoid(true);

    // "=(x, true)" is simplified to "x" if x has BOOLEAN type
    checkSimplifyFilter(
        and(eq(vBool(0), trueLiteral),
            eq(vBool(1), trueLiteral)),
        "AND(?0.bool0, ?0.bool1)");
    // same, with NOT NULL variables
    checkSimplifyFilter(
        and(eq(vBoolNotNull(0), trueLiteral),
            eq(vBoolNotNull(1), trueLiteral)),
        "AND(?0.notNullBool0, ?0.notNullBool1)");
  }

  @Test void testSimplifyEqualityAndNotEqualityWithOverlapping() {
    final RexLiteral literal3 = literal(3);
    final RexLiteral literal5 = literal(5);
    final RexNode intExpr = vInt(0);
    final RelDataType intType = literal3.getType();

    // "AND(<>(?0.int0, 3), =(?0.int0, 5))" => "=(?0.int0, 5)"
    checkSimplify(and(ne(intExpr, literal3), eq(intExpr, literal5)), "=(?0.int0, 5)");
    // "AND(=(?0.int0, 5), <>(?0.int0, 3))" => "=(?0.int0, 5)"
    checkSimplify(and(eq(intExpr, literal5), ne(intExpr, literal3)), "=(?0.int0, 5)");
    // "AND(=(CAST(?0.int0):INTEGER NOT NULL, 5), <>(CAST(?0.int0):INTEGER NOT NULL, 3))"
    // =>
    // "=(CAST(?0.int0):INTEGER NOT NULL, 5)"
    checkSimplify(
        and(eq(rexBuilder.makeCast(intType, intExpr, true, false), literal5),
            ne(rexBuilder.makeCast(intType, intExpr, true, false), literal3)),
        "=(CAST(?0.int0):INTEGER NOT NULL, 5)");
    // "AND(<>(CAST(?0.int0):INTEGER NOT NULL, 3), =(CAST(?0.int0):INTEGER NOT NULL, 5))"
    // =>
    // "=(CAST(?0.int0):INTEGER NOT NULL, 5)"
    checkSimplify(
        and(ne(rexBuilder.makeCast(intType, intExpr, true, false), literal3),
                    eq(rexBuilder.makeCast(intType, intExpr, true, false), literal5)),
            "=(CAST(?0.int0):INTEGER NOT NULL, 5)");
    // "AND(<>(CAST(?0.int0):INTEGER NOT NULL, 3), =(?0.int0, 5))"
    // =>
    // "AND(<>(CAST(?0.int0):INTEGER NOT NULL, 3), =(?0.int0, 5))"
    checkSimplifyUnchanged(
        and(
            ne(
            rexBuilder.makeCast(intType, intExpr, true, false),
            literal3), eq(intExpr, literal5)));
  }

  @Test void testSimplifyAndIsNull() {
    final RexNode aRef = input(tInt(true), 0);
    final RexNode bRef = input(tInt(true), 1);
    // (0 < a and a < 10) and b is null
    RexNode expr =
        and(
            and(lt(literal(0), aRef),
                lt(aRef, literal(10))),
            isNull(bRef));
    // [CALCITE-4352] causes "and b is null" to disappear from the expanded
    // form.
    final String simplified = "AND(SEARCH($0, Sarg[(0..10)]), IS NULL($1))";
    final String expanded = "AND(>($0, 0), <($0, 10), IS NULL($1))";
    checkSimplify(expr, simplified)
        .expandedSearch(expanded);
  }

  @Test void testSimplifyItemRangeTerms() {
    RexNode item = item(input(tArray(tInt()), 3), literal(1));
    // paranoid validation doesn't support array types, disable it for a moment
    simplify = this.simplify.withParanoid(false);
    // (a=1 or a=2 or (arr[1]>4 and arr[1]<3 and a=3)) => a=1 or a=2
    checkSimplifyFilter(
        or(
            eq(vInt(), literal(1)),
            eq(vInt(), literal(2)),
            and(gt(item, literal(4)), lt(item, literal(3)),
                eq(vInt(), literal(3)))),
        "SEARCH(?0.int0, Sarg[1, 2])");
    simplify = simplify.withParanoid(true);
  }

  @Test void testSimplifyNotAnd() {
    final RexNode e =
        or(
            le(vBool(1), literal(true)),
            eq(literal(false),
                eq(literal(false), vBool(1))));
    checkSimplify(e, "OR(<=(?0.bool1, true), ?0.bool1)");
  }

  @Test void testSimplifyNeOrIsNullAndEq() {
    // (deptno <> 20 OR deptno IS NULL) AND deptno = 10
    //   ==>
    // deptno = 10
    final RexNode e =
        and(
            or(ne(vInt(), literal(20)),
                isNull(vInt())),
        eq(vInt(), literal(10)));
    checkSimplify(e, "=(?0.int0, 10)");
  }

  @Test void testSimplifyEqOrIsNullAndEq() {
    // (deptno = 20 OR deptno IS NULL) AND deptno = 10
    //   ==>
    // deptno <> deptno
    final RexNode e =
        and(
            or(eq(vInt(), literal(20)),
                isNull(vInt())),
        eq(vInt(), literal(10)));
    checkSimplify3(e, "<>(?0.int0, ?0.int0)", "false", "IS NULL(?0.int0)");
  }

  @Test void testSimplifyEqOrIsNullAndEqSame() {
    // (deptno = 10 OR deptno IS NULL) AND deptno = 10
    //   ==>
    // deptno = 10
    final RexNode e =
        and(
            or(eq(vInt(), literal(10)),
                isNull(vInt())),
        eq(vInt(), literal(10)));
    checkSimplify(e, "=(?0.int0, 10)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7019">[CALCITE-7019]
   * Simplify 'NULL IN (20, 10)' to 'NULL'</a>. */
  @Test void testSimplifyIn() {
    // NULL in (20, 10) ==> SEARCH(null:Integer, Sarg[10, 20])
    //   ==>
    // NULL
    checkSimplify3_(in(nullInt, literal(20), literal(10)),
        "null:BOOLEAN", "false", "true");

    // NULL in (NULL, 10) ==> NULL = NULL or NULL = 10
    //   ==>
    // NULL
    checkSimplify3_(in(nullInt, nullInt, literal(10)),
        "null:BOOLEAN", "false", "true");

    // 10 in (NULL, 10) ==> 10 = NULL or 10 = 10
    //   ==>
    // TRUE
    checkSimplify(in(literal(10), nullInt, literal(10)), "true");

    // 20 in (NULL, 10) ==> 20 = NULL or 20 = 10
    //   ==>
    // NULL
    checkSimplify3_(in(literal(20), nullInt, literal(10)),
        "null:BOOLEAN", "false", "true");

    // 10 in (NULL, NULL) ==> 10 = null
    //   ==>
    // NULL
    checkSimplify3_(in(literal(10), nullInt, nullInt),
        "null:BOOLEAN", "false", "true");
  }

  @Test void testSimplifyNotIn() {
    // NULL not in (20, 10) ==> not(SEARCH(null:Integer, Sarg[10, 20]))
    //   ==>
    // NULL
    checkSimplify3_(not(in(nullInt, literal(20), literal(10))),
        "null:BOOLEAN", "false", "true");

    // NULL not in (NULL, 10) ==> not(null = null or null = 10)
    //   ==>
    // NULL
    checkSimplify3_(not(in(nullInt, nullInt, literal(10))),
        "null:BOOLEAN", "false", "true");

    // 10 not in (NULL, 10) ==> not(10 = null or 10 = 10)
    //   ==>
    // FALSE
    checkSimplify(not(in(literal(10), nullInt, literal(10))), "false");

    // 20 not in (NULL, 10) ==> not(20 = null or 20 = 10)
    //   ==>
    // NULL
    checkSimplify3_(not(in(literal(20), nullInt, literal(10))),
        "null:BOOLEAN", "false", "true");

    // 10 not in (NULL, NULL) ==> not(10 = null)
    //   ==>
    // NULL
    checkSimplify3_(not(in(literal(10), nullInt, nullInt)),
        "null:BOOLEAN", "false", "true");
  }

  @Test void testSimplifyInAnd() {
    // deptno in (20, 10) and deptno = 10
    //   ==>
    // deptno = 10
    checkSimplify(
        and(
            in(vInt(), literal(20), literal(10)),
            eq(vInt(), literal(10))),
        "=(?0.int0, 10)");

    // deptno in (20, 10) and deptno = 30
    //   ==>
    // false
    checkSimplify3(
        and(
        in(vInt(), literal(20), literal(10)),
        eq(vInt(), literal(30))),
        "<>(?0.int0, ?0.int0)",
        "false",
        "IS NULL(?0.int0)");
  }

  @Test void testSimplifyInOr() {
    // deptno > 0 or deptno in (20, 10)
    //   ==>
    // deptno > 0
    checkSimplify(
        or(
            gt(vInt(), literal(0)),
            in(vInt(), literal(20), literal(10))),
        ">(?0.int0, 0)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5798">[CALCITE-5798]
   * Improve simplification of '(x < y) IS NOT TRUE' and '(x < y) IS TRUE'
   * when x and y are not nullable</a>. */
  @Test void testSimplifyWithIsNotNullPredicate() {
    final RexNode xRef = input(tInt(true), 0);
    final RexNode yRef = input(tInt(true), 1);
    RelOptPredicateList relOptPredicateList =
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(isNotNull(xRef), isNotNull(yRef)));

    // "(x < y) IS TRUE" (if x and y are both not nullable) => "x < y"
    checkSimplifyWithPredicates(
        isTrue(lt(xRef, yRef)),
        relOptPredicateList,
        RexUnknownAs.UNKNOWN,
        "<($0, $1)");

    // "(x < y) IS NOT TRUE" (if x and y are both not nullable) => "x >= y"
    checkSimplifyFilter(
        isNotTrue(lt(xRef, yRef)),
        relOptPredicateList,
        ">=($0, $1)");

    // "(x < 1) IS TRUE" (if x is not nullable) => "x < 1"
    checkSimplifyWithPredicates(
        isTrue(lt(xRef, literal(1))),
        relOptPredicateList,
        RexUnknownAs.UNKNOWN,
        "<($0, 1)");

    // "(x < 1) IS NOT TRUE" (if x is not nullable) => "x >= 1"
    checkSimplifyFilter(
        isNotTrue(lt(xRef, literal(1))),
        relOptPredicateList,
        ">=($0, 1)");

    // "(1 < x) IS TRUE" (if x is not nullable) => "1 < x"
    checkSimplifyWithPredicates(
        isTrue(lt(literal(1), xRef)),
        relOptPredicateList,
        RexUnknownAs.UNKNOWN,
        "<(1, $0)");

    // "(1 < x) IS NOT TRUE" (if x is not nullable) => "1 >= x"
    checkSimplifyFilter(
        isNotTrue(lt(literal(1), xRef)),
        relOptPredicateList,
        ">=(1, $0)");
  }

  /** Test strategies for {@code SargCollector.canMerge(Sarg, RexUnknownAs)}. */
  @Test void testSargMerge() {
    checkSimplify3(
        or(ne(vInt(), literal(1)),
            eq(vInt(), literal(1))),
        "OR(IS NOT NULL(?0.int0), null)",
        "IS NOT NULL(?0.int0)",
        "true");
    checkSimplify3(
        and(gt(vInt(), literal(5)),
            lt(vInt(), literal(3))),
        "<>(?0.int0, ?0.int0)",
        "false",
        "IS NULL(?0.int0)");
    checkSimplify(
        or(falseLiteral,
            isNull(vInt())),
        "IS NULL(?0.int0)");
    checkSimplify(
        and(trueLiteral,
            isNotNull(vInt())),
        "IS NOT NULL(?0.int0)");
  }

  @Test void testSimplifyUnknown() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType).nullable(true)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);

    checkSimplify2(
        and(eq(aRef, literal(1)),
            nullInt),
        "AND(=(?0.a, 1), null:INTEGER)",
        "false");
    checkSimplify3(
        and(trueLiteral,
            nullBool),
        "null:BOOLEAN",
        "false",
        "true");
    checkSimplify(
        and(falseLiteral,
            nullBool),
        "false");

    checkSimplify3(
        and(nullBool,
            eq(aRef, literal(1))),
        "AND(null, =(?0.a, 1))",
        "false",
        "=(?0.a, 1)");

    checkSimplify3(
        or(eq(aRef, literal(1)),
            nullBool),
        "OR(=(?0.a, 1), null)",
        "=(?0.a, 1)",
        "true");
    checkSimplify(
        or(trueLiteral,
            nullBool),
        "true");
    checkSimplify3(
        or(falseLiteral,
            nullBool),
        "null:BOOLEAN",
        "false",
        "true");
  }

  @Test void testSimplifyAnd3() {
    // in the case of 3-valued logic, the result must be unknown if a is unknown
    checkSimplify2(
        and(vBool(), not(vBool())),
        "AND(null, IS NULL(?0.bool0))",
        "false");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2840">[CALCITE-2840]
   * Simplification should use more specific UnknownAs modes during simplification</a>. */
  @Test void testNestedAndSimplification() {
    // to have the correct mode for the AND at the bottom,
    // both the OR and AND parent should retain the UnknownAs mode
    checkSimplify(
        and(
            eq(vInt(2), literal(2)),
            or(
                eq(vInt(3), literal(3)),
                and(
                    ge(vInt(), literal(1)),
                    le(vInt(), literal(1))))),
        "AND(=(?0.int2, 2), OR(=(?0.int3, 3), =(?0.int0, 1)))");
  }

  @Test void fieldAccessEqualsHashCode() {
    assertThat("vBool() instances should be equal", vBool(), is(vBool()));
    assertThat("vBool().hashCode()", vBool().hashCode(),
        is(vBool().hashCode()));
    assertNotSame(vBool(), vBool(), "vBool() is expected to produce new RexFieldAccess");
    assertNotEquals(vBool(0), vBool(1), "vBool(0) != vBool(1)");
  }

  @Test void testSimplifyDynamicParam() {
    checkSimplify(or(vBool(), vBool()), "?0.bool0");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-1289">[CALCITE-1289]
   * RexUtil.simplifyCase() should account for nullability</a>. */
  @Test void testSimplifyCaseNotNullableBoolean() {
    RexNode condition = eq(vVarchar(), literal("S"));
    RexCall caseNode = (RexCall) case_(condition, trueLiteral, falseLiteral);

    final RexCall result = (RexCall) simplify.simplifyUnknownAs(caseNode, RexUnknownAs.UNKNOWN);
    assertThat("The case should be nonNullable",
        caseNode.getType().isNullable(), is(false));
    assertThat("Expected a nonNullable type",
        result.getType().isNullable(), is(false));
    assertThat(result.getType().getSqlTypeName(), is(SqlTypeName.BOOLEAN));
    assertThat(result.getOperator(), is(SqlStdOperatorTable.IS_TRUE));
    assertThat(result.getOperands().get(0), is(condition));
  }

  @Test void testSimplifyCaseNullableBoolean() {
    RexNode condition = eq(input(tVarchar(), 0), literal("S"));
    RexNode caseNode = case_(condition, trueLiteral, falseLiteral);

    RexCall result =
        (RexCall) simplify.simplifyUnknownAs(caseNode, RexUnknownAs.UNKNOWN);
    assertThat(result.getType().isNullable(), is(false));
    assertThat(result.getType().getSqlTypeName(), is(SqlTypeName.BOOLEAN));
    assertThat(result, is(condition));
  }

  @Test void testSimplifyRecurseIntoArithmetics() {
    checkSimplify(
        plus(literal(1),
            case_(
                falseLiteral, literal(1),
                trueLiteral, literal(2),
                literal(3))),
        "+(1, 2)");
  }

  @Test void testSimplifyCaseBranchesCollapse() {
    // case when x is true then 1 when x is not true then 1 else 2 end
    // => case when x is true or x is not true then 1 else 2 end
    checkSimplify(
        case_(
            isTrue(vBool()), literal(1),
            isNotTrue(vBool()), literal(1),
            literal(2)),
        "1");
  }

  @Test void testSimplifyCaseBranchesCollapse2() {
    // case when x is true then 1 when true then 1 else 2 end
    // => 1
    checkSimplify(
        case_(
            isTrue(vBool()), literal(1),
            trueLiteral, literal(1),
            literal(2)),
        "1");
  }

  @Test void testSimplifyCaseNullableVarChar() {
    RexNode condition = eq(input(tVarchar(), 0), literal("S"));
    RexNode caseNode = case_(condition, literal("A"), literal("B"));

    RexCall result =
        (RexCall) simplify.simplifyUnknownAs(caseNode, RexUnknownAs.UNKNOWN);
    assertThat(result.getType().isNullable(), is(false));
    assertThat(result.getType().getSqlTypeName(), is(SqlTypeName.CHAR));
    assertThat(result, is(caseNode));
  }

  @Test void testSimplifyCaseCasting() {
    RexNode caseNode = case_(eq(vIntNotNull(), literal(3)), nullBool, falseLiteral);

    checkSimplify3(caseNode, "AND(=(?0.notNullInt0, 3), null)",
        "false",
        "=(?0.notNullInt0, 3)");
  }

  @Test void testSimplifyCaseAndNotSimplificationIsInAction() {
    RexNode caseNode =
        case_(eq(vIntNotNull(), literal(0)), falseLiteral,
            eq(vIntNotNull(), literal(1)), trueLiteral,
            falseLiteral);
    checkSimplify(caseNode, "=(?0.notNullInt0, 1)");
  }

  @Test void testSimplifyCaseBranchRemovalStrengthensType() {
    RexNode caseNode =
        case_(falseLiteral, nullBool, eq(div(vInt(), literal(2)), literal(3)), trueLiteral,
            falseLiteral);
    assertThat("Expected to have a nullable type for " + caseNode + ".",
        caseNode.getType().isNullable(), is(true));
    RexNode res = simplify.simplify(caseNode);
    assertThat("Expected to have a nonNullable type for " + res + ".",
        res.getType().isNullable(), is(false));
  }

  @Test void testSimplifyCaseCompaction() {
    RexNode caseNode = case_(vBool(0), vInt(0), vBool(1), vInt(0), vInt(1));
    checkSimplify(caseNode, "CASE(OR(?0.bool0, ?0.bool1), ?0.int0, ?0.int1)");
  }

  @Test void testSimplifyCaseCompaction2() {
    RexNode caseNode = case_(vBool(0), vInt(0), vBool(1), vInt(1), vInt(1));
    checkSimplify(caseNode, "CASE(?0.bool0, ?0.int0, ?0.int1)");
  }

  @Test void testSimplifyCaseCompactionDiv() {
    // FIXME: RexInterpreter currently evaluates children beforehand.
    RexNode caseNode =
        case_(vBool(0), vInt(0),
            eq(div(literal(3), vIntNotNull()), literal(11)), vInt(0),
            vInt(1));
    // expectation here is that the 2 branches are not merged.
    checkSimplifyUnchanged(caseNode);
  }

  /** Tests a CASE value branch that contains division. */
  @Test void testSimplifyCaseDiv1() {
    // FIXME: RexInterpreter currently evaluates children beforehand.
    RexNode caseNode =
        case_(ne(vIntNotNull(), literal(0)),
            eq(div(literal(3), vIntNotNull()), literal(11)),
            falseLiteral);
    checkSimplifyUnchanged(caseNode);
  }

  /** Tests a CASE condition that contains division. */
  @Test void testSimplifyCaseDiv2() {
    // FIXME: RexInterpreter currently evaluates children beforehand.
    RexNode caseNode =
        case_(eq(vIntNotNull(), literal(0)), trueLiteral,
            gt(div(literal(3), vIntNotNull()), literal(1)), trueLiteral,
            falseLiteral);
    checkSimplifyUnchanged(caseNode);
  }

  @Test void testSimplifyCaseFirstBranchIsSafe() {
    RexNode caseNode =
        case_(gt(div(vIntNotNull(), literal(1)), literal(1)), falseLiteral,
            trueLiteral);
    checkSimplify(caseNode, "<=(?0.notNullInt0, 1)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7032">[CALCITE-7032]
   * Simplify 'NULL > ALL (ARRAY[1,2,NULL])' to 'NULL'</a>. */
  @Test void testSimplifyDivideSafe() {
    // null + (a/0)/4   ==>   null + (a/0)/4
    // a/0 throws an exception so it may not be simplified
    RexNode divideNode0 = plus(nullInt, div(div(vIntNotNull(), literal(0)), literal(4)));
    checkSimplifyUnchanged(divideNode0);
    // null + a/4    ==>    null
    RexNode divideNode1 = plus(nullInt, div(vIntNotNull(), literal(4)));
    checkSimplify(divideNode1, "null:INTEGER");
    // null + a/null    ==>    null
    RexNode divideNode2 = plus(nullInt, div(vIntNotNull(), nullInt));
    checkSimplify(divideNode2, "null:INTEGER");
    // null + null/0    ==>    null
    // The SQL standard gives NULL a higher priority than division by 0.
    // This is the same behavior as PostgreSQL, Oracle, SQLite, MariaDB, and MySQL.
    RexNode divideNode3 = plus(nullInt, div(nullInt, literal(0)));
    checkSimplify(divideNode3, "null:INTEGER");
    // null + a/0   ==>   null + a/0
    RexNode divideNode4 = plus(nullInt, div(vIntNotNull(), literal(0)));
    checkSimplifyUnchanged(divideNode4);
    // null + a/b    ==>    null + a/b
    // b might be 0 and throw an exception, so a/b cannot be simplified.
    // E.g., PostgreSQL throws a division-by-zero error for the following query:
    // SELECT NULL + (a/b) FROM (select 1 as a, 0 as b) t
    RexNode divideNode5 = plus(nullInt, div(vIntNotNull(), vIntNotNull()));
    checkSimplifyUnchanged(divideNode5);
    // (1/0) + (null/0)   ==>   (1/0) + null
    RexNode divideNode6 = plus(div(literal(1), literal(0)), div(nullInt, literal(0)));
    checkSimplify(divideNode6, "+(/(1, 0), null)");
    // null/(1/0)   ==>   null/(1/0)
    RexNode divideNode7 = div(nullInt, div(literal(1), literal(0)));
    checkSimplifyUnchanged(divideNode7);
    // (1/0)/null   ==>   (1/0)/null
    RexNode divideNode8 = div(div(literal(1), literal(0)), nullInt);
    checkSimplifyUnchanged(divideNode8);
  }

  /** Test cases for IS NULL(x/y).
   * See <a href="https://issues.apache.org/jira/browse/CALCITE-7145">[CALCITE-7145]
   * RexSimplify should not simplify IS NULL(10/0)</a>. */
  @Test void testSimplifyIsNullDivide() {
    RelDataType intType = tInt(false);

    checkSimplifyUnchanged(isNull(div(vIntNotNull(), literal(0))));
    checkSimplifyUnchanged(isNull(div(vIntNotNull(), cast(literal(0), intType))));
    checkSimplify(isNull(div(vIntNotNull(), cast(literal(2), intType))), "false");

    checkSimplifyUnchanged(isNull(div(cast(literal(2), intType), vIntNotNull())));
    checkSimplifyUnchanged(isNull(div(vIntNotNull(), vIntNotNull())));

    checkSimplifyUnchanged(isNotNull(div(vIntNotNull(), literal(0))));
    checkSimplifyUnchanged(isNotNull(div(vIntNotNull(), cast(literal(0), intType))));
    checkSimplify(isNotNull(div(vIntNotNull(), cast(literal(2), intType))), "true");

    checkSimplifyUnchanged(isNotNull(div(cast(literal(2), intType), vIntNotNull())));
    checkSimplifyUnchanged(isNotNull(div(vIntNotNull(), vIntNotNull())));

    checkSimplifyUnchanged(isNull(div(vDecimalNotNull(), literal(0))));
    checkSimplify(
        isNull(div(vDecimalNotNull(), cast(literal(BigDecimal.valueOf(2.5)), intType))),
        "false");

    checkSimplifyUnchanged(isNotNull(div(vDecimalNotNull(), literal(0))));
    checkSimplify(
        isNotNull(div(vDecimalNotNull(), cast(literal(BigDecimal.valueOf(2.5)), intType))),
        "true");

    checkSimplify(isNull(cast(div(vIntNotNull(), literal(0)), tBigInt())),
        "IS NULL(/(?0.notNullInt0, 0))");
    checkSimplify(isNotNull(cast(div(vIntNotNull(), literal(0)), tBigInt())),
        "IS NOT NULL(/(?0.notNullInt0, 0))");
  }

  /**
   * Test cases for <a href="https://issues.apache.org/jira/browse/CALCITE-7295">[CALCITE-7295]
   * RexSimplify should simplify a division with a NULL argument</a>.
   */
  @Test void testSimplifyIsNullDivideWithNullArgument() {
    checkSimplify(isNull(div(nullInt, literal(0))), "true");
    checkSimplify(isNull(div(literal(0), nullInt)), "true");

    checkSimplify(isNotNull(div(nullInt, literal(0))), "false");
    checkSimplify(isNotNull(div(literal(0), nullInt)), "false");

    checkSimplify(isNull(div(nullDecimal, literal(BigDecimal.ZERO))), "true");
    checkSimplify(isNotNull(div(nullDecimal, literal(BigDecimal.ZERO))), "false");

    // do not simplify if one of the operands may throw an exception
    checkSimplifyUnchanged(div(nullInt, cast(vVarchar(), tInt(false))));
    checkSimplifyUnchanged(div(cast(vVarchar(), tInt(false)), nullInt));
  }

  /**
   * Test cases for <a href="https://issues.apache.org/jira/browse/CALCITE-7758">[CALCITE-7758]
   * RexSimplify does not absorb redundant IS NOT NULL on non-input-ref sub-expressions
   * in AND simplification</a>.
   */
  @Test void testSimplifyIsNotNullAndStrongExpression() {
    // "unsafe" cast: (CAST(a) + 1) < 10 AND IS_NOT_NULL(CAST(a)) ==> (CAST(a) + 1) < 10
    checkSimplifyFilter(
        and(
            lt(plus(cast(vVarchar(), tDouble(true)), literal(1)), literal(10)),
            isNotNull(cast(vVarchar(), tDouble(true)))),
        "<(+(CAST(?0.varchar0):DOUBLE, 1), 10)");

    // safe cast: (CAST(a) + 1) < 10 AND IS_NOT_NULL(CAST(a)) ==> (CAST(a) + 1) < 10
    checkSimplifyFilter(
        and(
            lt(plus(cast(vInt(), tDouble(true)), literal(1)), literal(10)),
            isNotNull(cast(vInt(), tDouble(true)))),
        "<(+(CAST(?0.int0):DOUBLE, 1), 10)");

    // op that can return NULL on non-NULL args:
    // IS_NOT_NULL(REGEXP_SUBSTR(myField, '[xw]yz')) AND REGEXP_SUBSTR(myField, '[xw]yz') = 'xyz'
    // ==> REGEXP_SUBSTR(myField, '[xw]yz') = 'xyz'
    checkSimplifyFilter(
        and(
            isNotNull(
                rexBuilder.makeCall(
                SqlLibraryOperators.REGEXP_SUBSTR, vVarchar(), literal("[xw]yz"))),
            eq(
                rexBuilder.makeCall(
                    SqlLibraryOperators.REGEXP_SUBSTR, vVarchar(), literal("[xw]yz")),
                literal("xyz"))),
        "=(REGEXP_SUBSTR(?0.varchar0, '[xw]yz'), 'xyz')");
  }

  /**
   * Test cases for <a href="https://issues.apache.org/jira/browse/CALCITE-7722">[CALCITE-7722]
   * RexSimplify IS [NOT] NULL on a safe operator with Strong policy ANY and unsafe operands
   * can be further simplified</a>.
   */
  @Test void testSimplifyIsNotNullDistributesAcrossStrongOpWithLossyCast() {
    // "(CAST(?0.varchar0):INTEGER + 1) IS NOT NULL" ==> "IS NOT NULL(CAST(?0.varchar0):INTEGER)"
    // The outer PLUS is strong AND shallow-safe; distribution keeps the
    // non-lossless CAST inside the rewrapped IS NOT NULL
    checkSimplify(
        isNotNull(plus(cast(vVarchar(), tInt(true)), literal(1))),
        "IS NOT NULL(CAST(?0.varchar0):INTEGER)");

    // Symmetric IS NULL peel:
    // "(CAST(?0.varchar0):INTEGER + 1) IS NULL" ==> "IS NULL(CAST(?0.varchar0):INTEGER)"
    checkSimplify(
        isNull(plus(cast(vVarchar(), tInt(true)), literal(1))),
        "IS NULL(CAST(?0.varchar0):INTEGER)");

    // Confirm this is consistent with same expression without CAST
    checkSimplify(isNotNull(plus(vInt(), literal(1))), "IS NOT NULL(?0.int0)");
    checkSimplify(isNull(plus(vInt(), literal(1))), "IS NULL(?0.int0)");

    // MULTIPLY is also strong + shallow-safe
    checkSimplify(
        isNotNull(mul(cast(vVarchar(), tInt(true)), literal(2))),
        "IS NOT NULL(CAST(?0.varchar0):INTEGER)");
    checkSimplify(
        isNull(mul(cast(vVarchar(), tInt(true)), literal(2))),
        "IS NULL(CAST(?0.varchar0):INTEGER)");
    checkSimplify(isNotNull(mul(vInt(), literal(2))), "IS NOT NULL(?0.int0)");
    checkSimplify(isNull(mul(vInt(), literal(2))), "IS NULL(?0.int0)");

    // PLUS of two non-lossless CAST
    checkSimplify(
        isNotNull(
            plus(
                cast(vVarchar(0), tInt(true)),
                cast(vVarchar(1), tInt(true)))),
        "AND(IS NOT NULL(CAST(?0.varchar0):INTEGER), IS NOT NULL(CAST(?0.varchar1):INTEGER))");
    checkSimplify(
        isNull(
            plus(
                cast(vVarchar(0), tInt(true)),
                cast(vVarchar(1), tInt(true)))),
        "OR(IS NULL(CAST(?0.varchar0):INTEGER), IS NULL(CAST(?0.varchar1):INTEGER))");

    // Nested PLUS:
    // "((CAST(?0.varchar0):INTEGER + 1) + 2) IS NOT NULL"
    //   ==> "IS NOT NULL(CAST(?0.varchar0):INTEGER)"
    checkSimplify(
        isNotNull(
            plus(plus(cast(vVarchar(), tInt(true)), literal(1)), literal(2))),
        "IS NOT NULL(CAST(?0.varchar0):INTEGER)");

    // Operators with checked arithmetic: they cannot be peeled because they are not "safe"
    // (they will throw at runtime in case of overflow)
    checkSimplifyUnchanged(
        isNotNull(checkedPlus(cast(vVarchar(), tInt(true)), literal(1))));
    checkSimplifyUnchanged(
        isNull(checkedPlus(cast(vVarchar(), tInt(true)), literal(1))));
    checkSimplifyUnchanged(
        isNotNull(checkedMul(cast(vVarchar(), tInt(true)), literal(2))));
    checkSimplifyUnchanged(
        isNull(checkedMul(cast(vVarchar(), tInt(true)), literal(2))));

    // Arithmetic on DATE
    checkSimplify(
        isNotNull(sub(vDate(), cast(vVarchar(), tDate(true)))),
        "AND(IS NOT NULL(?0.date0), IS NOT NULL(CAST(?0.varchar0):DATE))");

    // The outer PLUS is shallow-safe, but the div(1, 0) is not, so no further simplification occurs
    checkSimplify(
        isNotNull(plus(div(literal(1), literal(0)), vIntNotNull())),
        "IS NOT NULL(/(1, 0))");
    checkSimplify(
        isNull(plus(div(literal(1), literal(0)), vIntNotNull())),
        "IS NULL(/(1, 0))");

    // The outer PLUS / MULT is shallow-safe, but the CAST is not (non-lossless),
    // so no further simplification occurs
    checkSimplify(isNull(plus(cast(vVarchar(), tInt(false)), literal(2))),
        "IS NULL(CAST(?0.varchar0):INTEGER NOT NULL)");
    checkSimplify(isNull(mul(cast(vVarchar(), tInt(false)), literal(2))),
        "IS NULL(CAST(?0.varchar0):INTEGER NOT NULL)");
    checkSimplify(isNotNull(plus(cast(vVarchar(), tInt(false)), literal(2))),
        "IS NOT NULL(CAST(?0.varchar0):INTEGER NOT NULL)");
    checkSimplify(isNotNull(mul(cast(vVarchar(), tInt(false)), literal(2))),
        "IS NOT NULL(CAST(?0.varchar0):INTEGER NOT NULL)");

    // The outer PLUS / MULT is shallow-safe, and the CAST is safe too (lossless CAST),
    // so fully simplified
    checkSimplify(isNull(plus(cast(vSmallInt(), tInt(false)), literal(2))),
        "false");
    checkSimplify(isNull(mul(cast(vSmallInt(), tInt(false)), literal(2))),
        "false");
    checkSimplify(isNotNull(plus(cast(vSmallInt(), tInt(false)), literal(2))),
        "true");
    checkSimplify(isNotNull(mul(cast(vSmallInt(), tInt(false)), literal(2))),
        "true");

    // IS NOT NULL(x/0) itself is not peeled, because DIVIDE with a literal-zero divisor is not safe
    checkSimplifyUnchanged(isNotNull(div(vIntNotNull(), literal(0))));
    checkSimplifyUnchanged(isNull(div(vIntNotNull(), literal(0))));
    checkSimplifyUnchanged(isNull(div(cast(vIntNotNull(), tBigInt()), literal(0))));

    // IS NULL(CAST(10/0 AS BIGINT)) stays as IS NULL(10/0) after the lossless-CAST strip;
    // the DIVIDE is not safe, so no further distribution occurs
    checkSimplify(isNull(cast(div(vIntNotNull(), literal(0)), tBigInt())),
        "IS NULL(/(?0.notNullInt0, 0))");

    // A bit more complex AND expression:
    // AND(
    // CAST(?0.varchar0):INTEGER < 100,
    // IS NOT NULL(CAST(?0.varchar0):INTEGER + 1))
    // ===> CAST(?0.varchar0):INTEGER < 100
    checkSimplifyFilter(
        and(
            lt(cast(vVarchar(), tInt(true)), literal(100)),
            isNotNull(plus(cast(vVarchar(), tInt(true)), literal(1)))),
        "<(CAST(?0.varchar0):INTEGER, 100)");
  }

  @Disabled("[CALCITE-7746] Review operation safety on arithmetic on dates and intervals")
  @Test void testSimplifyIsNotNullDistributesAcrossStrongOpWithIntervals() {
    // Arithmetic on DATE and INTERVAL should be considered "unsafe" (since
    // it can throw at runtime), so simplification should not be applied
    checkSimplifyUnchanged(
        isNotNull(plus(cast(vVarchar(), tDate(true)), interval(10, TimeUnit.DAY))));
    checkSimplifyUnchanged(
        isNull(plus(cast(vVarchar(), tDate(true)), interval(1, TimeUnit.MONTH))));
    checkSimplifyUnchanged(
        isNull(
            plus(
                plus(cast(vVarchar(), tDate(true)), interval(1, TimeUnit.MONTH)),
                interval(10, TimeUnit.DAY))));
    checkSimplifyUnchanged(
        and(
            isNotNull(plus(cast(vVarchar(), tDate(true)), interval(5, TimeUnit.MONTH))),
            isNotNull(
                plus(
                    plus(cast(vVarchar(), tDate(true)), interval(1, TimeUnit.MONTH)),
                    interval(10, TimeUnit.DAY)))));
  }

  @Test void testPushNotIntoCase() {
    checkSimplify(
        not(
            case_(
                isTrue(vBool()), vBool(1),
                gt(div(vIntNotNull(), vInt(1)), literal(1)), vBool(2),
                vBool(3))),
        "CASE(?0.bool0, NOT(?0.bool1), >(/(?0.notNullInt0, ?0.int1), 1), NOT(?0.bool2), NOT(?0.bool3))");
  }

  @Test void testNotRecursion() {
    checkSimplify(
        not(coalesce(nullBool, trueLiteral)),
        "false");
  }

  @Test void testSimplifyAnd() {
    RelDataType booleanNotNullableType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.BOOLEAN), false);
    RelDataType booleanNullableType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.BOOLEAN), true);
    RexNode andCondition =
        and(rexBuilder.makeInputRef(booleanNotNullableType, 0),
            rexBuilder.makeInputRef(booleanNullableType, 1),
            rexBuilder.makeInputRef(booleanNotNullableType, 2));
    RexNode result =
        simplify.simplifyUnknownAs(andCondition, RexUnknownAs.UNKNOWN);
    assertThat(result.getType().isNullable(), is(true));
    assertThat(result.getType().getSqlTypeName(), is(SqlTypeName.BOOLEAN));
  }

  @Test void testSimplifyIsNotNull() {
    RelDataType intType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.INTEGER), false);
    RelDataType intNullableType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.INTEGER), true);
    final RexInputRef i0 = rexBuilder.makeInputRef(intNullableType, 0);
    final RexInputRef i1 = rexBuilder.makeInputRef(intNullableType, 1);
    final RexInputRef i2 = rexBuilder.makeInputRef(intType, 2);
    final RexInputRef i3 = rexBuilder.makeInputRef(intType, 3);
    final RexLiteral null_ = rexBuilder.makeNullLiteral(intType);
    checkSimplify(isNotNull(lt(i0, i1)),
        "AND(IS NOT NULL($0), IS NOT NULL($1))");
    checkSimplify(isNotNull(lt(i0, i2)), "IS NOT NULL($0)");
    checkSimplify(isNotNull(lt(i2, i3)), "true");
    checkSimplify(isNotNull(lt(i0, literal(1))), "IS NOT NULL($0)");
    checkSimplify(isNotNull(lt(i0, null_)), "false");
    // test simplify operand of case when expression
    checkSimplify(
        isNull(case_(falseLiteral, unaryPlus(i0), literal(-1))),
        "false");
    checkSimplify(
        isNull(case_(trueLiteral, unaryPlus(i0), literal(-1))),
        "IS NULL($0)");
    checkSimplify(
        isNotNull(case_(falseLiteral, unaryPlus(i0), literal(-1))),
        "true");
    checkSimplify(
        isNotNull(case_(trueLiteral, unaryPlus(i0), literal(-1))),
        "IS NOT NULL($0)");
    // test simplify operand of redundant cast
    checkSimplify(isNull(cast(i2, intType)), "false");
    checkSimplify(isNotNull(cast(i2, intType)), "true");
  }

  /**
   * Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4988">[CALCITE-4988]
   * ((A IS NOT NULL OR B) AND A IS NOT NULL) can't be simplify to (A IS NOT NULL)
   * When A is deterministic</a>. */
  @Test void testSimplifyIsNotNullWithDeterministic() {
    // "(A IS NOT NULL OR B) AND A IS NOT NULL" when A is deterministic
    // ==>
    // "A IS NOT NULL"
    SqlOperator dc = getDeterministicOperator();
    checkSimplify(
        and(or(isNotNull(rexBuilder.makeCall(dc)), gt(vInt(2), literal(2))),
            isNotNull(rexBuilder.makeCall(dc))),
        "IS NOT NULL(DC())");
  }

  @Test void testSimplifyIsNotNullWithDeterministic2() {
    // "(A IS NOT NULL AND B) OR A IS NULL" when A is deterministic
    // ==>
    // "A IS NULL OR B"
    SqlOperator dc = getDeterministicOperator();
    checkSimplify(
            or(and(isNotNull(rexBuilder.makeCall(dc)), gt(vInt(2), literal(2))),
                    isNull(rexBuilder.makeCall(dc))),
            "OR(IS NULL(DC()), >(?0.int2, 2))");
  }

  @Test void testSimplifyIsNotNullWithNoDeterministic() {
    // "(A IS NOT NULL OR B) AND A IS NOT NULL" when A is not deterministic
    // ==>
    // "(A IS NOT NULL OR B) AND A IS NOT NULL"
    SqlOperator ndc = getNoDeterministicOperator();
    checkSimplifyUnchanged(
        and(or(isNotNull(rexBuilder.makeCall(ndc)), gt(vInt(2), literal(2))),
            isNotNull(rexBuilder.makeCall(ndc))));
  }

  @Test void testSimplifyIsNotNullWithNoDeterministic2() {
    // "(A IS NOT NULL AND B) OR A IS NOT NULL" when A is not deterministic
    // ==>
    // "(A IS NOT NULL AND B) OR A IS NOT NULL"
    SqlOperator ndc = getNoDeterministicOperator();
    checkSimplifyUnchanged(
        or(and(isNotNull(rexBuilder.makeCall(ndc)), gt(vInt(2), literal(2))),
            isNotNull(rexBuilder.makeCall(ndc))));
  }

  private SqlOperator getDeterministicOperator() {
    return SqlBasicFunction.create("DC", ReturnTypes.BOOLEAN_FORCE_NULLABLE,
        OperandTypes.VARIADIC).withDeterministic(true);
  }

  private SqlOperator getNoDeterministicOperator() {
    return SqlBasicFunction.create("NDC", ReturnTypes.BOOLEAN_FORCE_NULLABLE,
        OperandTypes.VARIADIC).withDeterministic(false);
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2929">[CALCITE-2929]
   * Simplification of IS NULL checks are incorrectly assuming that CAST-s are possible</a>. */
  @Test void testSimplifyCastIsNull() {
    checkSimplifyUnchanged(isNull(cast(vVarchar(), tInt(true))));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2929">[CALCITE-2929]
   * Simplification of IS NULL checks are incorrectly assuming that CAST-s are possible</a>. */
  @Test void testSimplifyCastIsNull2() {
    checkSimplifyUnchanged(isNull(cast(vVarcharNotNull(), tInt(false))));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5769">[CALCITE-5769]
   * Optimizing 'CAST(e AS t) IS NOT NULL' to 'e IS NOT NULL'</a>. */
  @Test void testSimplifyCastIsNull3() {
    // "(cast A as bigint) IS NULL" when A is int and A is not null
    // ==>
    // "false"
    checkSimplify(isNull(cast(vIntNotNull(), tBigInt(false))), "false");
    // "(cast A as smallint) IS NULL" when A is int and A is not null
    // ==>
    // "(cast A as smallint) IS NULL"
    checkSimplifyUnchanged(isNull(cast(vIntNotNull(), tSmallInt(false))));
    // "(cast A as varbinary) IS NOT NULL" when A is varchar and A is not null
    // ==>
    // "(cast A as varbinary) IS NOT NULL"
    checkSimplifyUnchanged(isNotNull(cast(vVarcharNotNull(), tVarbinary(false))));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5769">[CALCITE-5769]
   * Optimizing 'CAST(e AS t) IS NOT NULL' to 'e IS NOT NULL'</a>. */
  @Test void testSimplifyCastIsNull4() {
    // "(cast A as bigint) IS NULL" when A is int and A is nullable
    // ==>
    // "A IS NULL"
    checkSimplify(isNull(cast(vInt(), tBigInt(true))), "IS NULL(?0.int0)");
    // "(cast A as smallint) IS NULL" when A is int and A is nullable
    // ==>
    // "(cast A as smallint) IS NULL"
    checkSimplifyUnchanged(isNull(cast(vInt(), tSmallInt(true))));
    // "(cast A as varbinary) IS NOT NULL" when A is varchar and A is nullable
    // ==>
    // "(cast A as varbinary) IS NOT NULL"
    checkSimplifyUnchanged(isNotNull(cast(vVarchar(), tVarbinary(true))));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5769">[CALCITE-5769]
   * Optimizing 'CAST(e AS t) IS NOT NULL' to 'e IS NOT NULL'</a>. */
  @Test void testSimplifyCastIsNotNull() {
    // "(cast A as bigint) IS NOT NULL" when A is int and A is not null
    // ==>
    // "true"
    checkSimplify(isNotNull(cast(vIntNotNull(), tBigInt(false))), "true");
    // "(cast A as smallint) IS NOT NULL" when A is int and A is not null
    // ==>
    // "(cast A as smallint) IS NOT NULL"
    checkSimplifyUnchanged(isNotNull(cast(vIntNotNull(), tSmallInt(false))));
    // "(cast A as varbinary) IS NOT NULL" when A is varchar and A is not null
    // ==>
    // "(cast A as varbinary) IS NOT NULL"
    checkSimplifyUnchanged(isNotNull(cast(vVarcharNotNull(), tVarbinary(false))));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5769">[CALCITE-5769]
   * Optimizing 'CAST(e AS t) IS NOT NULL' to 'e IS NOT NULL'</a>. */
  @Test void testSimplifyCastIsNotNull2() {
    // "(cast A as bigint) IS NOT NULL" when A is int and A is nullable
    // ==>
    // "A IS NOT NULL"
    checkSimplify(isNotNull(cast(vInt(), tBigInt(true))), "IS NOT NULL(?0.int0)");
    // "(cast A as smallint) IS NOT NULL" when A is int and A is nullable
    // ==>
    // "(cast A as smallint) IS NOT NULL"
    checkSimplifyUnchanged(isNotNull(cast(vInt(), tSmallInt(true))));
    // "(cast A as varbinary) IS NOT NULL" when A is varchar and A is nullable
    // ==>
    // "(cast A as varbinary) IS NOT NULL"
    checkSimplifyUnchanged(isNotNull(cast(vVarchar(), tVarbinary(true))));
  }

  @Test void checkSimplifyDynamicParam() {
    checkSimplify(isNotNull(lt(vInt(0), vInt(1))),
        "AND(IS NOT NULL(?0.int0), IS NOT NULL(?0.int1))");
    checkSimplify(isNotNull(lt(vInt(0), vIntNotNull(2))),
        "IS NOT NULL(?0.int0)");
    checkSimplify(isNotNull(lt(vIntNotNull(2), vIntNotNull(3))), "true");
    checkSimplify(isNotNull(lt(vInt(0), literal(BigDecimal.ONE))),
        "IS NOT NULL(?0.int0)");
    checkSimplify(isNotNull(lt(vInt(0), null_(tInt()))), "false");
  }

  @Test void testSimplifyCastLiteral() {
    final List<RexLiteral> literals = new ArrayList<>();
    literals.add(
        rexBuilder.makeExactLiteral(BigDecimal.ONE,
            typeFactory.createSqlType(SqlTypeName.INTEGER)));
    literals.add(
        rexBuilder.makeExactLiteral(BigDecimal.valueOf(2),
            typeFactory.createSqlType(SqlTypeName.BIGINT)));
    literals.add(
        rexBuilder.makeExactLiteral(BigDecimal.valueOf(3),
            typeFactory.createSqlType(SqlTypeName.SMALLINT)));
    literals.add(
        rexBuilder.makeExactLiteral(BigDecimal.valueOf(4),
            typeFactory.createSqlType(SqlTypeName.TINYINT)));
    literals.add(
        rexBuilder.makeExactLiteral(new BigDecimal("1234"),
            typeFactory.createSqlType(SqlTypeName.DECIMAL, 4, 0)));
    literals.add(
        rexBuilder.makeExactLiteral(new BigDecimal("123.45"),
            typeFactory.createSqlType(SqlTypeName.DECIMAL, 5, 2)));
    literals.add(
        rexBuilder.makeApproxLiteral(new BigDecimal("3.1415"),
            typeFactory.createSqlType(SqlTypeName.REAL)));
    literals.add(
        rexBuilder.makeApproxLiteral(BigDecimal.valueOf(Math.E),
            typeFactory.createSqlType(SqlTypeName.FLOAT)));
    literals.add(
        rexBuilder.makeApproxLiteral(BigDecimal.valueOf(Math.PI),
            typeFactory.createSqlType(SqlTypeName.DOUBLE)));
    literals.add(rexBuilder.makeLiteral(true));
    literals.add(rexBuilder.makeLiteral(false));
    literals.add(rexBuilder.makeLiteral("hello world"));
    literals.add(rexBuilder.makeLiteral("1969-07-20 12:34:56"));
    literals.add(rexBuilder.makeLiteral("1969-07-20"));
    literals.add(rexBuilder.makeLiteral("12:34:45"));
    literals.add(
        rexBuilder.makeLiteral(new ByteString(new byte[] {1, 2, -34, 0, -128}),
            typeFactory.createSqlType(SqlTypeName.BINARY, 5)));
    literals.add(rexBuilder.makeDateLiteral(new DateString(1974, 8, 9)));
    literals.add(rexBuilder.makeTimeLiteral(new TimeString(1, 23, 45), 0));
    literals.add(
        rexBuilder.makeTimestampLiteral(
            new TimestampString(1974, 8, 9, 1, 23, 45), 0));

    final Multimap<SqlTypeName, RexLiteral> map = LinkedHashMultimap.create();
    for (RexLiteral literal : literals) {
      map.put(literal.getTypeName(), literal);
    }

    final List<RelDataType> types = new ArrayList<>();
    types.add(typeFactory.createSqlType(SqlTypeName.INTEGER));
    types.add(typeFactory.createSqlType(SqlTypeName.BIGINT));
    types.add(typeFactory.createSqlType(SqlTypeName.SMALLINT));
    types.add(typeFactory.createSqlType(SqlTypeName.TINYINT));
    types.add(typeFactory.createSqlType(SqlTypeName.REAL));
    types.add(typeFactory.createSqlType(SqlTypeName.FLOAT));
    types.add(typeFactory.createSqlType(SqlTypeName.DOUBLE));
    types.add(typeFactory.createSqlType(SqlTypeName.BOOLEAN));
    types.add(typeFactory.createSqlType(SqlTypeName.VARCHAR, 10));
    types.add(typeFactory.createSqlType(SqlTypeName.CHAR, 5));
    types.add(typeFactory.createSqlType(SqlTypeName.VARBINARY, 60));
    types.add(typeFactory.createSqlType(SqlTypeName.BINARY, 3));
    types.add(typeFactory.createSqlType(SqlTypeName.TIMESTAMP));
    types.add(typeFactory.createSqlType(SqlTypeName.TIME));
    types.add(typeFactory.createSqlType(SqlTypeName.DATE));

    for (RelDataType fromType : types) {
      for (RelDataType toType : types) {
        if (SqlTypeAssignmentRule.instance()
            .canApplyFrom(toType.getSqlTypeName(), fromType.getSqlTypeName())) {
          for (RexLiteral literal : map.get(fromType.getSqlTypeName())) {
            final RexNode cast = rexBuilder.makeCast(toType, literal);
            if (cast instanceof RexLiteral) {
              assertThat(cast.getType(), is(toType));
              continue; // makeCast already simplified
            }
            final RexNode simplified =
                simplify.simplifyUnknownAs(cast, RexUnknownAs.UNKNOWN);
            boolean expectedSimplify =
                literal.getTypeName() != toType.getSqlTypeName()
                || (literal.getTypeName() == SqlTypeName.CHAR
                    && ((NlsString) literal.getValue()).getValue().length()
                        > toType.getPrecision())
                || (literal.getTypeName() == SqlTypeName.BINARY
                    && ((ByteString) literal.getValue()).length()
                        > toType.getPrecision());
            boolean couldSimplify = !cast.equals(simplified);
            final String reason = (expectedSimplify
                ? "expected to simplify, but could not: "
                : "simplified, but did not expect to: ")
                + cast + " --> " + simplified;
            assertThat(reason, couldSimplify, is(expectedSimplify));
          }
        }
      }
    }
  }

  @Test void testCastLiteral() {
    assertNode("cast(literal int not null)",
        "42:INTEGER NOT NULL", cast(literal(42), tInt()));
    assertNode("cast(literal int)",
        "42:INTEGER NOT NULL", cast(literal(42), nullable(tInt())));

    assertNode("abstractCast(literal int not null)",
        "CAST(42):INTEGER NOT NULL", abstractCast(literal(42), tInt()));
    assertNode("abstractCast(literal int)",
        "CAST(42):INTEGER", abstractCast(literal(42), nullable(tInt())));
  }

  @Test void testSimplifyCastLiteral2() {
    final RexLiteral literalAbc = rexBuilder.makeLiteral("abc");
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType varcharType =
        typeFactory.createSqlType(SqlTypeName.VARCHAR, 10);
    final RelDataType booleanType =
        typeFactory.createSqlType(SqlTypeName.BOOLEAN);
    final RelDataType dateType = typeFactory.createSqlType(SqlTypeName.DATE);
    final RelDataType timestampType =
        typeFactory.createSqlType(SqlTypeName.TIMESTAMP);
    checkSimplifyUnchanged(cast(literalAbc, intType));
    checkSimplifyUnchanged(cast(literal(1), intType));
    checkSimplifyUnchanged(cast(literalAbc, varcharType));
    checkSimplify(cast(literal(1), varcharType), "'1':VARCHAR(10)");
    checkSimplifyUnchanged(cast(literalAbc, booleanType));
    checkSimplify(cast(literal(1), booleanType),
        "true");
    checkSimplify(cast(literal(0), booleanType),
        "false");
    checkSimplifyUnchanged(cast(literalAbc, dateType));
    checkSimplify(cast(literal(1), dateType),
        "1970-01-02"); // different from Hive
    checkSimplifyUnchanged(cast(literalAbc, timestampType));
    checkSimplify(cast(literal(1), timestampType),
        "1970-01-01 00:00:00"); // different from Hive
  }

  @Test void testSimplifyCastLiteral3() {
    // Default TimeZone is "America/Los_Angeles" (DummyDataContext)
    final RexLiteral literalDate = rexBuilder.makeDateLiteral(new DateString("2011-07-20"));
    final RexLiteral literalTime = rexBuilder.makeTimeLiteral(new TimeString("12:34:56"), 0);
    final RexLiteral literalTimestamp =
        rexBuilder.makeTimestampLiteral(new TimestampString("2011-07-20 12:34:56"), 0);
    final RexLiteral literalTimeLTZ =
        rexBuilder.makeTimeWithLocalTimeZoneLiteral(new TimeString(1, 23, 45), 0);
    final RexLiteral timeLTZChar1 = rexBuilder.makeLiteral("12:34:45 America/Los_Angeles");
    final RexLiteral timeLTZChar2 = rexBuilder.makeLiteral("12:34:45 UTC");
    final RexLiteral timeLTZChar3 = rexBuilder.makeLiteral("12:34:45 GMT+01");
    final RexLiteral timestampLTZChar1 = rexBuilder.makeLiteral("2011-07-20 12:34:56 Asia/Tokyo");
    final RexLiteral timestampLTZChar2 = rexBuilder.makeLiteral("2011-07-20 12:34:56 GMT+01");
    final RexLiteral timestampLTZChar3 = rexBuilder.makeLiteral("2011-07-20 12:34:56 UTC");
    final RexLiteral literalTimestampLTZ =
        rexBuilder.makeTimestampWithLocalTimeZoneLiteral(
            new TimestampString(2011, 7, 20, 8, 23, 45), 0);

    final RelDataType dateType =
        typeFactory.createSqlType(SqlTypeName.DATE);
    final RelDataType timeType =
        typeFactory.createSqlType(SqlTypeName.TIME);
    final RelDataType timestampType =
        typeFactory.createSqlType(SqlTypeName.TIMESTAMP);
    final RelDataType timeLTZType =
        typeFactory.createSqlType(SqlTypeName.TIME_WITH_LOCAL_TIME_ZONE);
    final RelDataType timestampLTZType =
        typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    final RelDataType varCharType =
        typeFactory.createSqlType(SqlTypeName.VARCHAR, 40);

    checkSimplify(cast(timeLTZChar1, timeLTZType),
        "20:34:45:TIME_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(timeLTZChar2, timeLTZType),
        "12:34:45:TIME_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(timeLTZChar3, timeLTZType),
        "11:34:45:TIME_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplifyUnchanged(cast(literalTimeLTZ, timeLTZType));
    checkSimplify(cast(timestampLTZChar1, timestampLTZType),
        "2011-07-20 03:34:56:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(timestampLTZChar2, timestampLTZType),
        "2011-07-20 11:34:56:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(timestampLTZChar3, timestampLTZType),
        "2011-07-20 12:34:56:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplifyUnchanged(cast(literalTimestampLTZ, timestampLTZType));
    checkSimplify(cast(literalDate, timestampLTZType),
        "2011-07-20 07:00:00:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(literalTime, timestampLTZType),
        "2011-07-20 19:34:56:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(literalTimestamp, timestampLTZType),
        "2011-07-20 19:34:56:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(literalTimestamp, dateType),
        "2011-07-20");
    checkSimplify(cast(literalTimestampLTZ, dateType),
        "2011-07-20");
    checkSimplify(cast(literalTimestampLTZ, timeType),
        "01:23:45");
    checkSimplify(cast(literalTimestampLTZ, timestampType),
        "2011-07-20 01:23:45");
    checkSimplify(cast(literalTimeLTZ, timeType),
        "17:23:45");
    checkSimplify(cast(literalTime, timeLTZType),
        "20:34:56:TIME_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(literalTimestampLTZ, timeLTZType),
        "08:23:45:TIME_WITH_LOCAL_TIME_ZONE(0)");
    checkSimplify(cast(literalTimeLTZ, varCharType),
        "'17:23:45 America/Los_Angeles':VARCHAR(40)");
    checkSimplify(cast(literalTimestampLTZ, varCharType),
        "'2011-07-20 01:23:45 America/Los_Angeles':VARCHAR(40)");
    checkSimplify(cast(literalTimeLTZ, timestampType),
        "2011-07-19 18:23:45");
    checkSimplify(cast(literalTimeLTZ, timestampLTZType),
        "2011-07-20 01:23:45:TIMESTAMP_WITH_LOCAL_TIME_ZONE(0)");
  }

  @Test void testRemovalOfNullabilityWideningCast() {
    RexNode expr = cast(isTrue(vBoolNotNull()), tBool(true));
    assertThat(expr.getType().isNullable(), is(true));
    RexNode result = simplify.simplifyUnknownAs(expr, RexUnknownAs.UNKNOWN);
    assertThat(result.getType().isNullable(), is(false));
  }

  @Test void testCompareTimestampWithTimeZone() {
    final TimestampWithTimeZoneString timestampLTZChar1 =
        new TimestampWithTimeZoneString("2011-07-20 10:34:56 America/Los_Angeles");
    final TimestampWithTimeZoneString timestampLTZChar2 =
        new TimestampWithTimeZoneString("2011-07-20 19:34:56 Europe/Rome");
    final TimestampWithTimeZoneString timestampLTZChar3 =
        new TimestampWithTimeZoneString("2011-07-20 01:34:56 Asia/Tokyo");
    final TimestampWithTimeZoneString timestampLTZChar4 =
        new TimestampWithTimeZoneString("2011-07-20 10:34:56 America/Los_Angeles");

    assertThat(timestampLTZChar1.equals(timestampLTZChar2), is(false));
    assertThat(timestampLTZChar1.equals(timestampLTZChar3), is(false));
    assertThat(timestampLTZChar1.equals(timestampLTZChar4), is(true));
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7526">[CALCITE-7526]
   * Incorrect TIMESTAMP WITH TIME ZONE produces wrong error message</a>. */
  @Test void testMalformedTimezone() {
    try {
      new TimestampWithTimeZoneString("2011-07-20T10:34:56America/Los_Angeles");
    } catch (Exception ex) {
      assertThat(
          ex.getMessage(), is("Illegal TIMESTAMP WITH LOCAL TIME ZONE literal "
          + "'2011-07-20T10:34:56America/Los_Angeles': not in format 'yyyy-MM-dd HH:mm:ss zone'"));
      return;
    }
    fail("Should not be reached");
  }

  @Test void testSimplifyLiterals() {
    final RexLiteral literalAbc = rexBuilder.makeLiteral("abc");
    final RexLiteral literalDef = rexBuilder.makeLiteral("def");
    final RexLiteral literalOneDotZero =
        rexBuilder.makeExactLiteral(new BigDecimal(1D));

    // Check string comparison
    checkSimplify(eq(literalAbc, literalAbc), "true");
    checkSimplify(eq(literalAbc, literalDef), "false");
    checkSimplify(ne(literalAbc, literalAbc), "false");
    checkSimplify(ne(literalAbc, literalDef), "true");
    checkSimplify(gt(literalAbc, literalDef), "false");
    checkSimplify(gt(literalDef, literalAbc), "true");
    checkSimplify(gt(literalDef, literalDef), "false");
    checkSimplify(ge(literalAbc, literalDef), "false");
    checkSimplify(ge(literalDef, literalAbc), "true");
    checkSimplify(ge(literalDef, literalDef), "true");
    checkSimplify(lt(literalAbc, literalDef), "true");
    checkSimplify(lt(literalAbc, literalDef), "true");
    checkSimplify(lt(literalDef, literalDef), "false");
    checkSimplify(le(literalAbc, literalDef), "true");
    checkSimplify(le(literalDef, literalAbc), "false");
    checkSimplify(le(literalDef, literalDef), "true");

    // Check whole number comparison
    checkSimplify(eq(literal(0), literal(1)), "false");
    checkSimplify(eq(literal(1), literal(0)), "false");
    checkSimplify(ne(literal(0), literal(1)), "true");
    checkSimplify(ne(literal(1), literal(0)), "true");
    checkSimplify(gt(literal(0), literal(1)), "false");
    checkSimplify(gt(literal(1), literal(0)), "true");
    checkSimplify(gt(literal(1), literal(1)), "false");
    checkSimplify(ge(literal(0), literal(1)), "false");
    checkSimplify(ge(literal(1), literal(0)), "true");
    checkSimplify(ge(literal(1), literal(1)), "true");
    checkSimplify(lt(literal(0), literal(1)), "true");
    checkSimplify(lt(literal(1), literal(0)), "false");
    checkSimplify(lt(literal(1), literal(1)), "false");
    checkSimplify(le(literal(0), literal(1)), "true");
    checkSimplify(le(literal(1), literal(0)), "false");
    checkSimplify(le(literal(1), literal(1)), "true");

    // Check decimal equality comparison
    checkSimplify(eq(literal(1), literalOneDotZero), "true");
    checkSimplify(eq(literalOneDotZero, literal(1)), "true");
    checkSimplify(ne(literal(1), literalOneDotZero), "false");
    checkSimplify(ne(literalOneDotZero, literal(1)), "false");

    // Check different types shouldn't change simplification
    checkSimplifyUnchanged(eq(literal(0), literalAbc));
    checkSimplifyUnchanged(eq(literalAbc, literal(0)));
    checkSimplifyUnchanged(ne(literal(0), literalAbc));
    checkSimplifyUnchanged(ne(literalAbc, literal(0)));
    checkSimplifyUnchanged(gt(literal(0), literalAbc));
    checkSimplifyUnchanged(gt(literalAbc, literal(0)));
    checkSimplifyUnchanged(ge(literal(0), literalAbc));
    checkSimplifyUnchanged(ge(literalAbc, literal(0)));
    checkSimplifyUnchanged(lt(literal(0), literalAbc));
    checkSimplifyUnchanged(lt(literalAbc, literal(0)));
    checkSimplifyUnchanged(le(literal(0), literalAbc));
    checkSimplifyUnchanged(le(literalAbc, literal(0)));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2421">[CALCITE-2421]
   * RexSimplify#simplifyAnds foregoes some simplifications if unknownAsFalse
   * set to true</a>. */
  @Test void testSelfComparisons() {
    checkSimplify3(and(eq(vInt(), vInt()), eq(vInt(1), vInt(1))),
        "AND(OR(null, IS NOT NULL(?0.int0)), OR(null, IS NOT NULL(?0.int1)))",
        "AND(IS NOT NULL(?0.int0), IS NOT NULL(?0.int1))",
        "true");
    checkSimplify3(and(ne(vInt(), vInt()), ne(vInt(1), vInt(1))),
        "AND(null, IS NULL(?0.int0), IS NULL(?0.int1))",
        "false",
        "AND(IS NULL(?0.int0), IS NULL(?0.int1))");
  }

  @Test void testBooleanComparisons() {
    checkSimplify(eq(vBool(), trueLiteral), "?0.bool0");
    checkSimplify(ge(vBool(), trueLiteral), "?0.bool0");
    checkSimplify(ne(vBool(), trueLiteral), "NOT(?0.bool0)");
    checkSimplify(lt(vBool(), trueLiteral), "NOT(?0.bool0)");

    checkSimplifyUnchanged(gt(vBool(), trueLiteral));
    checkSimplifyUnchanged(le(vBool(), trueLiteral));
    checkSimplify(gt(vBoolNotNull(), trueLiteral), "false");
    checkSimplify(le(vBoolNotNull(), trueLiteral), "true");

    checkSimplify(eq(vBool(), falseLiteral), "NOT(?0.bool0)");
    checkSimplify(ne(vBool(), falseLiteral), "?0.bool0");
    checkSimplify(gt(vBool(), falseLiteral), "?0.bool0");
    checkSimplify(le(vBool(), falseLiteral), "NOT(?0.bool0)");

    checkSimplifyUnchanged(ge(vBool(), falseLiteral));
    checkSimplifyUnchanged(lt(vBool(), falseLiteral));

    checkSimplify(ge(vBoolNotNull(), falseLiteral), "true");
    checkSimplify(lt(vBoolNotNull(), falseLiteral), "false");
  }

  @Test void testSimpleDynamicVars() {
    assertTypeAndToString(
        vBool(2), "?0.bool2", "BOOLEAN");
    assertTypeAndToString(
        vBoolNotNull(0), "?0.notNullBool0", "BOOLEAN NOT NULL");

    assertTypeAndToString(
        vInt(2), "?0.int2", "INTEGER");
    assertTypeAndToString(
        vIntNotNull(0), "?0.notNullInt0", "INTEGER NOT NULL");

    assertTypeAndToString(
        vVarchar(), "?0.varchar0", "VARCHAR");
    assertTypeAndToString(
        vVarcharNotNull(9), "?0.notNullVarchar9", "VARCHAR NOT NULL");
  }

  private void assertTypeAndToString(
      RexNode rexNode, String representation, String type) {
    assertThat(rexNode, hasToString(representation));
    final String suffix =
        rexNode.getType().isNullable() ? ""
            : RelDataTypeImpl.NON_NULLABLE_SUFFIX;
    assertThat("type of " + rexNode, rexNode.getType() + suffix, is(type));
  }

  @Test void testIsDeterministic() {
    SqlOperator ndc =
        SqlBasicFunction.create("NDC", ReturnTypes.BOOLEAN,
            OperandTypes.VARIADIC).withDeterministic(false);
    RexNode n = rexBuilder.makeCall(ndc);
    assertFalse(RexUtil.isDeterministic(n));
    assertThat(RexUtil.retainDeterministic(RelOptUtil.conjunctions(n)),
        hasSize(0));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testContainsDynamicParam() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RexNode literal = rexBuilder.makeExactLiteral(BigDecimal.ONE, intType);
    final RexNode dynamicParam = rexBuilder.makeDynamicParam(intType, 0);
    final RexNode expression =
        rexBuilder.makeCall(SqlStdOperatorTable.PLUS, literal, dynamicParam);

    assertThat(RexUtil.containsDynamicParam(literal), is(false));
    assertThat(RexUtil.containsDynamicParam(dynamicParam), is(true));
    assertThat(RexUtil.containsDynamicParam(expression), is(true));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7592">[CALCITE-7592]
   * Add expression support for FETCH</a>. */
  @Test void testValidateFetchValueAllowsFractionalBigDecimal() {
    assertThat(RexUtil.validateFetchValue(new BigDecimal("1.5")),
        is(new BigDecimal("1.5")));

    final IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class,
            () -> RexUtil.validateFetchValue(new BigDecimal("-1.5")));
    assertThat(e.getMessage(),
        containsString("FETCH value -1.5 is out of range"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7662">[CALCITE-7662]
   * Add expression support for OFFSET</a>. */
  @Test void testValidateOffsetValueAllowsFractionalBigDecimal() {
    assertThat(RexUtil.validateOffsetValue(new BigDecimal("1.5")),
        is(new BigDecimal("1.5")));

    final IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class,
            () -> RexUtil.validateOffsetValue(new BigDecimal("-1.5")));
    assertThat(e.getMessage(),
        containsString("OFFSET value -1.5 is out of range"));
  }

  @Test void testConstantMap() {
    final RelDataType intType = typeFactory.createSqlType(SqlTypeName.INTEGER);
    final RelDataType bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RelDataType decimalType = typeFactory.createSqlType(SqlTypeName.DECIMAL, 4, 2);
    final RelDataType charType = typeFactory.createSqlType(SqlTypeName.CHAR, 5);
    final RelDataType rowType = typeFactory.builder()
        .add("a", intType)
        .add("b", intType)
        .add("c", intType)
        .add("d", intType)
        .add("e", bigintType)
        .add("f", decimalType)
        .add("g", charType)
        .build();

    final RexDynamicParam range = rexBuilder.makeDynamicParam(rowType, 0);
    final RexNode aRef = rexBuilder.makeFieldAccess(range, 0);
    final RexNode bRef = rexBuilder.makeFieldAccess(range, 1);
    final RexNode cRef = rexBuilder.makeFieldAccess(range, 2);
    final RexNode dRef = rexBuilder.makeFieldAccess(range, 3);
    final RexNode eRef = rexBuilder.makeFieldAccess(range, 4);
    final RexNode fRef = rexBuilder.makeFieldAccess(range, 5);
    final RexNode gRef = rexBuilder.makeFieldAccess(range, 6);

    final ImmutableMap<RexNode, RexNode> map =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(eq(aRef, bRef),
                eq(cRef, literal(1)),
                eq(cRef, aRef),
                eq(dRef, eRef)));
    assertThat(getString(map),
        is("{1=?0.c, ?0.a=?0.b, ?0.b=?0.a, ?0.c=1, ?0.d=?0.e, ?0.e=?0.d}"));

    // Contradictory constraints yield no constants
    final RexNode ref0 = rexBuilder.makeInputRef(rowType, 0);
    final ImmutableMap<RexNode, RexNode> map2 =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(eq(ref0, literal(1)),
                eq(ref0, literal(2))));
    assertThat(getString(map2), is("{}"));

    // Contradictory constraints on field accesses SHOULD yield no constants
    // but currently there's a bug
    final ImmutableMap<RexNode, RexNode> map3 =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(eq(aRef, literal(1)),
                eq(aRef, literal(2))));
    assertThat(getString(map3), is("{1=?0.a, 2=?0.a}"));

    // Different precision and scale in decimal
    final ImmutableMap<RexNode, RexNode> map4 =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(
                eq(cast(fRef, typeFactory.createSqlType(SqlTypeName.DECIMAL, 3, 1)),
                    rexBuilder.makeExactLiteral(BigDecimal.valueOf(21.2)))));
    assertThat(
        getString(map4), is("{21.2:DECIMAL(3, 1)=CAST(?0.f):DECIMAL(3, 1) NOT NULL,"
        + " CAST(?0.f):DECIMAL(3, 1) NOT NULL=21.2:DECIMAL(3, 1)}"));

    // Different precision in char
    final ImmutableMap<RexNode, RexNode> map5 =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(
                eq(cast(gRef, typeFactory.createSqlType(SqlTypeName.CHAR, 3)),
                    rexBuilder.makeLiteral("abc"))));
    assertThat(
        getString(map5), is("{'abc'=CAST(?0.g):CHAR(3) NOT NULL,"
        + " CAST(?0.g):CHAR(3) NOT NULL='abc'}"));

    // Cast bigint to int
    final ImmutableMap<RexNode, RexNode> map6 =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(
                eq(cast(eRef, typeFactory.createSqlType(SqlTypeName.INTEGER)),
                    literal(1))));
    assertThat(
        getString(map6), is("{1=CAST(?0.e):INTEGER NOT NULL, CAST(?0.e):INTEGER NOT NULL=1}"));

    // Cast int to bigint
    final ImmutableMap<RexNode, RexNode> map7 =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(
                eq(cast(aRef, typeFactory.createSqlType(SqlTypeName.BIGINT)),
                    literal(1))));
    assertThat(getString(map7), is("{1=CAST(?0.a):BIGINT NOT NULL, ?0.a=1}"));
  }

  /** Unit test for {@link RexUtil#predicateConstants(Class, RexBuilder, List)}
   * applied to a predicate with {@code IS NOT DISTINCT FROM}. */
  @Test void testConstantMapIsNotDistinctFrom() {
    final RelDataType dateColumnType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.DATE), true);

    final RexNode dateLiteral =
        rexBuilder.makeLiteral(new DateString(2020, 12, 11), dateColumnType,
            false);
    final RexNode dateColumn = rexBuilder.makeInputRef(dateColumnType, 0);

    final RexNode call =
        rexBuilder.makeCall(SqlStdOperatorTable.IS_NOT_DISTINCT_FROM,
            dateColumn, dateLiteral);
    final Map<RexNode, RexNode> map =
        RexUtil.predicateConstants(RexNode.class, rexBuilder,
            ImmutableList.of(call));

    assertThat(map.isEmpty(), is(false));
    assertThat(dateLiteral, is(map.get(dateColumn)));
    assertThat(getString(map), is("{$0=2020-12-11}"));
  }

  @Test void notDistinct() {
    checkSimplify(
        isFalse(isNotDistinctFrom(vBool(0), vBool(1))),
        "IS DISTINCT FROM(?0.bool0, ?0.bool1)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2505">[CALCITE-2505]
   * RexSimplify wrongly simplifies "COALESCE(+(NULL), x)" to "NULL"</a>. */
  @Test void testSimplifyCoalesce() {
    // first arg not null
    checkSimplify(coalesce(vIntNotNull(), vInt()),
        "?0.notNullInt0");
    checkSimplifyUnchanged(coalesce(vInt(), vIntNotNull()));
    // repeated arg
    checkSimplify(coalesce(vInt(), vInt()),
        "?0.int0");
    // repeated arg
    checkSimplify(coalesce(vIntNotNull(), vIntNotNull()),
        "?0.notNullInt0");
    checkSimplify(coalesce(vIntNotNull(), literal(1)), "?0.notNullInt0");
    checkSimplifyUnchanged(coalesce(vInt(), literal(1)));
    checkSimplify(
        coalesce(vInt(), plus(vInt(), vIntNotNull()), literal(1),
            vIntNotNull()),
        "COALESCE(?0.int0, +(?0.int0, ?0.notNullInt0), 1)");
    checkSimplify(coalesce(gt(nullInt, nullInt), trueLiteral),
        "true");
    checkSimplify(coalesce(unaryPlus(nullInt), unaryPlus(vInt())),
        "?0.int0");
    checkSimplifyUnchanged(coalesce(vInt(1), vInt()));

    checkSimplify(coalesce(nullInt, vInt()), "?0.int0");
    checkSimplify(coalesce(vInt(), nullInt, vInt(1)),
        "COALESCE(?0.int0, ?0.int1)");

    // first arg not null
    checkSimplify(coalesce(vDecimalNotNull(), vDecimal()),
        "?0.notNullDecimal0");
    checkSimplifyUnchanged(coalesce(vDecimal(), vDecimalNotNull()));
    // repeated arg
    checkSimplify(coalesce(vDecimal(), vDecimal()),
        "?0.decimal0");
    // repeated arg
    checkSimplify(coalesce(vDecimalNotNull(), vDecimalNotNull()),
        "?0.notNullDecimal0");
    checkSimplify(coalesce(vDecimalNotNull(), literal(1)), "?0.notNullDecimal0");
    checkSimplifyUnchanged(coalesce(vDecimal(), literal(1)));
    checkSimplify(
        coalesce(vDecimal(), plus(vDecimal(), vDecimalNotNull()), literal(1),
            vDecimalNotNull()),
        "COALESCE(?0.decimal0, +(?0.decimal0, ?0.notNullDecimal0), 1)");
    checkSimplify(coalesce(gt(nullDecimal, nullDecimal), trueLiteral),
        "true");
    checkSimplify(coalesce(unaryPlus(nullDecimal), unaryPlus(vDecimal())),
        "?0.decimal0");
    checkSimplifyUnchanged(coalesce(vDecimal(1), vDecimal()));

    checkSimplify(coalesce(nullDecimal, vDecimal()), "?0.decimal0");
    checkSimplify(coalesce(vDecimal(), nullInt, vDecimal(1)),
        "COALESCE(?0.decimal0, ?0.decimal1)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7499">[CALCITE-7499]
   * COALESCE doesn't take into account leastRestrictiveType for input args</a>. */
  @Test void testSimplifyCoalescePreservesLeastRestrictiveReturnType() {
    final RelDataType tinyint = typeFactory.createSqlType(SqlTypeName.TINYINT);
    final RelDataType tinyintNullable = nullable(tinyint);

    checkSimplify(
        coalesce(nullInt,
            literal(BigDecimal.ONE, tInt()),
            literal(BigDecimal.valueOf(2L), tBigInt())),
        "1:BIGINT");

    checkSimplify(
        coalesce(nullSmallInt,
            literal(BigDecimal.ONE, tSmallInt()),
            literal(BigDecimal.valueOf(2L), tBigInt())),
        "1:BIGINT");

    checkSimplify(
        coalesce(nullSmallInt,
            literal(BigDecimal.ONE, tSmallInt()),
            literal(BigDecimal.valueOf(42L), tInt())),
        "1");

    checkSimplify(
        coalesce(null_(tinyintNullable),
            literal(BigDecimal.valueOf(7L), tinyint),
            literal(BigDecimal.valueOf(42L), tInt())),
        "7");

    checkSimplify(
        coalesce(null_(tinyintNullable),
            literal(BigDecimal.valueOf(7L), tinyint),
            literal(BigDecimal.valueOf(42L), tBigInt())),
        "7:BIGINT");

    // Two narrow operands then a wide one.
    checkSimplify(
        coalesce(nullSmallInt,
            literal(BigDecimal.valueOf(11L), tSmallInt()),
            literal(BigDecimal.valueOf(22L), tInt()),
            literal(BigDecimal.valueOf(33L), tBigInt())),
        "11:BIGINT");

    // ---- DECIMAL: precision widening (same scale, so the underlying BigDecimal value is
    final RelDataType dec5_2 = typeFactory.createSqlType(SqlTypeName.DECIMAL, 5, 2);
    final RelDataType dec10_2 = typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2);
    checkSimplify(
        coalesce(null_(nullable(dec5_2)),
            literal(new BigDecimal("1.23"), dec5_2),
            literal(new BigDecimal("9876543.21"), dec10_2)),
        "1.23:DECIMAL(10, 2)");

    // ---- TIMESTAMP: precision widening ----
    final RelDataType ts0 = typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 0);
    checkSimplify(
        coalesce(rexBuilder.makeNullLiteral(nullable(ts0)),
            rexBuilder.makeTimestampLiteral(new TimestampString("2026-01-01 00:00:00"), 0),
            rexBuilder.makeTimestampLiteral(
                new TimestampString("2026-01-01 00:00:00.123"), 3)),
        "2026-01-01 00:00:00:TIMESTAMP(3)");
  }

  @Test void simplifyNull() {
    checkSimplify3(nullBool, "null:BOOLEAN", "false", "true");
    // null int must not be simplified to false
    checkSimplifyUnchanged(nullInt);
  }

  /** Converts a map to a string, sorting on the string representation of its
   * keys. */
  private static String getString(Map<RexNode, RexNode> map) {
    final TreeMap<String, RexNode> map2 = new TreeMap<>();
    for (Map.Entry<RexNode, RexNode> entry : map.entrySet()) {
      map2.put(entry.getKey().toString(), entry.getValue());
    }
    return map2.toString();
  }

  @Test void testSimplifyFalse() {
    final RelDataType booleanNullableType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.BOOLEAN), true);
    final RexNode booleanInput = input(booleanNullableType, 0);
    final RexNode isFalse = isFalse(booleanInput);
    final RexCall result = (RexCall) simplify(isFalse);
    assertThat(result.getType().isNullable(), is(false));
    assertThat(result.getOperator(), is(SqlStdOperatorTable.IS_FALSE));
    assertThat(result.getOperands(), hasSize(1));
    assertThat(result.getOperands().get(0), is(booleanInput));

    // Make sure that IS_FALSE(IS_FALSE(nullable boolean)) != IS_TRUE(nullable boolean)
    // IS_FALSE(IS_FALSE(null)) = IS_FALSE(false) = true
    // IS_TRUE(null) = false
    final RexNode isFalseIsFalse = isFalse(isFalse);
    final RexCall result2 = (RexCall) simplify(isFalseIsFalse);
    assertThat(result2.getType().isNullable(), is(false));
    assertThat(result2.getOperator(), is(SqlStdOperatorTable.IS_NOT_FALSE));
    assertThat(result2.getOperands(), hasSize(1));
    assertThat(result2.getOperands().get(0), is(booleanInput));
  }

  /** Test cases for <a href="https://issues.apache.org/jira/browse/CALCITE-7619">[CALCITE-7619]
   * RexSimplify incorrectly simplifies IS_FALSE(x) when x is nullable</a>. */
  @Test void testSimplifyPreservingTypeIsNotNullCast() {
    // IS_FALSE(nullable_bool) has type BOOLEAN NOT NULL.
    final RexNode isFalseExpr = isFalse(vBool());
    assertThat("IS_FALSE has NOT NULL type", isFalseExpr.getType().isNullable(), is(false));
    final RexNode s0 = simplify.simplifyPreservingType(isFalseExpr, RexUnknownAs.FALSE, true);
    // nullable_bool IS FALSE != CAST(NOT(nullable_bool) AS BOOL NOT NULL)
    assertThat(s0.isA(SqlKind.CAST), is(false));

    // simplify(IS_FALSE(nullable_bool), FALSE) = NOT(nullable_bool), which is nullable.
    final RexNode s1 = simplify.simplify(isFalseExpr, RexUnknownAs.FALSE);
    assertThat(s1.isA(SqlKind.NOT), is(true));
    assertThat(s1.getType().isNullable(), is(true));

    // IS_TRUE(nullable_bool) has type BOOLEAN NOT NULL.
    final RexNode isTrueExpr = isTrue(vBool());
    assertThat(isTrueExpr.getType().isNullable(), is(false));
    final RexNode s2 = simplify.simplifyPreservingType(isTrueExpr, RexUnknownAs.FALSE, true);
    // nullable_bool IS TRUE != CAST(nullable_bool AS BOOL NOT NULL)
    assertThat(s2.isA(SqlKind.CAST), is(false));

    // simplify(IS_TRUE(nullable_bool), FALSE) = nullable_bool, which is nullable.
    final RexNode s3 = simplify.simplify(isTrueExpr, RexUnknownAs.FALSE);
    assertThat(s3.getType().isNullable(), is(true));
  }

  /** Simplifies a BOOLEAN NOT NULL expression and checks that the result is
   * not NULL for the given values, unless its type is nullable. */
  private void checkSimplifyIsNotNull(RexNode e, RexUnknownAs unknownAs,
      Map<RexNode, Comparable> values) {
    assertThat(e.getType().isNullable(), is(false));
    final RexNode simplified = simplify.simplifyUnknownAs(e, unknownAs);
    final Comparable value = RexInterpreter.evaluate(simplified, values);
    assertThat(simplified + " : " + simplified.getType().getFullTypeString()
            + " evaluates to " + value,
        simplified.getType().isNullable() || value != NullSentinel.INSTANCE,
        is(true));
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-8047">[CALCITE-8047]
   * RexSimplify casts a nullable BOOLEAN to BOOLEAN NOT NULL when it simplifies
   * a boolean CASE with UNKNOWN as FALSE</a>. */
  @Test void testSimplifyBooleanCaseCastsToNotNull() {
    final RexNode b = vBool();
    final RexNode v = vIntNotNull();
    final RexNode negative = lt(v, literal(0));
    // b = NULL, v = -1
    final Map<RexNode, Comparable> values =
        ImmutableMap.of(b, NullSentinel.INSTANCE, v, BigDecimal.valueOf(-1));
    // CASE WHEN b THEN v < 0 ELSE FALSE END
    final RexNode elseFalse = case_(b, negative, falseLiteral);
    // CASE WHEN b THEN v < 0 ELSE TRUE END
    final RexNode elseTrue = case_(b, negative, trueLiteral);

    // CASE WHEN v < 0 THEN elseFalse ELSE FALSE END
    checkSimplifyIsNotNull(case_(negative, elseFalse, falseLiteral),
        RexUnknownAs.FALSE, values);
    // CASE WHEN v < 0 THEN elseTrue ELSE TRUE END
    checkSimplifyIsNotNull(case_(negative, elseTrue, trueLiteral),
        RexUnknownAs.TRUE, values);
    // CASE WHEN TRUE THEN elseFalse ELSE FALSE END; only one branch is left
    checkSimplifyIsNotNull(case_(trueLiteral, elseFalse, falseLiteral),
        RexUnknownAs.FALSE, values);
    // CASE WHEN TRUE THEN elseTrue ELSE TRUE END; only one branch is left
    checkSimplifyIsNotNull(case_(trueLiteral, elseTrue, trueLiteral),
        RexUnknownAs.TRUE, values);
  }

  @Test void testSimplifyNot() {
    // "NOT(NOT(x))" => "x"
    checkSimplify(not(not(vBool())), "?0.bool0");
    // "NOT(true)"  => "false"
    checkSimplify(not(trueLiteral), "false");
    // "NOT(false)" => "true"
    checkSimplify(not(falseLiteral), "true");
    // "NOT(IS FALSE(x))" => "IS NOT FALSE(x)"
    checkSimplify3(not(isFalse(vBool())),
        "IS NOT FALSE(?0.bool0)", "IS NOT FALSE(?0.bool0)", "?0.bool0");
    // "NOT(IS TRUE(x))" => "IS NOT TRUE(x)"
    checkSimplify3(not(isTrue(vBool())),
        "IS NOT TRUE(?0.bool0)",
        "IS NOT TRUE(?0.bool0)",
        "NOT(?0.bool0)");
    // "NOT(IS NULL(x))" => "IS NOT NULL(x)"
    checkSimplify(not(isNull(vBool())), "IS NOT NULL(?0.bool0)");
    // "NOT(IS NOT NULL(x)) => "IS NULL(x)"
    checkSimplify(not(isNotNull(vBool())), "IS NULL(?0.bool0)");
    // "NOT(AND(x0,x1))" => "OR(NOT(x0),NOT(x1))"
    checkSimplify(not(and(vBool(0), vBool(1))),
        "OR(NOT(?0.bool0), NOT(?0.bool1))");
    // "NOT(OR(x0,x1))" => "AND(NOT(x0),NOT(x1))"
    checkSimplify(not(or(vBool(0), vBool(1))),
        "AND(NOT(?0.bool0), NOT(?0.bool1))");
  }

  @Test void testSimplifyAndNot() {
    // "x > 1 AND NOT (y > 2)" -> "x > 1 AND y <= 2"
    checkSimplify(and(gt(vInt(1), literal(1)), not(gt(vInt(2), literal(2)))),
        "AND(>(?0.int1, 1), <=(?0.int2, 2))");
    // "x = x AND NOT (y >= y)"
    //    -> "x = x AND y < y" (treating unknown as unknown)
    //    -> false (treating unknown as false)
    checkSimplify3(and(eq(vInt(1), vInt(1)), not(ge(vInt(2), vInt(2)))),
        "AND(null, IS NULL(?0.int2))",
        "false",
        "IS NULL(?0.int2)");

    // "NOT(x = x AND NOT (y >= y))"
    //   -> "OR(x <> x, y >= y)" (treating unknown as unknown)
    //   -> "y IS NOT NULL" (treating unknown as false)
    checkSimplify3(not(and(eq(vInt(1), vInt(1)), not(ge(vInt(2), vInt(2))))),
        "OR(null, IS NOT NULL(?0.int2))",
        "IS NOT NULL(?0.int2)",
        "true");
  }

  @Test void testSimplifyOrIsNull() {
    String expected = "SEARCH(?0.int0, Sarg[10; NULL AS TRUE])";
    // x = 10 OR x IS NULL
    checkSimplify(or(eq(vInt(0), literal(10)), isNull(vInt(0))), expected);
    // 10 = x OR x IS NULL
    checkSimplify(or(eq(literal(10), vInt(0)), isNull(vInt(0))), expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7160">[CALCITE-7160]
   * Simplify AND/OR with DISTINCT predicates to SEARCH</a>. */
  @Test void testSimplifyOrIsNotDistinctFrom() {
    RexNode aRef = input(tInt(true), 0);
    RexLiteral l10 = literal(10);
    RexLiteral l20 = literal(20);
    RexLiteral l30 = literal(30);

    checkSimplify(or(isNotDistinctFrom(aRef, l10), isNotDistinctFrom(aRef, l20)),
        "SEARCH($0, Sarg[10, 20; NULL AS FALSE])");
    checkSimplify(or(isNotDistinctFrom(aRef, l10), isNotDistinctFrom(aRef, l20), eq(aRef, l30)),
        "SEARCH($0, Sarg[10, 20, 30])");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7160">[CALCITE-7160]
   * Simplify AND/OR with DISTINCT predicates to SEARCH</a>. */
  @Test void testSimplifyOrIsDistinctFrom() {
    RexNode aRef = input(tInt(true), 0);
    RexLiteral l10 = literal(10);
    RexLiteral l20 = literal(20);
    RexLiteral l30 = literal(30);

    checkSimplify(or(isDistinctFrom(aRef, l10), isDistinctFrom(aRef, l20)), "true");
    checkSimplify(or(isDistinctFrom(aRef, l10), isDistinctFrom(aRef, l20), ne(aRef, l30)), "true");
  }

  @Test void testSimplifyOrNot() {
    // "x > 1 OR NOT (y > 2)" -> "x > 1 OR y <= 2"
    checkSimplify(or(gt(vInt(1), literal(1)), not(gt(vInt(2), literal(2)))),
        "OR(>(?0.int1, 1), <=(?0.int2, 2))");

    // "x = x OR NOT (y >= y)"
    //    -> "x = x OR y < y" (treating unknown as unknown)
    //    -> "x IS NOT NULL" (treating unknown as false)
    checkSimplify3(or(eq(vInt(1), vInt(1)), not(ge(vInt(2), vInt(2)))),
        "OR(null, IS NOT NULL(?0.int1), AND(null, IS NULL(?0.int2)))",
        "IS NOT NULL(?0.int1)",
        "true");

    // "NOT(x = x OR NOT (y >= y))"
    //   -> "AND(x <> x, y >= y)" (treating unknown as unknown)
    //   -> "FALSE" (treating unknown as false)
    checkSimplify3(not(or(eq(vInt(1), vInt(1)), not(ge(vInt(2), vInt(2))))),
        "AND(null, IS NULL(?0.int1))",
        "false",
        "IS NULL(?0.int1)");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4189">[CALCITE-4189]
   * Simplify 'p OR (p IS NOT TRUE)' to 'TRUE'</a>. */
  @Test public void testSimplifyOrNot2() {
    final SqlOperator func =
        SqlBasicFunction.create("func", ReturnTypes.BOOLEAN_NULLABLE, OperandTypes.VARIADIC);
    final RexNode unsafeRel = rexBuilder.makeCall(func, div(vInt(0), literal(2)));
    // x OR x IS NOT TRUE ==> "true"
    checkSimplify(or(vBool(), isNotTrue(vBool())), "true");
    checkSimplify(or(vBoolNotNull(), isNotTrue(vBoolNotNull())), "true");
    // outside unsafe expression will not prevent simplification
    checkSimplify(or(unsafeRel, vBool(), isNotTrue(vBool())), "true");

    // x OR NOT x ==> "true" (if x is not nullable)
    checkSimplify(or(vBoolNotNull(), not(vBoolNotNull())), "true");
    checkSimplify(or(unsafeRel, vBoolNotNull(), not(vBoolNotNull())), "true");

    // x OR NOT x ==> x IS NOT NULL OR NULL (if x is nullable)
    checkSimplify3(or(vBool(), not(vBool())),
        "OR(IS NOT NULL(?0.bool0), null)",
        "IS NOT NULL(?0.bool0)",
        "true");
    checkSimplify3(or(unsafeRel, vBool(), not(vBool())),
        "OR(func(/(?0.int0, 2)), IS NOT NULL(?0.bool0), null)",
        "OR(func(/(?0.int0, 2)), IS NOT NULL(?0.bool0))",
        "true");
    // remove all redundant NULL
    checkSimplify3(or(vBool(0), not(vBool(0)), vBool(1), not(vBool(1))),
        "OR(IS NOT NULL(?0.bool0), null, IS NOT NULL(?0.bool1))",
        "OR(IS NOT NULL(?0.bool0), IS NOT NULL(?0.bool1))",
        "true");

    // unsafe expression can not be simplified
    checkSimplify3(or(unsafeRel, isNotTrue(unsafeRel)),
        "OR(func(/(?0.int0, 2)), IS NOT TRUE(func(/(?0.int0, 2))))",
        "OR(func(/(?0.int0, 2)), IS NOT TRUE(func(/(?0.int0, 2))))",
        "OR(func(/(?0.int0, 2)), NOT(func(/(?0.int0, 2))))");
    checkSimplifyUnchanged(or(unsafeRel, not(unsafeRel)));

    checkSimplify(or(unsafeRel, trueLiteral), "true");
  }

  private void checkSarg(String message, Sarg sarg,
      Matcher<Integer> complexityMatcher, Matcher<String> stringMatcher) {
    assertThat(message, sarg.complexity(), complexityMatcher);
    assertThat(message, sarg, hasToString(stringMatcher));
  }

  /** Tests {@link Sarg#complexity()}. */
  @Test void testSargComplexity() {
    checkSarg("complexity of 'x is not null'",
        Sarg.of(RexUnknownAs.FALSE, RangeSets.<Integer>rangeSetAll()),
        is(1), is("Sarg[IS NOT NULL]"));
    checkSarg("complexity of 'x is null'",
        Sarg.of(RexUnknownAs.TRUE, ImmutableRangeSet.<Integer>of()),
        is(1), is("Sarg[IS NULL]"));
    checkSarg("complexity of 'false'",
        Sarg.of(RexUnknownAs.FALSE, ImmutableRangeSet.<Integer>of()),
        is(0), is("Sarg[FALSE]"));
    checkSarg("complexity of 'true'",
        Sarg.of(RexUnknownAs.TRUE, RangeSets.<Integer>rangeSetAll()),
        is(2), is("Sarg[TRUE]"));

    checkSarg("complexity of 'x = 1'",
        Sarg.of(RexUnknownAs.UNKNOWN, ImmutableRangeSet.of(Range.singleton(1))),
        is(1), is("Sarg[1]"));
    checkSarg("complexity of 'x > 1'",
        Sarg.of(RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.of(Range.greaterThan(1))),
        is(1), is("Sarg[(1..+\u221E)]"));
    checkSarg("complexity of 'x >= 1'",
        Sarg.of(RexUnknownAs.UNKNOWN, ImmutableRangeSet.of(Range.atLeast(1))),
        is(1), is("Sarg[[1..+\u221E)]"));
    checkSarg("complexity of 'x > 1 or x is null'",
        Sarg.of(RexUnknownAs.TRUE, ImmutableRangeSet.of(Range.greaterThan(1))),
        is(2), is("Sarg[(1..+\u221E); NULL AS TRUE]"));
    checkSarg("complexity of 'x <> 1'",
        Sarg.of(RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.of(Range.singleton(1)).complement()),
        is(1), is("Sarg[(-\u221E..1), (1..+\u221E)]"));
    checkSarg("complexity of 'x <> 1 or x is null'",
        Sarg.of(RexUnknownAs.TRUE,
            ImmutableRangeSet.of(Range.singleton(1)).complement()),
        is(2), is("Sarg[(-\u221E..1), (1..+\u221E); NULL AS TRUE]"));
    checkSarg("complexity of 'x < 10 or x >= 20'",
        Sarg.of(RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<Integer>builder()
                .add(Range.lessThan(10))
                .add(Range.atLeast(20))
                .build()),
        is(2), is("Sarg[(-\u221E..10), [20..+\u221E)]"));
    checkSarg("complexity of 'x in (2, 4, 6) or x > 20'",
        Sarg.of(RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<Integer>builder()
                .add(Range.singleton(2))
                .add(Range.singleton(4))
                .add(Range.singleton(6))
                .add(Range.greaterThan(20))
                .build()),
        is(4), is("Sarg[2, 4, 6, (20..+\u221E)]"));
    checkSarg("complexity of 'x between 3 and 8 or x between 10 and 20'",
        Sarg.of(RexUnknownAs.UNKNOWN,
            ImmutableRangeSet.<Integer>builder()
                .add(Range.closed(3, 8))
                .add(Range.closed(10, 20))
                .build()),
        is(2), is("Sarg[[3..8], [10..20]]"));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5722">[CALCITE-5722]
   * {@code Sarg.isComplementedPoints} fails with anti-points which are equal
   * under {@code compareTo} but not {@code equals}</a>. */
  @Test void testSargAntiPoint() {
    final Sarg<BigDecimal> sarg =
        Sarg.of(RexUnknownAs.UNKNOWN,
            // Create anti-point around 1, with different scales
            ImmutableRangeSet.<BigDecimal>builder()
                .add(Range.lessThan(new BigDecimal("1")))
                .add(Range.greaterThan(new BigDecimal("1.00000000000")))
                .build());
    assertThat(sarg.isComplementedPoints(), is(true));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7555">[CALCITE-7555]
   * {@code Sarg.compareTo} collapses semantically different search arguments
   * that have different {@code nullAs}</a>.
   *
   * <p>{@link Sarg#equals} and {@link Sarg#hashCode} account for
   * {@link Sarg#nullAs}, but {@link Sarg#compareTo} used to order only by the
   * range set, so two Sargs over the same ranges but with different null
   * semantics were unequal yet compared as {@code 0}. A sorted collection keyed
   * on Sarg would then silently drop one of them. */
  @Test void testSargCompareToIsConsistentWithEquals() {
    final ImmutableRangeSet<Integer> singleton =
        ImmutableRangeSet.of(Range.singleton(1));
    final Sarg<Integer> unknown = Sarg.of(RexUnknownAs.UNKNOWN, singleton);
    final Sarg<Integer> falseSarg = Sarg.of(RexUnknownAs.FALSE, singleton);

    assertFalse(unknown.equals(falseSarg));
    assertThat(unknown.compareTo(falseSarg) == 0, is(false));

    final TreeSet<Sarg<Integer>> values = new TreeSet<>();
    values.add(unknown);
    values.add(falseSarg);
    assertThat(values, hasSize(2));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6787">[CALCITE-6787]
   * Simplification process fails to remove the 'is not null' predicate</a>. */
  @Test void testExpandSearchUnknownAs() {
    final RexNode ref = input(tInt(true), 0);
    final Sarg<BigDecimal> nullAsFalseSarg =
        Sarg.of(
            RexUnknownAs.FALSE, ImmutableRangeSet.of(
            Range.closed(BigDecimal.ZERO, new BigDecimal(100))));
    final RexNode nullAsFalseSearch =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, ref,
        rexBuilder.makeSearchArgumentLiteral(nullAsFalseSarg, ref.getType()));
    // Treating UNKNOWN as UNKNOWN requires the 'IS NOT NULL' guard
    assertThat(RexUtil.expandSearch(rexBuilder, null, nullAsFalseSearch),
        hasRex("AND(IS NOT NULL($0), AND(>=($0, 0), <=($0, 100)))"));
    // Treating UNKNOWN as FALSE makes the 'IS NOT NULL' guard redundant
    assertThat(
        RexUtil.expandSearch(rexBuilder, null, nullAsFalseSearch, -1,
            RexUnknownAs.FALSE),
        hasRex("AND(>=($0, 0), <=($0, 100))"));

    final Sarg<BigDecimal> nullAsTrueSarg =
        Sarg.of(RexUnknownAs.TRUE, ImmutableRangeSet.of(Range.greaterThan(BigDecimal.ZERO)));
    final RexNode nullAsTrueSearch =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, ref,
        rexBuilder.makeSearchArgumentLiteral(nullAsTrueSarg, ref.getType()));
    // Treating UNKNOWN as UNKNOWN requires the 'IS NULL' disjunct
    assertThat(RexUtil.expandSearch(rexBuilder, null, nullAsTrueSearch),
        hasRex("OR(IS NULL($0), >($0, 0))"));
    // Treating UNKNOWN as TRUE makes the 'IS NULL' disjunct redundant
    assertThat(
        RexUtil.expandSearch(rexBuilder, null, nullAsTrueSearch, -1,
            RexUnknownAs.TRUE),
        hasRex(">($0, 0)"));

    // Descending through NOT negates the context: UNKNOWN is treated as TRUE
    // inside NOT, so the 'IS NOT NULL' guard is restored; without it,
    // NOT(SEARCH) would evaluate to UNKNOWN (rather than TRUE) for NULL
    // input, and a FILTER would drop a row it previously kept
    final RexNode notNullAsFalseSearch =
        rexBuilder.makeCall(SqlStdOperatorTable.NOT, nullAsFalseSearch);
    assertThat(
        RexUtil.expandSearch(rexBuilder, null, notNullAsFalseSearch, -1,
            RexUnknownAs.FALSE),
        hasRex("NOT(AND(IS NOT NULL($0), AND(>=($0, 0), <=($0, 100))))"));
    // Descending through NOT negates the context: UNKNOWN is treated as TRUE
    // inside NOT, so the 'IS NULL' disjunct is dropped
    final RexNode notNullAsTrueSearch =
        rexBuilder.makeCall(SqlStdOperatorTable.NOT, nullAsTrueSearch);
    assertThat(
        RexUtil.expandSearch(rexBuilder, null, notNullAsTrueSearch, -1,
            RexUnknownAs.FALSE),
        hasRex("NOT(>($0, 0))"));
    // Evaluating with $0 = NULL confirms that the expanded NOT expression
    // keeps the value of the original expression
    final Map<RexNode, Comparable> nullInput =
        ImmutableMap.of(ref, NullSentinel.INSTANCE);
    assertThat(RexInterpreter.evaluate(notNullAsFalseSearch, nullInput),
        is(true));
    assertThat(
        RexInterpreter.evaluate(
            RexUtil.expandSearch(rexBuilder, null, notNullAsFalseSearch, -1,
                RexUnknownAs.FALSE), nullInput),
        is(true));

    // A SEARCH below an operator that distinguishes FALSE from UNKNOWN (here,
    // IS FALSE) is expanded faithfully, as if UNKNOWN were UNKNOWN
    final RexNode isFalseSearch =
        rexBuilder.makeCall(SqlStdOperatorTable.IS_FALSE, nullAsFalseSearch);
    assertThat(
        RexUtil.expandSearch(rexBuilder, null, isFalseSearch, -1,
            RexUnknownAs.FALSE),
        hasRex("IS FALSE(AND(IS NOT NULL($0), AND(>=($0, 0), <=($0, 100))))"));
  }

  private <C extends Comparable<C>> RexNode search(RexNode operand,
      Sarg<C> sarg) {
    return rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, operand,
        rexBuilder.makeSearchArgumentLiteral(sarg, operand.getType()));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8054">[CALCITE-8054]
   * RexUtil.expandSearch does not expand a SEARCH in the operand of a
   * SEARCH</a>. */
  @Test void testExpandSearchInSearchOperand() {
    final RexNode ref = input(tInt(true), 0);
    final RangeSet<BigDecimal> zeroTo100 =
        ImmutableRangeSet.of(Range.closed(BigDecimal.ZERO, new BigDecimal(100)));
    // "x IS NOT FALSE", that is, Sarg[(-∞..false), (false..+∞); NULL AS TRUE]
    final Sarg<Boolean> notFalse =
        Sarg.of(RexUnknownAs.TRUE,
            ImmutableRangeSet.of(Range.singleton(false)).complement());

    // (a BETWEEN 0 AND 100) IS NOT FALSE, where a is $0
    final RexNode inner = search(ref, Sarg.of(RexUnknownAs.UNKNOWN, zeroTo100));
    assertThat(RexUtil.expandSearch(rexBuilder, null, search(inner, notFalse)),
        hasRex("OR(IS NULL(AND(>=($0, 0), <=($0, 100))), "
            + "<>(AND(>=($0, 0), <=($0, 100)), false))"));
    // A SEARCH nested two levels deep is expanded too.
    // ((a BETWEEN 0 AND 100) IS NOT FALSE) IS NOT FALSE
    final RexNode twice = search(search(inner, notFalse), notFalse);
    final String twiceExpanded =
        RexUtil.expandSearch(rexBuilder, null, twice).toString();
    assertFalse(twiceExpanded.contains("SEARCH"), twiceExpanded);

    // The operand of a SEARCH is a value, so the inner SEARCH keeps its
    // 'IS NOT NULL' guard even in a context that treats UNKNOWN as FALSE.
    // With $0 = NULL the inner SEARCH is FALSE, so the outer one is FALSE;
    // without the guard the inner one would be UNKNOWN, and the outer TRUE.
    // (a IS NOT NULL AND a BETWEEN 0 AND 100) IS NOT FALSE
    final RexNode outer =
        search(search(ref, Sarg.of(RexUnknownAs.FALSE, zeroTo100)), notFalse);
    final RexNode expanded =
        RexUtil.expandSearch(rexBuilder, null, outer, -1, RexUnknownAs.FALSE);
    assertThat(expanded,
        hasRex("OR(IS NULL(AND(IS NOT NULL($0), AND(>=($0, 0), <=($0, 100)))), "
            + "<>(AND(IS NOT NULL($0), AND(>=($0, 0), <=($0, 100))), false))"));
    final Map<RexNode, Comparable> nullInput =
        ImmutableMap.of(ref, NullSentinel.INSTANCE);
    assertThat(RexInterpreter.evaluate(outer, nullInput), is(false));
    assertThat(RexInterpreter.evaluate(expanded, nullInput), is(false));
  }

  /** Checks that expanding a SEARCH in the operand of a SEARCH preserves
   * three-valued logic, for every combination of outer context and input
   * value, including when the operand contains a NOT(SEARCH(...)). */
  @Test void testExpandSearchInSearchOperandEquivalence() {
    final RexNode ref = input(tInt(true), 0);
    final RangeSet<BigDecimal> zeroTo100 =
        ImmutableRangeSet.of(Range.closed(BigDecimal.ZERO, new BigDecimal(100)));
    final Sarg<Boolean> notFalse =
        Sarg.of(RexUnknownAs.TRUE,
            ImmutableRangeSet.of(Range.singleton(false)).complement());
    final RexNode inner =
        search(ref, Sarg.of(RexUnknownAs.FALSE, zeroTo100));
    // (a IS NOT NULL AND a BETWEEN 0 AND 100) IS NOT FALSE, where a is $0
    final RexNode outer = search(inner, notFalse);
    // (NOT (a IS NOT NULL AND a BETWEEN 0 AND 100)) IS NOT FALSE
    final RexNode notOperand =
        search(rexBuilder.makeCall(SqlStdOperatorTable.NOT, inner), notFalse);
    final List<Comparable> values =
        ImmutableList.of(-1, 0, 50, 100, 101, NullSentinel.INSTANCE);

    for (RexUnknownAs unknownAs : RexUnknownAs.values()) {
      for (RexNode original : ImmutableList.of(outer, notOperand)) {
        final RexNode expanded =
            RexUtil.expandSearch(rexBuilder, null, original, -1, unknownAs);
        assertFalse(expanded.toString().contains("SEARCH"),
            "context " + unknownAs + ": " + expanded);
        for (Comparable value : values) {
          final Map<RexNode, Comparable> input = ImmutableMap.of(ref, value);
          assertThat("context " + unknownAs + ", input " + value,
              RexInterpreter.evaluate(expanded, input),
              is(RexInterpreter.evaluate(original, input)));
        }
      }
    }
  }

  @Test void testInterpreter() {
    assertThat(eval(trueLiteral), is(true));
    assertThat(eval(nullInt), is(NullSentinel.INSTANCE));
    assertThat(eval(eq(nullInt, nullInt)),
        is(NullSentinel.INSTANCE));
    assertThat(eval(eq(this.trueLiteral, nullInt)),
        is(NullSentinel.INSTANCE));
    assertThat(eval(eq(falseLiteral, trueLiteral)),
        is(false));
    assertThat(eval(ne(falseLiteral, trueLiteral)),
        is(true));
    assertThat(eval(ne(falseLiteral, nullInt)),
        is(NullSentinel.INSTANCE));
    assertThat(eval(and(this.trueLiteral, falseLiteral)),
        is(false));
  }

  @Test void testIsNullRecursion() {
    // make sure that simplification is visiting below isX expressions
    checkSimplify(
        isNull(or(coalesce(nullBool, trueLiteral), falseLiteral)),
        "false");
  }

  @Test void testRedundantIsTrue() {
    checkSimplify2(
        isTrue(isTrue(vBool())),
        "IS TRUE(?0.bool0)",
        "?0.bool0");
  }

  @Test void testRedundantIsFalse() {
    checkSimplify2(
        isTrue(isFalse(vBool())),
        "IS FALSE(?0.bool0)",
        "NOT(?0.bool0)");
  }

  @Test void testRedundantIsNotTrue() {
    checkSimplify3(
        isNotFalse(isNotTrue(vBool())),
        "IS NOT TRUE(?0.bool0)",
        "IS NOT TRUE(?0.bool0)",
        "NOT(?0.bool0)");
  }

  @Test void testRedundantIsNotFalse() {
    checkSimplify3(
        isNotFalse(isNotFalse(vBool())),
        "IS NOT FALSE(?0.bool0)",
        "IS NOT FALSE(?0.bool0)",
        "?0.bool0");
  }

  @Test void testSimplifyIsTrue() {
    final RexNode ref = input(tVarchar(true, 10), 0);
    checkSimplify(isTrue(like(ref, literal("%"))), "IS NOT NULL($0)");
  }

  /** Unit tests for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7542">[CALCITE-7542]
   * RexCall.isAlwaysTrue()/isAlwaysFalse() incorrectly returns true
   * for CAST(boolean AS non-boolean)</a>. */
  @Test void testIsAlwaysTrueCastBooleanToInteger() {
    // CAST(TRUE AS INTEGER) is not a boolean expression; isAlwaysTrue() must be false.
    final RexNode castTrueToInt = abstractCast(trueLiteral, tInt());
    assertThat("CAST(TRUE AS INTEGER).isAlwaysTrue()",
        castTrueToInt.isAlwaysTrue(), is(false));
    assertThat("CAST(TRUE AS INTEGER).isAlwaysFalse()",
        castTrueToInt.isAlwaysFalse(), is(false));
  }

  @Test void testIsAlwaysFalseCastBooleanToInteger() {
    // CAST(FALSE AS INTEGER) is not a boolean expression; isAlwaysFalse() must be false.
    final RexNode castFalseToInt = abstractCast(falseLiteral, tInt());
    assertThat("CAST(FALSE AS INTEGER).isAlwaysFalse()",
        castFalseToInt.isAlwaysFalse(), is(false));
    assertThat("CAST(FALSE AS INTEGER).isAlwaysTrue()",
        castFalseToInt.isAlwaysTrue(), is(false));
  }

  @Test void testIsAlwaysTrueCastBooleanToBoolean() {
    // CAST(TRUE AS BOOLEAN) preserves the always-true property.
    final RexNode castTrueToBool = abstractCast(trueLiteral, tBool());
    assertThat("CAST(TRUE AS BOOLEAN).isAlwaysTrue()",
        castTrueToBool.isAlwaysTrue(), is(true));
  }

  @Test void testIsAlwaysFalseCastBooleanToBoolean() {
    // CAST(FALSE AS BOOLEAN) preserves the always-false property.
    final RexNode castFalseToBool = abstractCast(falseLiteral, tBool());
    assertThat("CAST(FALSE AS BOOLEAN).isAlwaysFalse()",
        castFalseToBool.isAlwaysFalse(), is(true));
  }

  @Test void testIsAlwaysTrueFalseCastNonBooleanCallToBoolean() {
    // CAST(1 + 1 AS BOOLEAN): the inner operand is a non-literal, non-boolean
    // RexCall. isAlwaysTrue()/isAlwaysFalse() must safely return false on the
    // recursive call rather than crashing — the contract is "ask freely, get
    // a safe false for non-boolean expressions," matching RexLiteral and the
    // RexNode base class.
    final RexNode castIntExprToBool = abstractCast(plus(literal(1), literal(1)), tBool());
    assertThat("CAST(1 + 1 AS BOOLEAN).isAlwaysTrue()",
        castIntExprToBool.isAlwaysTrue(), is(false));
    assertThat("CAST(1 + 1 AS BOOLEAN).isAlwaysFalse()",
        castIntExprToBool.isAlwaysFalse(), is(false));
  }

  /** Unit tests for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2438">[CALCITE-2438]
   * RexCall#isAlwaysTrue returns incorrect result</a>. */
  @Test void testIsAlwaysTrueAndFalseXisNullisNotNullisFalse() {
    // "((x IS NULL) IS NOT NULL) IS FALSE" -> false
    checkIs(isFalse(isNotNull(isNull(vBool()))), false);
  }

  @Test void testIsAlwaysTrueAndFalseNotXisNullisNotNullisFalse() {
    // "(NOT ((x IS NULL) IS NOT NULL)) IS FALSE" -> true
    checkIs(isFalse(not(isNotNull(isNull(vBool())))), true);
  }

  @Test void testIsAlwaysTrueAndFalseXisNullisNotNullisTrue() {
    // "((x IS NULL) IS NOT NULL) IS TRUE" -> true
    checkIs(isTrue(isNotNull(isNull(vBool()))), true);
  }

  @Test void testIsAlwaysTrueAndFalseNotXisNullisNotNullisTrue() {
    // "(NOT ((x IS NULL) IS NOT NULL)) IS TRUE" -> false
    checkIs(isTrue(not(isNotNull(isNull(vBool())))), false);
  }

  @Test void testIsAlwaysTrueAndFalseNotXisNullisNotNullisNotTrue() {
    // "(NOT ((x IS NULL) IS NOT NULL)) IS NOT TRUE" -> true
    checkIs(isNotTrue(not(isNotNull(isNull(vBool())))), true);
  }

  @Test void testIsAlwaysTrueAndFalseXisNullisNotNull() {
    // "(x IS NULL) IS NOT NULL" -> true
    checkIs(isNotNull(isNull(vBool())), true);
  }

  @Test void testIsAlwaysTrueAndFalseXisNotNullisNotNull() {
    // "(x IS NOT NULL) IS NOT NULL" -> true
    checkIs(isNotNull(isNotNull(vBool())), true);
  }

  @Test void testIsAlwaysTrueAndFalseXisNullisNull() {
    // "(x IS NULL) IS NULL" -> false
    checkIs(isNull(isNull(vBool())), false);
  }

  @Test void testIsAlwaysTrueAndFalseXisNotNullisNull() {
    // "(x IS NOT NULL) IS NULL" -> false
    checkIs(isNull(isNotNull(vBool())), false);
  }

  @Test void testIsAlwaysTrueAndFalseXisNullisNotNullisNotFalse() {
    // "((x IS NULL) IS NOT NULL) IS NOT FALSE" -> true
    checkIs(isNotFalse(isNotNull(isNull(vBool()))), true);
  }

  @Test void testIsAlwaysTrueAndFalseXisNullisNotNullisNotTrue() {
    // "((x IS NULL) IS NOT NULL) IS NOT TRUE" -> false
    checkIs(isNotTrue(isNotNull(isNull(vBool()))), false);
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2842">[CALCITE-2842]
   * Computing digest of IN expressions leads to Exceptions</a>. */
  @Test void testInDigest() {
    RexNode e = in(vInt(), literal(1), literal(2));
    assertThat(e, hasToString("SEARCH(?0.int0, Sarg[1, 2])"));
  }

  /** Tests that {@link #in} does not generate SEARCH if any of the arguments
   * are not literals. */
  @Test void testInDigest2() {
    RexNode e = in(vInt(0), literal(1), plus(literal(2), vInt(1)));
    assertThat(e,
        hasToString("OR(=(?0.int0, 1), =(?0.int0, +(2, ?0.int1)))"));
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3192">[CALCITE-3192]
   * Simplify OR incorrectly weaks condition</a>. */
  @Test void testOrSimplificationNotWeakensCondition() {
    // "1 < a or (a < 3 and b)" can't be simplified if a is nullable.
    checkSimplifyUnchanged(
        or(
            lt(literal(1), vInt()),
            and(
                lt(vInt(), literal(3)),
                vBoolNotNull(2))));
  }

  @Test void testIsNullSimplificationWithUnaryPlus() {
    RexNode expr =
        isNotNull(coalesce(unaryPlus(vInt(1)), vIntNotNull(0)));
    RexNode s = simplify.simplifyUnknownAs(expr, RexUnknownAs.UNKNOWN);

    assertThat(expr.isAlwaysTrue(), is(true));
    assertThat(s, is(trueLiteral));
  }

  @Test void testIsNullSimplificationWithIsDistinctFrom() {
    RexNode expr =
        isNotNull(
            case_(vBool(),
                isDistinctFrom(falseLiteral, vBoolNotNull(0)),
                vBoolNotNull(2)));
    RexNode s = simplify.simplifyUnknownAs(expr, RexUnknownAs.UNKNOWN);

    assertThat(expr.isAlwaysTrue(), is(true));
    assertThat(s, is(trueLiteral));
  }

  @Test void testSimplifyCastUnaryMinus() {
    RexNode expr =
        isNull(ne(unaryMinus(cast(unaryMinus(vIntNotNull(1)), nullable(tInt()))), vIntNotNull(1)));
    RexNode s = simplify.simplifyUnknownAs(expr, RexUnknownAs.UNKNOWN);

    assertThat(s, is(falseLiteral));
  }

  @Test void testSimplifyMeasure() {
    // m2v directly applied to v2m
    checkSimplify(m2v(v2m(literal(1))), "1");
    // m2v's operand contains v2m; not simplified
    checkSimplifyUnchanged(m2v(plus(literal(2), v2m(literal(1)))));
    // expression contains m2v directly applied to v2m; simplified
    checkSimplify(plus(literal(2), m2v(v2m(literal(1)))), "+(2, 1)");
    // "m2v(v2m(count(*))" -> "count(*) over (rows current row)"
    final RelDataType bigintType = typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RexCall countCall =
        new RexCall(bigintType, SqlStdOperatorTable.COUNT, ImmutableList.of());
    checkSimplify(m2v(v2m(countCall)), "COUNT() OVER (ROWS CURRENT ROW)");
    // "m2v(v2m(sum($0))" -> "sum($0) over (rows current row)"
    final RexInputRef i0 = rexBuilder.makeInputRef(bigintType, 0);
    final RexCall sumCall =
        new RexCall(bigintType, SqlStdOperatorTable.SUM, ImmutableList.of(i0));
    checkSimplify(m2v(v2m(sumCall)), "SUM($0) OVER (ROWS CURRENT ROW)");
  }

  @Test void testSimplifyUnaryMinus() {
    RexNode origExpr = vIntNotNull(1);
    RexNode expr = unaryMinus(unaryMinus(origExpr));
    RexNode simplifiedExpr = simplify.simplifyUnknownAs(expr, RexUnknownAs.UNKNOWN);
    assertThat(simplifiedExpr, is(origExpr));
  }

  @Test void testSimplifyUnaryPlus() {
    RexNode origExpr = vIntNotNull(1);
    RexNode expr = unaryPlus(origExpr);
    RexNode simplifiedExpr = simplify.simplifyUnknownAs(expr, RexUnknownAs.UNKNOWN);
    assertThat(simplifiedExpr, is(origExpr));
  }

  @Test void testSimplifyRangeWithMultiPredicates() {
    final RexNode ref = input(tInt(), 0);
    RelOptPredicateList relOptPredicateList =
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(gt(ref, literal(1)), le(ref, literal(5))));
    checkSimplifyFilter(gt(ref, literal(9)), relOptPredicateList, "false");
  }

  @Test void testSimplifyNotEqual() {
    final RexNode ref = input(tInt(), 0);
    RelOptPredicateList relOptPredicateList =
        RelOptPredicateList.of(rexBuilder,
            ImmutableList.of(eq(ref, literal(9))));
    checkSimplifyFilter(ne(ref, literal(9)), relOptPredicateList, "false");
    checkSimplifyFilter(ne(ref, literal(5)), relOptPredicateList, "true");

    final RexNode refNullable = input(tInt(true), 0);
    checkSimplifyFilter(ne(refNullable, literal(9)), relOptPredicateList,
        "false");
    checkSimplifyFilter(ne(refNullable, literal(5)), relOptPredicateList,
        "true");
  }

  /** Tests
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4094">[CALCITE-4094]
   * RexSimplify should simplify more always true OR expressions</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7088">[CALCITE-7088]
   * Multiple consecutive '%' in the string matched by LIKE should simplify to a single '%'</a>,
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7153">[CALCITE-7153]
   * Mixed wildcards of _ and % need to be simplified in LIKE operator</a>.
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7578">[CALCITE-7578]
   * LIKE with empty ESCAPE might fail with StringIndexOutOfBoundsException</a>.
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7588">[CALCITE-7588]
   * LIKE with ESCAPE symbols containing wildcards fails</a>.
   * */
  @Test void testSimplifyLike() {
    final RexNode ref = input(tVarchar(true, 10), 0);
    checkSimplify3(like(ref, literal("%")),
        "OR(null, IS NOT NULL($0))", "IS NOT NULL($0)", "true");
    checkSimplify3(like(ref, literal("%%%")),
        "OR(null, IS NOT NULL($0))", "IS NOT NULL($0)", "true");
    checkSimplify3(like(ref, literal("%"), literal("#")),
        "OR(null, IS NOT NULL($0))", "IS NOT NULL($0)", "true");
    checkSimplify3(
        or(like(ref, literal("%")),
            like(ref, literal("% %"))),
        "OR(null, IS NOT NULL($0), LIKE($0, '% %'))",
        "OR(IS NOT NULL($0), LIKE($0, '% %'))", "true");
    checkSimplify(or(isNull(ref), like(ref, literal("%"))),
        "true");
    checkSimplify(or(isNull(ref), like(ref, literal("%%"))),
        "true");
    checkSimplify(or(isNull(ref), like(ref, literal("%"), literal("#"))),
        "true");
    checkSimplifyUnchanged(like(ref, literal("%A")));

    RexCall simplifyLike = (RexCall) simplify.simplify(like(ref, literalVarchar("%%A")));
    assertThat(simplifyLike.getOperands().get(1).getType().getSqlTypeName().name(), is("VARCHAR"));

    simplifyLike = (RexCall) simplify.simplify(like(ref, literal("%%A")));
    assertThat(simplifyLike.getOperands().get(1).getType().getSqlTypeName().name(), is("CHAR"));

    checkSimplify(like(ref, literal("%%A")), "LIKE($0, '%A')");
    checkSimplify(like(ref, literal("%%%_A%%B%%")), "LIKE($0, '_%A%B%')");
    checkSimplify(like(ref, literal("%%A%%%")), "LIKE($0, '%A%')");
    checkSimplify(like(ref, literal("%%\\%%A\\%%%%%")), "LIKE($0, '%\\%%A\\%%')");
    checkSimplify(like(ref, literal("%%A"), literal("#")), "LIKE($0, '%A', '#')");
    checkSimplify(like(ref, literal("%%#%%A%%"), literal("#")),
        "LIKE($0, '%#%%A%', '#')");
    checkSimplify(like(ref, literal("AA%__%BB%_CC")),
        "LIKE($0, 'AA__%BB_%CC')");
    checkSimplify(like(ref, literal("%%__%AA%_BB")),
        "LIKE($0, '__%AA_%BB')");
    checkSimplify(like(ref, literal("AA\\%%___%BB%%%___%CC")),
        "LIKE($0, 'AA\\%___%BB___%CC')");
    checkSimplify(like(ref, literal("AA#%%___%BB%%%___%CC")),
        "LIKE($0, 'AA#___%BB___%CC')");
    checkSimplify(like(ref, literal("AA#%%___%BB%%%___%CC"), literal("#")),
        "LIKE($0, 'AA#%___%BB___%CC', '#')");
    // odd number of '#', the next % would not be simplified
    checkSimplify(like(ref, literal("AA###%%___%BB%%%___%CC"), literal("#")),
        "LIKE($0, 'AA###%___%BB___%CC', '#')");
    checkSimplify(like(ref, literal("AA\\\\\\%%___%BB%%%___%CC")),
        "LIKE($0, 'AA\\\\\\%___%BB___%CC')");
    // even number of '#', the next % would be simplified
    checkSimplify(like(ref, literal("AA##%%___%BB%%%___%CC"), literal("#")),
        "LIKE($0, 'AA##___%BB___%CC', '#')");
    checkSimplify(like(ref, literal("AA\\\\\\\\%%___%BB%%%___%CC")),
        "LIKE($0, 'AA\\\\\\\\___%BB___%CC')");
    checkSimplify(like(ref, literal("%%#%#%A%%"), literal("#")),
        "LIKE($0, '%#%#%A%', '#')");
    checkSimplify(like(ref, literal("###%%#%#%A%%##%%%"), literal("#")),
        "LIKE($0, '###%%#%#%A%##%', '#')");
    checkSimplify(like(ref, literal("###%%#%#%A#%%%#%A%%###%%%"), literal("#")),
        "LIKE($0, '###%%#%#%A#%%#%A%###%%', '#')");
    checkSimplifyUnchanged(like(ref, literal("A"), literal("#")));
    checkSimplifyUnchanged(like(ref, literal("%A"), literal("#")));
    checkSimplifyUnchanged(like(ref, literal("TE%_ST"), literal("%")));
    checkSimplifyUnchanged(like(ref, literal("TE%%ST"), literal("%")));
    checkSimplifyUnchanged(like(ref, literal("a%_b%%c"), literal("%")));
    checkSimplifyUnchanged(like(ref, literal("%_%%A%_"), literal("%")));
    // escape char equal to the '_' wildcard. '%E__S%' ESCAPE '_' is a literal '_'.
    checkSimplifyUnchanged(like(ref, literal("%E__S%"), literal("_")));
    checkSimplifyUnchanged(like(ref, literal("TE_%ST"), literal("_")));
    checkSimplifyUnchanged(like(ref, literal("a_%b__c"), literal("_")));

    // As above, but ref is NOT NULL
    final RexNode refMandatory = vVarcharNotNull(0);
    checkSimplify(like(refMandatory, literal("%")), "true");
    checkSimplify(
        or(like(refMandatory, literal("%")),
            like(refMandatory, literal("% %"))), "true");

    // NOT LIKE and NOT SIMILAR TO are not allowed in Rex land
    try {
      rexBuilder.makeCall(SqlStdOperatorTable.NOT_LIKE, ref, literal("%"));
    } catch (AssertionError e) {
      assertThat(e.getMessage(), is("unsupported negated operator NOT LIKE"));
    }
    try {
      rexBuilder.makeCall(SqlStdOperatorTable.NOT_SIMILAR_TO, ref, literal("%"));
    } catch (AssertionError e) {
      assertThat(e.getMessage(),
          is("unsupported negated operator NOT SIMILAR TO"));
    }

    // NOT(LIKE)
    checkSimplify3(not(like(ref, literal("%"))),
        "NOT(OR(null, IS NOT NULL($0)))", "false", "NOT(IS NOT NULL($0))");
    // SIMILAR TO is not optimized
    checkSimplifyUnchanged(
        rexBuilder.makeCall(SqlStdOperatorTable.SIMILAR_TO, ref, literal("%")));
    // NOT(SIMILAR TO) is not optimized
    checkSimplifyUnchanged(
        not(rexBuilder.makeCall(SqlStdOperatorTable.SIMILAR_TO, ref, literal("%"))));

    try {
      // Empty ESCAPE
      checkSimplifyUnchanged(like(ref, literal("a"), literal("")));
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          containsString("Invalid escape character ''"));
    }
  }

  @Test void testSimplifyNullCheckInFilter() {
    final RexNode iRef = input(tInt(true), 0);
    final RexNode vRef = input(tVarchar(true, 10), 1);
    final RexNode iRef2 = input(tInt(true), 2);
    final RexNode vRef2 = input(tVarchar(true, 10), 3);
    final RexNode fieldRef = vVarchar();

    // CAST(x) > 1 AND x IS NOT NULL
    RelDataType longType =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.BIGINT), false);
    checkSimplifyFilter(and(isNotNull(iRef), gt(cast(iRef, longType), literal(BigDecimal.ONE))),
        ">(CAST($0):BIGINT NOT NULL, 1)");

    // LIKE
    checkSimplifyFilter(and(isNotNull(vRef), like(vRef, literal("%hello%"))),
        "LIKE($1, '%hello%')");

    // LIKE on field ref
    checkSimplifyFilter(and(isNotNull(fieldRef), like(fieldRef, literal("%hello%"))),
        "LIKE(?0.varchar0, '%hello%')");

    // NOT LIKE
    checkSimplifyFilter(and(isNotNull(vRef), not(like(vRef, literal("%hello%")))),
        "NOT(LIKE($1, '%hello%'))");

    // OR(LIKE, LIKE)
    checkSimplifyFilter(
        and(isNotNull(vRef),
            or(like(vRef, literal("%hello%")), like(vRef, literal("%bye%")))),
        "OR(LIKE($1, '%hello%'), LIKE($1, '%bye%'))");

    // SIMILAR TO
    checkSimplifyFilter(and(isNotNull(vRef), similar(vRef, literal("%hello%"))),
        "SIMILAR TO($1, '%hello%')");

    // Arithmetic expression compared to value and checked for not null
    checkSimplifyFilter(and(isNotNull(mul(iRef, iRef2)), gt(mul(iRef, iRef2), literal(10))),
        ">(*($0, $2), 10)");

    // COALESCE: not simplified because expression is not strong
    checkSimplifyFilter(and(isNotNull(vRef2), coalesce(vRef, vRef2)),
        "AND(COALESCE($1, $3), IS NOT NULL($3))");

    // Not simplified because expression is not strong
    checkSimplifyFilter(
        and(isNotNull(vRef),
            or(like(vRef, literal("%hello%")), like(vRef2, literal("%bye%")))),
        "AND(OR(LIKE($1, '%hello%'), LIKE($3, '%bye%')), IS NOT NULL($1))");
  }

  @Test void testSimplifyNonDeterministicFunction() {
    final SqlOperator ndc =
        SqlBasicFunction.create("NDC", ReturnTypes.BOOLEAN,
            OperandTypes.VARIADIC).withDeterministic(false);
    final RexNode call1 = rexBuilder.makeCall(ndc);
    final RexNode call2 = rexBuilder.makeCall(ndc);
    final RexNode expr = eq(call1, call2);
    checkSimplifyUnchanged(expr);
  }

  /** An operator that overrides the {@link #getStrongPolicyInference}
   * method. */
  private static class SqlSpecialOperatorWithPolicy extends SqlSpecialOperator {
    private final Strong.Policy policy;
    private SqlSpecialOperatorWithPolicy(String name, SqlKind kind, int prec, boolean leftAssoc,
        SqlReturnTypeInference returnTypeInference, SqlOperandTypeInference operandTypeInference,
        SqlOperandTypeChecker operandTypeChecker, Strong.Policy policy) {
      super(name, kind, prec, leftAssoc, returnTypeInference, operandTypeInference,
          operandTypeChecker);
      this.policy = policy;
    }
    @Override public Supplier<Strong.Policy> getStrongPolicyInference() {
      return () -> policy;
    }
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4094">[CALCITE-4094]
   * Allow SqlUserDefinedFunction to define an optional Strong.Policy</a>. */
  @Test void testSimplifyFunctionWithStrongPolicy() {
    final SqlOperator op =
        new SqlSpecialOperator("OP1", SqlKind.OTHER_FUNCTION, 0, false,
            ReturnTypes.BOOLEAN, null, null);
    // Operator with no Strong.Policy defined: no simplification can be made
    checkSimplifyUnchanged(rexBuilder.makeCall(op, vInt()));
    checkSimplifyUnchanged(rexBuilder.makeCall(op, vIntNotNull()));
    checkSimplifyUnchanged(rexBuilder.makeCall(op, nullInt));

    final SqlOperator opPolicyAsIs =
        new SqlSpecialOperatorWithPolicy("OP2", SqlKind.OTHER_FUNCTION, 0,
            false, ReturnTypes.BOOLEAN, null, null, Strong.Policy.AS_IS) {
        };
    // Operator with Strong.Policy.AS_IS but not safe: no simplification can be made
    checkSimplifyUnchanged(rexBuilder.makeCall(opPolicyAsIs, vInt()));
    checkSimplifyUnchanged(rexBuilder.makeCall(opPolicyAsIs, vIntNotNull()));
    checkSimplifyUnchanged(rexBuilder.makeCall(opPolicyAsIs, nullInt));

    final SqlOperator opPolicyAny =
        new SqlSpecialOperatorWithPolicy("OP3", SqlKind.OTHER_FUNCTION, 0,
            false, ReturnTypes.BOOLEAN, null, null, Strong.Policy.ANY) {
          @Override public Boolean isSafeOperator() {
            return true;
          }
        };
    // Operator with Strong.Policy.ANY: simplification possible with null parameter
    checkSimplifyUnchanged(rexBuilder.makeCall(opPolicyAny, vInt()));
    checkSimplifyUnchanged(rexBuilder.makeCall(opPolicyAny, vIntNotNull()));
    checkSimplify3(rexBuilder.makeCall(opPolicyAny, nullInt),
        "null:BOOLEAN", "false", "true");
    // Operator with not safe operand: no simplification can be made
    checkSimplifyUnchanged(
        rexBuilder.makeCall(opPolicyAny,
            rexBuilder.makeCall(SqlStdOperatorTable.DIVIDE, vIntNotNull(), vIntNotNull())));
  }

  @Test void testSimplifyVarbinary() {
    checkSimplifyUnchanged(cast(cast(vInt(), tVarchar(true, 100)), tVarbinary(true)));
  }

  @Test void testSimplifySimpleArithmetic() {
    RexNode a = vIntNotNull(1);
    RexNode zero = literal(0);
    RexNode one = literal(1);

    RexNode b = vDecimalNotNull(2);
    RexNode half = literal(new BigDecimal(0.5), b.getType());

    checkSimplify(add(a, zero), "?0.notNullInt1");
    checkSimplify(add(zero, a), "?0.notNullInt1");
    checkSimplify(add(a, nullInt), "null:INTEGER");
    checkSimplify(add(nullInt, a), "null:INTEGER");

    checkSimplify(sub(a, zero), "?0.notNullInt1");
    checkSimplify(sub(a, nullInt), "null:INTEGER");

    checkSimplify(mul(a, one), "?0.notNullInt1");
    checkSimplify(mul(one, a), "?0.notNullInt1");
    checkSimplify(mul(a, nullInt), "null:INTEGER");
    checkSimplify(mul(nullInt, a), "null:INTEGER");

    checkSimplify(div(a, one), "?0.notNullInt1");
    checkSimplify(div(nullInt, one), "null:INTEGER");
    checkSimplify(div(a, nullInt), "null:INTEGER");
    checkSimplify(div(zero, nullInt), "null:INTEGER");
    checkSimplify(div(nullInt, zero), "null:INTEGER");

    checkSimplify(add(b, half), "?0.notNullDecimal2");

    checkSimplify(add(zero, sub(nullInt, nullInt)), "null:INTEGER");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7725">[CALCITE-7725]
   * Review safety of checked arithmetic operators</a>. */
  @Test void testSimplifyCheckedArithmetic() {
    final RexNode a = vIntNotNull(1);
    final RexNode b = vIntNotNull(2);
    final RexNode checkedMul =
        rexBuilder.makeCall(SqlStdOperatorTable.CHECKED_MULTIPLY, a, b);

    // Unchecked arithmetic wraps around, so it never throws
    checkSimplify(isNotNull(mul(a, b)), "true");
    checkSimplify(add(mul(a, b), nullInt), "null:INTEGER");

    // Checked arithmetic throws on overflow
    checkSimplifyUnchanged(isNotNull(checkedMul));
    checkSimplifyUnchanged(
        rexBuilder.makeCall(SqlStdOperatorTable.CHECKED_PLUS, checkedMul, nullInt));

    // A checked operation with a NULL operand is never performed, hence safe
    checkSimplify(
        rexBuilder.makeCall(SqlStdOperatorTable.CHECKED_PLUS, a, nullInt),
        "null:INTEGER");
  }

  @Test void testSimplifyCastWithConstantReduction() {
    RexNode dateStr = literal("2020-10-30");
    RelDataType nullableDateType =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.DATE), true);
    RexNode cast = rexBuilder.makeCast(nullableDateType, dateStr);
    checkSimplify(cast, "2020-10-30");
  }

  /** Unit test for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7215">[CALCITE-7215]
   * RexSimplify should simplify SEARCH with complex operand</a>. */
  @Test void testSimplifySearch() {
    final RexNode ref = input(tInt(), 0);
    RexNode operand =
        div(ref, case_(case_(eq(ref, literal(1)), trueLiteral, trueLiteral), literal(5), nullInt));

    // SEARCH(/($0, CASE(CASE(=($0, 1), true, true), 5, null:INTEGER)), Sarg[1, 2, 3])
    RexNode search = in(operand, literal(1), literal(2), literal(3));

    checkSimplify(search, "SEARCH(/($0, 5), Sarg[1, 2, 3])");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8048">[CALCITE-8048]
   * RexSimplify.simplifySearch incorrectly simplifies the operand of SEARCH</a>. */
  @Test void testSimplifySearchOperandWithNullAsTrue() {
    final RexNode a = vIntNotNull();
    final RexNode x = vInt();
    // a BETWEEN -1 AND 2 AND (x = x) IS DISTINCT FROM FALSE
    final RexNode e =
        and(ge(a, literal(-1)), le(a, literal(2)),
            isDistinctFrom(eq(x, x), falseLiteral));
    final RexNode once = simplify.simplifyUnknownAs(e, RexUnknownAs.FALSE);
    // For a NULL x, "x = x" is UNKNOWN and "UNKNOWN IS DISTINCT FROM FALSE"
    // is TRUE: the SEARCH must keep "NULL AS TRUE" for its operand
    assertThat(once,
        hasToString("AND(SEARCH(?0.notNullInt0, Sarg[[-1..2]]), "
            + "SEARCH(OR(null, IS NOT NULL(?0.int0)), "
            + "Sarg[(-∞..false), (false..+∞); NULL AS TRUE]))"));
    // The paranoid simplifier checks that the result is the same
    final RexNode twice = simplify.simplifyUnknownAs(once, RexUnknownAs.FALSE);
    assertThat(twice, hasToString(once.toString()));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8048">[CALCITE-8048]
   * RexSimplify.simplifySearch incorrectly simplifies the operand of SEARCH</a>. */
  @Test void testSimplifyNotSearchKeepsUnknownAs() {
    final RexNode x = vInt();
    final RangeSet<Integer> setAll = ImmutableRangeSet.<Integer>of().complement();
    final Sarg<Integer> sarg = Sarg.of(RexUnknownAs.UNKNOWN, setAll);
    // SEARCH(x, Sarg[=]) is "x = x": TRUE for a non-NULL x, UNKNOWN for a NULL x
    final RexNode search =
        rexBuilder.makeCall(SqlStdOperatorTable.SEARCH, x,
            rexBuilder.makeSearchArgumentLiteral(sarg, x.getType()));
    // NOT (x = x) is FALSE for a non-NULL x, UNKNOWN for a NULL x
    checkSimplify3(not(search), "AND(null, IS NULL(?0.int0))", "false",
        "IS NULL(?0.int0)");
  }
}
