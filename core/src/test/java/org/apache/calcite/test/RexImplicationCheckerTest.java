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
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.plan.RexImplicationChecker;
import org.apache.calcite.plan.VisitorDataContext;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSimplify;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.sql.SqlCollation;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.calcite.util.Util;

import com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

import static org.apache.calcite.test.RexImplicationCheckerFixtures.Fixture;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasToString;

/**
 * Unit tests for {@link RexImplicationChecker}.
 */
public class RexImplicationCheckerTest {
  //~ Instance fields --------------------------------------------------------

  //~ Methods ----------------------------------------------------------------

  // Simple Tests for Operators
  @Test void testSimpleGreaterCond() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RexNode iGt30 = f.gt(f.i, f.literal(30));
    final RexNode iGe30 = f.ge(f.i, f.literal(30));
    final RexNode iGe10 = f.ge(f.i, f.literal(10));
    final RexNode iEq30 = f.eq(f.i, f.literal(30));
    final RexNode iNe10 = f.ne(f.i, f.literal(10));

    f.checkImplies(iGt30, iGt10);
    f.checkNotImplies(iGt10, iGt30);
    f.checkNotImplies(iGt10, iGe30);
    f.checkImplies(iGe30, iGt10);
    f.checkImplies(iEq30, iGt10);
    f.checkNotImplies(iGt10, iEq30);
    f.checkNotImplies(iGt10, iNe10);
    f.checkNotImplies(iGe10, iNe10);
    // identity
    f.checkImplies(iGt10, iGt10);
    f.checkImplies(iGe30, iGe30);
  }

  /** A CASE condition is not a bound on the input. For example, 30 satisfies
   * the comparison but not the CASE predicate, and 5 satisfies only the latter. */
  @Test void testComparisonInCase() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RexNode caseExpr =
        f.rexBuilder.makeCall(SqlStdOperatorTable.CASE,
            f.gt(f.i, f.literal(20)), f.literal(0), f.literal(1));
    final RexNode predicate = f.eq(caseExpr, f.literal(1));
    // i > 10 does not imply (CASE WHEN i > 20 THEN 0 ELSE 1 END) = 1;
    // i = 30 is a counterexample
    f.checkNotImplies(iGt10, predicate);
    // (CASE WHEN i > 20 THEN 0 ELSE 1 END) = 1 does not imply i > 10;
    // i = 5 is a counterexample
    f.checkNotImplies(predicate, iGt10);
    // (CASE WHEN i > 20 THEN 0 ELSE 1 END) = 1 AND i > 10 implies i > 5
    f.checkImplies(f.and(predicate, iGt10), f.gt(f.i, f.literal(5)));
  }

  /** A comparison that is an operand of another comparison is not a bound on
   * the input. */
  @Test void testComparisonAsOperandOfComparison() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RexNode lgGt5 = f.gt(f.lg, f.longLiteral(5));
    // (i > 10) = (lg > 5) does not imply i > 5;
    // i = 0, lg = 0 is a counterexample
    f.checkNotImplies(f.eq(iGt10, lgGt5), f.gt(f.i, f.literal(5)));
    // (i > 10) > FALSE is i > 10; it does not imply i < 15
    f.checkNotImplies(f.gt(iGt10, f.rexBuilder.makeLiteral(false)),
        f.lt(f.i, f.literal(15)));
    // (i > 10) >= FALSE holds for any non-null i; it does not imply i < 15
    f.checkNotImplies(f.ge(iGt10, f.rexBuilder.makeLiteral(false)),
        f.lt(f.i, f.literal(15)));
    // (i > 10) < TRUE is i <= 10; it does not imply i > 5
    f.checkNotImplies(f.lt(iGt10, f.rexBuilder.makeLiteral(true)),
        f.gt(f.i, f.literal(5)));
    // TRUE > (i > 10) is i <= 10; it does not imply i > 5
    f.checkNotImplies(f.gt(f.rexBuilder.makeLiteral(true), iGt10),
        f.gt(f.i, f.literal(5)));
  }

  @Test void testSimpleLesserCond() {
    final Fixture f = new Fixture();
    final RexNode iLt10 = f.lt(f.i, f.literal(10));
    final RexNode iLt30 = f.lt(f.i, f.literal(30));
    final RexNode iLe30 = f.le(f.i, f.literal(30));
    final RexNode iLe10 = f.le(f.i, f.literal(10));
    final RexNode iEq10 = f.eq(f.i, f.literal(10));
    final RexNode iNe10 = f.ne(f.i, f.literal(10));

    f.checkImplies(iLt10, iLt30);
    f.checkNotImplies(iLt30, iLt10);
    f.checkImplies(iLt10, iLe30);
    f.checkNotImplies(iLe30, iLt10);
    f.checkImplies(iEq10, iLt30);
    f.checkNotImplies(iLt30, iEq10);
    f.checkNotImplies(iLt10, iEq10);
    f.checkNotImplies(iLt10, iNe10);
    f.checkNotImplies(iLe10, iNe10);
    // identity
    f.checkImplies(iLt10, iLt10);
    f.checkImplies(iLe30, iLe30);
  }

  @Test void testSimpleEq() {
    final Fixture f = new Fixture();
    final RexNode iEq30 = f.eq(f.i, f.literal(30));
    final RexNode iNe10 = f.ne(f.i, f.literal(10));
    final RexNode iNe30 = f.ne(f.i, f.literal(30));

    f.checkImplies(iEq30, iEq30);
    f.checkImplies(iNe10, iNe10);
    f.checkImplies(iEq30, iNe10);
    f.checkNotImplies(iNe10, iEq30);
    f.checkNotImplies(iNe30, iEq30);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7811">[CALCITE-7811]
   * RexImplicationChecker incorrectly proves NOT(x = a) implies (x = a OR x = b)</a>. */
  @Test void testNotOfEqualsDoesNotImplyEqualsOr() {
    final Fixture f = new Fixture();
    final RexNode sEqA = f.eq(f.str, f.charLiteral("a"));
    final RexNode sEqB = f.eq(f.str, f.charLiteral("b"));
    final RexNode sNeA = f.ne(f.str, f.charLiteral("a"));
    final RexNode sNotEqA = f.not(sEqA);
    final RexNode sEqAOrEqB = f.or(sEqA, sEqB);

    f.checkNotImplies(sNeA, sEqAOrEqB);
    f.checkNotImplies(sNotEqA, sEqAOrEqB);
  }

  /** {@code NOT(comparison)} must be rewritten to the equivalent negated comparison
   * for every operator, in either direction. */
  @Test void testNotOfComparison() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RexNode iLe10 = f.le(f.i, f.literal(10));
    final RexNode iLt10 = f.lt(f.i, f.literal(10));
    final RexNode iGe10 = f.ge(f.i, f.literal(10));
    final RexNode iEq10 = f.eq(f.i, f.literal(10));
    final RexNode iNe10 = f.ne(f.i, f.literal(10));

    f.checkImplies(f.not(iGt10), iLe10);
    f.checkImplies(iLe10, f.not(iGt10));
    f.checkImplies(f.not(iLt10), iGe10);
    f.checkImplies(iGe10, f.not(iLt10));
    f.checkImplies(f.not(iNe10), iEq10);
    f.checkImplies(iEq10, f.not(iNe10));

    f.checkImplies(f.not(iLe10), f.gt(f.i, f.literal(5)));
    f.checkImplies(f.gt(f.i, f.literal(20)), f.not(iLe10));
    f.checkImplies(f.not(iGe10), f.lt(f.i, f.literal(20)));
    f.checkImplies(f.lt(f.i, f.literal(5)), f.not(iGe10));

    f.checkImplies(f.not(f.not(iGt10)), iGt10);
    f.checkImplies(iGt10, f.not(f.not(iGt10)));

    final RexNode iGt10AndLt30 = f.and(iGt10, f.lt(f.i, f.literal(30)));
    f.checkNotImplies(f.not(iGt10AndLt30), iLe10);
  }

  // Simple Tests for DataTypes
  @Test void testSimpleDec() {
    final Fixture f = new Fixture();
    final RexNode node1 = f.lt(f.dec, f.floatLiteral(30.9));
    final RexNode node2 = f.lt(f.dec, f.floatLiteral(40.33));

    f.checkImplies(node1, node2);
    f.checkNotImplies(node2, node1);
  }

  @Test void testSimpleBoolean() {
    final Fixture f = new Fixture();
    final RexNode bEqTrue = f.eq(f.bl, f.rexBuilder.makeLiteral(true));
    final RexNode bEqFalse = f.eq(f.bl, f.rexBuilder.makeLiteral(false));

    if (false) {
      // TODO: Need to support false => true
      f.checkImplies(bEqFalse, bEqTrue);
    }
    f.checkNotImplies(bEqTrue, bEqFalse);
  }

  @Test void testSimpleLong() {
    final Fixture f = new Fixture();
    final RexNode xGeBig = f.ge(f.lg, f.longLiteral(324324L));
    final RexNode xGtBigger = f.gt(f.lg, f.longLiteral(324325L));
    final RexNode xGeBigger = f.ge(f.lg, f.longLiteral(324325L));

    f.checkImplies(xGtBigger, xGeBig);
    f.checkImplies(xGtBigger, xGeBigger);
    f.checkImplies(xGeBigger, xGeBig);
    f.checkNotImplies(xGeBig, xGtBigger);
  }

  @Test void testSimpleShort() {
    final Fixture f = new Fixture();
    final RexNode xGe10 = f.ge(f.sh, f.shortLiteral((short) 10));
    final RexNode xGe11 = f.ge(f.sh, f.shortLiteral((short) 11));

    f.checkImplies(xGe11, xGe10);
    f.checkNotImplies(xGe10, xGe11);
  }

  @Test void testSimpleChar() {
    final Fixture f = new Fixture();
    final RexNode xGeB = f.ge(f.ch, f.charLiteral("b"));
    final RexNode xGeA = f.ge(f.ch, f.charLiteral("a"));

    f.checkImplies(xGeB, xGeA);
    f.checkNotImplies(xGeA, xGeB);
  }

  /** SQL CHAR bounds must retain all characters, even when the two
   * literals have the same first character. */
  @Test void testMultiCharacterBound() {
    final Fixture f = new Fixture();
    final RelDataType rowType = f.typeFactory.builder()
        .add("c", SqlTypeName.CHAR, 3).nullable(true).build();
    final RexImplicationChecker checker =
        new RexImplicationChecker(f.rexBuilder, f.executor, rowType);
    final RexNode c = RexInputRef.of(0, rowType);
    final RexNode abc = f.charLiteral("abc");
    final RexNode leAaa = f.le(c, f.charLiteral("aaa"));
    final RexNode leAbc = f.le(c, abc);
    assertThat(checker.implies(leAbc, leAaa), is(false));
    assertThat(checker.implies(leAaa, leAbc), is(true));
    assertThat(checker.implies(f.eq(c, abc), f.ne(c, abc)), is(false));
  }

  /** A comparison tested by {@code = TRUE}, {@code IS TRUE}, {@code = FALSE},
   * {@code IS FALSE} or {@code NOT} still bounds the input. The negated tests
   * bound it with the negated comparison, {@code i <= 10}. */
  @Test void testComparisonUnderBooleanTest() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RexNode isTrue =
        f.eq(iGt10, f.rexBuilder.makeLiteral(true));
    final RexNode isTrueOp =
        f.rexBuilder.makeCall(SqlStdOperatorTable.IS_TRUE, iGt10);
    final RexNode isFalse =
        f.eq(f.rexBuilder.makeLiteral(false), iGt10);
    final RexNode isFalseOp =
        f.rexBuilder.makeCall(SqlStdOperatorTable.IS_FALSE, iGt10);
    final RexNode not = f.not(iGt10);
    final RexNode iGt5 = f.gt(f.i, f.literal(5));
    final RexNode iLt15 = f.lt(f.i, f.literal(15));

    // (i > 10) = TRUE implies i > 5
    f.checkImplies(isTrue, iGt5);
    // (i > 10) IS TRUE implies i > 5
    f.checkImplies(isTrueOp, iGt5);
    // FALSE = (i > 10) implies i < 15
    f.checkImplies(isFalse, iLt15);
    // (i > 10) = TRUE does not imply i < 5
    f.checkNotImplies(isTrue, f.lt(f.i, f.literal(5)));

    // (i > 10) IS FALSE implies i < 15
    f.checkImplies(isFalseOp, iLt15);
    // NOT (i > 10) implies i < 15
    f.checkImplies(not, iLt15);
    // (i > 10) IS FALSE does not imply i > 5
    f.checkNotImplies(isFalseOp, iGt5);
    // NOT (i > 10) does not imply i > 5
    f.checkNotImplies(not, iGt5);
  }

  /** A conjunction tested by {@code = TRUE} or {@code IS TRUE} bounds each
   * of its inputs. */
  @Test void testConjunctionUnderBooleanTest() {
    final Fixture f = new Fixture();
    final RexNode and =
        f.and(f.gt(f.i, f.literal(10)), f.lt(f.lg, f.longLiteral(5)));
    final RexNode andIsTrue =
        f.rexBuilder.makeCall(SqlStdOperatorTable.IS_TRUE, and);
    final RexNode andEqTrue = f.eq(and, f.rexBuilder.makeLiteral(true));
    final RexNode andEqFalse = f.eq(and, f.rexBuilder.makeLiteral(false));

    // (i > 10 AND lg < 5) = TRUE implies i > 5
    f.checkImplies(andEqTrue, f.gt(f.i, f.literal(5)));
    // (i > 10 AND lg < 5) = TRUE implies lg < 10
    f.checkImplies(andEqTrue, f.lt(f.lg, f.longLiteral(10)));
    // (i > 10 AND lg < 5) IS TRUE implies i > 5
    f.checkImplies(andIsTrue, f.gt(f.i, f.literal(5)));
    // (i > 10 AND lg < 5) = FALSE does not imply i > 5;
    // i = 0, lg = 0 is a counterexample
    f.checkNotImplies(andEqFalse, f.gt(f.i, f.literal(5)));
  }

  /** A comparison, or a boolean literal, wrapped in a nullability CAST is
   * still recognized, whereas a cast that changes the type is not. */
  @Test void testCastUnderBooleanTest() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RelDataType nullableBoolean =
        f.typeFactory.createTypeWithNullability(
            f.typeFactory.createSqlType(SqlTypeName.BOOLEAN), true);
    final RexNode castTrue = f.cast(nullableBoolean, f.rexBuilder.makeLiteral(true));
    final RexNode castIGt10 = f.cast(nullableBoolean, iGt10);

    // (i > 10) = CAST(TRUE AS BOOLEAN) implies i > 5
    f.checkImplies(f.eq(iGt10, castTrue), f.gt(f.i, f.literal(5)));
    // CAST(i > 10 AS BOOLEAN) IS TRUE implies i > 5
    f.checkImplies(
        f.rexBuilder.makeCall(SqlStdOperatorTable.IS_TRUE, castIGt10),
        f.gt(f.i, f.literal(5)));

    final RelDataType varchar1 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 1);
    final RelDataType varchar4 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 4);
    final RelDataType varchar5 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 5);
    final RexNode castIGt10Varchar1 = f.cast(varchar1, iGt10);
    final RexNode castTrueVarchar4 = f.cast(varchar4, f.rexBuilder.makeLiteral(true));
    final RexNode castFalseVarchar5 = f.cast(varchar5, f.rexBuilder.makeLiteral(false));

    // CAST(i > 10 AS VARCHAR(1)) <> CAST(TRUE AS VARCHAR(4)) holds for every
    // non-null i, because 'T' and 'F' both differ from 'TRUE';
    // it does not imply i < 15 (i = 20 is a counterexample)
    f.checkNotImplies(f.ne(castIGt10Varchar1, castTrueVarchar4),
        f.lt(f.i, f.literal(15)));
    // NOT (CAST(i > 10 AS VARCHAR(1)) = CAST(TRUE AS VARCHAR(4))) holds for
    // every non-null i; it does not imply i < 15 (i = 20 is a counterexample)
    f.checkNotImplies(f.not(f.eq(castIGt10Varchar1, castTrueVarchar4)),
        f.lt(f.i, f.literal(15)));
    // CAST(i > 10 AS VARCHAR(1)) <> CAST(FALSE AS VARCHAR(5)) holds for every
    // non-null i, because 'T' and 'F' both differ from 'FALSE';
    // it does not imply i > 5 (i = 0 is a counterexample)
    f.checkNotImplies(f.ne(castIGt10Varchar1, castFalseVarchar5),
        f.gt(f.i, f.literal(5)));
  }

  /** String conversions may reorder, truncate or pad comparison operands. */
  @Test void testCastInBinaryComparison() {
    final Fixture f = new Fixture();
    final RelDataType varchar1 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 1);
    final RelDataType varchar20 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 20);
    final RelDataType char5 = f.typeFactory.createSqlType(SqlTypeName.CHAR, 5);

    // Even a lossless cast to VARCHAR changes ordering: 10 >= 2, but '10' < '2'
    // i >= 2 does not imply CAST(i AS VARCHAR(20)) >= '2'
    final RexNode iAsText = f.cast(varchar20, f.i);
    f.checkNotImplies(f.ge(f.i, f.literal(2)), f.ge(iAsText, f.charLiteral("2")));
    // '2' <= CAST(i AS VARCHAR(20)) does not imply i >= 10 (i = 3 is a counterexample)
    f.checkNotImplies(f.le(f.charLiteral("2"), iAsText), f.ge(f.i, f.literal(10)));

    // str = CAST('abc' AS VARCHAR(1)) does not imply str = 'abc' (str = 'a')
    final RexNode truncated =
        f.rexBuilder.makeAbstractCast(varchar1, f.charLiteral("abc"), false);
    f.checkNotImplies(f.eq(f.str, truncated), f.eq(f.str, f.charLiteral("abc")));

    // str = CAST('a' AS CHAR(5)) does not imply str = 'a' (CHAR pads with spaces)
    final RexNode padded = f.rexBuilder.makeAbstractCast(char5, f.charLiteral("a"), false);
    f.checkNotImplies(f.eq(f.str, padded), f.eq(f.str, f.charLiteral("a")));
  }

  @Test void testNarrowingNumericCast() {
    final Fixture f = new Fixture();
    final RelDataType smallint = f.typeFactory.createSqlType(SqlTypeName.SMALLINT);
    final RelDataType real = f.typeFactory.createSqlType(SqlTypeName.REAL);
    final RelDataType doubleType = f.typeFactory.createSqlType(SqlTypeName.DOUBLE);

    // CAST(i AS SMALLINT) = 0 does not imply i = 0 (narrowing cast)
    f.checkNotImplies(f.eq(f.cast(smallint, f.i), f.literal(0)),
        f.eq(f.i, f.literal(0)));

    // CAST(i AS REAL) = 16777216.0 does not imply i = 16777216 (i = 16777217 rounds)
    final RexNode roundedReal = f.rexBuilder.makeApproxLiteral(16777216D, real);
    f.checkNotImplies(f.eq(f.cast(real, f.i), roundedReal),
        f.eq(f.i, f.literal(16777216)));
    // Decline even valid implications when the cast can round other inputs.
    f.checkNotImplies(f.ge(f.cast(real, f.i), f.literal(5)),
        f.ge(f.i, f.literal(3)));
    f.checkNotImplies(f.ge(f.cast(doubleType, f.lg), f.literal(5)),
        f.ge(f.lg, f.literal(3)));
  }

  @Test void testRoundedLiteralCast() {
    final Fixture f = new Fixture();
    final RelDataType real = f.typeFactory.createSqlType(SqlTypeName.REAL);
    // dec = CAST(16777217 AS REAL) implies dec = 16777216.0, not dec = 16777217.0
    final RexNode castRounded = f.cast(real, f.literal(16777217));
    f.checkImplies(f.eq(f.dec, castRounded), f.eq(f.dec, f.floatLiteral(16777216)));
    f.checkNotImplies(f.eq(f.dec, castRounded), f.eq(f.dec, f.floatLiteral(16777217)));

    // Just above the midpoint of two REALs. Converting via DOUBLE would
    // round to the midpoint, and then down to 1 instead of up to the next REAL.
    final RexNode justAbove =
        f.rexBuilder.makeExactLiteral(new BigDecimal("1.0000000596046448"));
    f.checkImplies(f.eq(f.dec, f.cast(real, justAbove)),
        f.eq(f.dec, f.floatLiteral(Math.nextUp(1F))));

    // FLOAT and DOUBLE both round 2^53 + 1 to 2^53.
    for (SqlTypeName name : ImmutableList.of(SqlTypeName.FLOAT, SqlTypeName.DOUBLE)) {
      final RexNode large = f.rexBuilder.makeBigintLiteral(BigDecimal.valueOf(9007199254740993L));
      final RexNode cast =
          f.rexBuilder.makeAbstractCast(f.typeFactory.createSqlType(name), large, false);
      f.checkImplies(f.eq(cast, f.dec), f.eq(f.dec, f.floatLiteral(9007199254740992D)));
      f.checkNotImplies(f.eq(cast, f.dec), f.gt(f.dec, f.floatLiteral(9007199254740992D)));
    }
  }

  @Test void testWideningNumericCast() {
    final Fixture f = new Fixture();
    final RelDataType bigint = f.typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RelDataType real = f.typeFactory.createSqlType(SqlTypeName.REAL);
    final RelDataType doubleType = f.typeFactory.createSqlType(SqlTypeName.DOUBLE);
    final RelDataType dec9 = f.typeFactory.createSqlType(SqlTypeName.DECIMAL, 9, 0);
    final RelDataType dec10 = f.typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 0);

    // Nullability cast on a literal preserves the comparison:
    // i >= CAST(10 AS INTEGER) implies i > 5
    f.checkImplies(f.ge(f.i, f.rexBuilder.makeNullable(f.literal(10))),
        f.gt(f.i, f.literal(5)));

    // Widening REAL -> DOUBLE preserves value and ordering:
    // CAST(fl AS REAL) > CAST(3000 AS REAL) implies CAST(fl AS DOUBLE) > 2000.5
    f.checkImplies(f.gt(f.cast(real, f.fl), f.cast(real, f.literal(3000))),
        f.gt(f.cast(doubleType, f.fl), f.floatLiteral(2000.5)));
    f.checkImplies(f.ge(f.cast(doubleType, f.i), f.literal(5)), f.ge(f.i, f.literal(3)));
    f.checkImplies(f.ge(f.cast(doubleType, f.i), f.floatLiteral(5)), f.ge(f.i, f.literal(3)));

    // Widening INTEGER -> BIGINT or DECIMAL(10, 0) preserves value and ordering:
    // CAST(i AS BIGINT) >= 5 implies i >= 3
    f.checkImplies(f.ge(f.cast(bigint, f.i), f.literal(5)), f.ge(f.i, f.literal(3)));
    // CAST(i AS DECIMAL(10, 0)) >= 5 implies i >= 3
    f.checkImplies(f.ge(f.cast(dec10, f.i), f.literal(5)), f.ge(f.i, f.literal(3)));
    // DECIMAL(9, 0) is too narrow for INTEGER.
    f.checkNotImplies(f.ge(f.cast(dec9, f.i), f.literal(5)), f.ge(f.i, f.literal(3)));
  }

  @Test void testWidenedRealLiteralInConclusion() {
    final Fixture f = new Fixture();
    final RelDataType doubleType = f.typeFactory.createSqlType(SqlTypeName.DOUBLE);
    final RexNode widened = f.cast(doubleType, f.fl);
    // 1111.9 is not a REAL input value, but can be compared as a DOUBLE.
    f.checkImplies(f.le(f.fl, f.literal(500)), f.lt(widened, f.floatLiteral(1111.9)));
    // In the premise, do not substitute the nearest REAL for a DOUBLE bound.
    f.checkNotImplies(f.lt(widened, f.floatLiteral(16777217)),
        f.le(f.fl, f.literal(16777216)));
  }

  @Test void testIntegralLiteralBounds() {
    final Fixture f = new Fixture();
    final RelDataType bigint = f.typeFactory.createSqlType(SqlTypeName.BIGINT);
    final RelDataType dec12Scale1 = f.typeFactory.createSqlType(SqlTypeName.DECIMAL, 12, 1);

    // Out-of-range or fractional literal must not wrap/truncate when bound to INTEGER:
    // CAST(i AS BIGINT) < 3000000000 does not imply i < 0 (i = 1 is a counterexample)
    f.checkNotImplies(f.lt(f.cast(bigint, f.i), f.longLiteral(3000000000L)),
        f.lt(f.i, f.literal(0)));
    // CAST(i AS DECIMAL(12, 1)) < 10.5 does not imply i < 10 (i = 10 is a counterexample)
    final RexNode tenPointFive = f.rexBuilder.makeExactLiteral(new BigDecimal("10.5"));
    f.checkNotImplies(f.lt(f.cast(dec12Scale1, f.i), tenPointFive),
        f.lt(f.i, f.literal(10)));

    // A DECIMAL bound of 10.0 must not bind BIGINT to its unscaled value, 100.
    final RexNode ten = f.rexBuilder.makeExactLiteral(new BigDecimal("10.0"));
    f.checkNotImplies(f.eq(f.lg, ten), f.gt(f.lg, f.longLiteral(50)));
    f.checkImplies(f.eq(f.lg, ten), f.eq(f.lg, f.longLiteral(10)));
  }

  @Test void testVisitorDataContextNumericBounds() {
    final Fixture f = new Fixture();
    final RexNode decimal = f.ref(0, f.typeFactory.createSqlType(SqlTypeName.DECIMAL, 4, 2));
    final BigDecimal exact = new BigDecimal("12.30");
    assertThat(VisitorDataContext.getValue(decimal, f.rexBuilder.makeExactLiteral(exact)),
        is(Pair.of(0, exact)));
    assertThat(VisitorDataContext.getValue(decimal, f.literal(100)), nullValue());
    assertThat(
        VisitorDataContext.getValue(decimal,
        f.rexBuilder.makeExactLiteral(new BigDecimal("0.001"))), nullValue());
    assertThat(VisitorDataContext.getValue(f.by, f.literal(128)), nullValue());
    assertThat(VisitorDataContext.getValue(f.sh, f.literal(-32769)), nullValue());
    assertThat(VisitorDataContext.getValue(f.i, f.longLiteral(3000000000L)), nullValue());
    assertThat(VisitorDataContext.getValue(f.fl, f.floatLiteral(16777217D)), nullValue());
    assertThat(
        VisitorDataContext.getValue(f.dec,
        f.rexBuilder.makeBigintLiteral(BigDecimal.valueOf(9007199254740993L))), nullValue());
    assertThat(VisitorDataContext.getValue(f.lg, f.floatLiteral(5)), nullValue());
    final RexNode narrowed = f.cast(f.typeFactory.createSqlType(SqlTypeName.SMALLINT), f.i);
    assertThat(VisitorDataContext.of(f.rowType, f.eq(narrowed, f.literal(0))), nullValue());
    // JavaType DECIMAL (BigDecimal) has no declared precision or scale.
    final RexNode javaDecimal = f.ref(0, f.typeFactory.createJavaType(BigDecimal.class));
    final BigDecimal large = new BigDecimal("12345.678");
    assertThat(VisitorDataContext.getValue(javaDecimal, f.rexBuilder.makeExactLiteral(large)),
        is(Pair.of(0, large)));
    assertThat(
        VisitorDataContext.getValue(f.i,
        f.rexBuilder.makeExactLiteral(new BigDecimal("-2147483648"))),
        is(Pair.of(1, Integer.MIN_VALUE)));
    assertThat(
        VisitorDataContext.getValue(f.i,
        f.rexBuilder.makeExactLiteral(new BigDecimal("-2147483649"))),
        nullValue());
  }

  @Test void testVisitorDataContextCharacterAndTemporalBounds() {
    final Fixture f = new Fixture();
    for (SqlTypeName name : ImmutableList.of(SqlTypeName.CHAR, SqlTypeName.VARCHAR)) {
      final RelDataType type = f.typeFactory.createSqlType(name, 2);
      final RexNode input = f.ref(0, type);
      assertThat(VisitorDataContext.getValue(input, f.charLiteral("ab")), is(Pair.of(0, "ab")));
      assertThat(VisitorDataContext.getValue(input, f.charLiteral("abc")), nullValue());
      final RexNode truncated = f.rexBuilder.makeAbstractCast(type, f.charLiteral("abc"), false);
      assertThat(VisitorDataContext.getValue(input, truncated), nullValue());
    }
    assertThat(VisitorDataContext.getValue(f.d, f.charLiteral("1970-01-01")), is(Pair.of(8, 0)));
    assertThat(VisitorDataContext.getValue(f.t, f.charLiteral("00:00:01")), is(Pair.of(10, 1000)));
    assertThat(VisitorDataContext.getValue(f.ts, f.charLiteral("1970-01-01 00:00:01")),
        is(Pair.of(9, 1000L)));
    for (RexNode input : ImmutableList.of(f.d, f.t, f.ts)) {
      assertThat(VisitorDataContext.getValue(input, f.charLiteral("invalid")), nullValue());
    }
    final RexNode time = f.ref(0, f.typeFactory.createSqlType(SqlTypeName.TIME, 0));
    assertThat(VisitorDataContext.getValue(time, f.charLiteral("00:00:01.5")), nullValue());
  }

  /** A VARCHAR cast preserves comparisons only when it neither narrows the
   * length nor changes the collation. */
  @Test void testVarcharCastLengthAndCollation() {
    final Fixture f = new Fixture();
    final RelDataType varchar2 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 2);
    final RelDataType varchar1 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 1);
    final RelDataType varchar10 = f.typeFactory.createSqlType(SqlTypeName.VARCHAR, 10);
    final RelDataType rowType = f.typeFactory.builder()
        .add("v", varchar2).nullable(true).build();
    final RexImplicationChecker checker =
        new RexImplicationChecker(f.rexBuilder, f.executor, rowType);
    final RexNode v = RexInputRef.of(0, rowType);
    final RexNode ab = f.charLiteral("ab");

    // CAST(v AS VARCHAR(10)) = 'ab' implies v = 'ab' (widening preserves value)
    assertThat(checker.implies(f.eq(f.cast(varchar10, v), ab), f.eq(v, ab)), is(true));
    // CAST(v AS VARCHAR(1)) = 'a' does not imply v = 'a' (v = 'ab' is a counterexample)
    assertThat(
        checker.implies(f.eq(f.cast(varchar1, v), f.charLiteral("a")),
            f.eq(v, f.charLiteral("a"))), is(false));

    // Different collation changes ordering and equality
    final RelDataType secondary =
        f.typeFactory.createTypeWithCharsetAndCollation(varchar10, StandardCharsets.ISO_8859_1,
            new SqlCollation(SqlCollation.Coercibility.IMPLICIT, Locale.US,
                StandardCharsets.ISO_8859_1, "secondary"));
    final RexNode reordered =
        f.rexBuilder.makeCall(secondary, SqlStdOperatorTable.CAST, ImmutableList.of(v));
    // CAST(v AS VARCHAR(10) COLLATE secondary) = 'ab' does not imply v = 'ab'
    assertThat(checker.implies(f.eq(reordered, ab), f.eq(v, ab)), is(false));
  }

  /** {@code NOT(p = TRUE)} is {@code p = FALSE}, and {@code NOT(p = FALSE)}
   * is {@code p = TRUE}, because neither holds if {@code p} is null. */
  @Test void testNotOfBooleanTest() {
    final Fixture f = new Fixture();
    final RexNode iGt10 = f.gt(f.i, f.literal(10));
    final RexNode notEqTrue =
        f.not(f.eq(iGt10, f.rexBuilder.makeLiteral(true)));
    final RexNode notEqFalse =
        f.not(f.eq(iGt10, f.rexBuilder.makeLiteral(false)));
    final RexNode neTrue = f.ne(iGt10, f.rexBuilder.makeLiteral(true));

    // NOT ((i > 10) = TRUE) implies i <= 10
    f.checkImplies(notEqTrue, f.le(f.i, f.literal(10)));
    // NOT ((i > 10) = TRUE) does not imply i > 5; i = 0 is a counterexample
    f.checkNotImplies(notEqTrue, f.gt(f.i, f.literal(5)));
    // NOT ((i > 10) = FALSE) implies i > 5
    f.checkImplies(notEqFalse, f.gt(f.i, f.literal(5)));
    // NOT ((i > 10) = FALSE) does not imply i < 15; i = 20 is a counterexample
    f.checkNotImplies(notEqFalse, f.lt(f.i, f.literal(15)));
    // (i > 10) <> TRUE implies i < 15
    f.checkImplies(neTrue, f.lt(f.i, f.literal(15)));
    // (i > 10) <> TRUE does not imply i > 5
    f.checkNotImplies(neTrue, f.gt(f.i, f.literal(5)));
  }

  @Test void testSimpleString() {
    final Fixture f = new Fixture();
    final RexNode node1 = f.eq(f.str, f.rexBuilder.makeLiteral("en"));

    f.checkImplies(node1, node1);
  }

  @Test void testSimpleDate() {
    final Fixture f = new Fixture();
    final DateString d = DateString.fromCalendarFields(Util.calendar());
    final RexNode node1 = f.ge(f.d, f.dateLiteral(d));
    final RexNode node2 = f.eq(f.d, f.dateLiteral(d));
    f.checkImplies(node2, node1);
    f.checkNotImplies(node1, node2);

    final DateString dBeforeEpoch1 = DateString.fromDaysSinceEpoch(-12345);
    final DateString dBeforeEpoch2 = DateString.fromDaysSinceEpoch(-123);
    final RexNode nodeBe1 = f.lt(f.d, f.dateLiteral(dBeforeEpoch1));
    final RexNode nodeBe2 = f.lt(f.d, f.dateLiteral(dBeforeEpoch2));
    f.checkImplies(nodeBe1, nodeBe2);
    f.checkNotImplies(nodeBe2, nodeBe1);
  }

  @Test void testSimpleTimeStamp() {
    final Fixture f = new Fixture();
    final TimestampString ts =
        TimestampString.fromCalendarFields(Util.calendar());
    final RexNode node1 = f.lt(f.ts, f.timestampLiteral(ts));
    final RexNode node2 = f.le(f.ts, f.timestampLiteral(ts));
    f.checkImplies(node1, node2);
    f.checkNotImplies(node2, node1);

    final TimestampString tsBeforeEpoch1 =
        TimestampString.fromMillisSinceEpoch(-1234567890L);
    final TimestampString tsBeforeEpoch2 =
        TimestampString.fromMillisSinceEpoch(-1234567L);
    final RexNode nodeBe1 = f.lt(f.ts, f.timestampLiteral(tsBeforeEpoch1));
    final RexNode nodeBe2 = f.lt(f.ts, f.timestampLiteral(tsBeforeEpoch2));
    f.checkImplies(nodeBe1, nodeBe2);
    f.checkNotImplies(nodeBe2, nodeBe1);
  }

  @Test void testSimpleTime() {
    final Fixture f = new Fixture();
    final TimeString t = TimeString.fromCalendarFields(Util.calendar());
    final RexNode node1 = f.lt(f.t, f.timeLiteral(t));
    final RexNode node2 = f.le(f.t, f.timeLiteral(t));
    f.checkImplies(node1, node2);
    f.checkNotImplies(node2, node1);
  }

  @Test void testSimpleBetween() {
    final Fixture f = new Fixture();
    final RexNode iGe30 = f.ge(f.i, f.literal(30));
    final RexNode iLt70 = f.lt(f.i, f.literal(70));
    final RexNode iGe30AndLt70 = f.and(iGe30, iLt70);
    final RexNode iGe50 = f.ge(f.i, f.literal(50));
    final RexNode iLt60 = f.lt(f.i, f.literal(60));
    final RexNode iGe50AndLt60 = f.and(iGe50, iLt60);

    f.checkNotImplies(iGe30AndLt70, iGe50);
    f.checkNotImplies(iGe30AndLt70, iLt60);
    f.checkNotImplies(iGe30AndLt70, iGe50AndLt60);
    f.checkNotImplies(iGe30, iGe50AndLt60);
    f.checkNotImplies(iLt70, iGe50AndLt60);
    f.checkImplies(iGe50AndLt60, iGe30AndLt70);
    f.checkImplies(iGe50AndLt60, iLt70);
    f.checkImplies(iGe50AndLt60, iGe30);
  }

  /** Both endpoints differ from 20, but the interval includes 20. */
  @Test void testRangeDoesNotExcludeInteriorValue() {
    final Fixture f = new Fixture();
    final RexNode range = f.and(f.ge(f.i, f.literal(10)), f.le(f.i, f.literal(30)));
    f.checkNotImplies(range, f.ne(f.i, f.literal(20)));
    f.checkNotImplies(range, f.ne(f.i, f.literal(10)));
    f.checkImplies(range, f.ne(f.i, f.literal(5)));
    f.checkImplies(range, f.ne(f.i, f.literal(40)));
  }

  /** Reversing the bounds and negating equality must give the same result. */
  @Test void testOpenRangeWithNegatedEquality() {
    final Fixture f = new Fixture();
    final RexNode range = f.and(f.lt(f.i, f.literal(30)), f.gt(f.i, f.literal(10)));
    f.checkNotImplies(range, f.not(f.eq(f.literal(20), f.i)));
    f.checkImplies(range, f.not(f.eq(f.literal(40), f.i)));
  }

  @Test void testSimpleBetweenCornerCases() {
    final Fixture f = new Fixture();
    final RexNode node1 = f.gt(f.i, f.literal(30));
    final RexNode node2 = f.gt(f.i, f.literal(50));
    final RexNode node3 = f.lt(f.i, f.literal(60));
    final RexNode node4 = f.lt(f.i, f.literal(80));
    final RexNode node5 = f.lt(f.i, f.literal(90));
    final RexNode node6 = f.lt(f.i, f.literal(100));

    f.checkNotImplies(f.and(node1, node2), f.and(node3, node4));
    f.checkNotImplies(f.and(node5, node6), f.and(node3, node4));
    f.checkNotImplies(f.and(node1, node2), node6);
    f.checkNotImplies(node6, f.and(node1, node2));
    f.checkImplies(f.and(node3, node4), f.and(node5, node6));
  }

  /** Similar to {@link MaterializedViewSubstitutionVisitorTest#testAlias()}:
   * {@code x > 1 OR (y > 2 AND z > 4)}
   * implies
   * {@code (y > 3 AND z > 5)}. */
  @Test void testOr() {
    final Fixture f = new Fixture();
    final RexNode xGt1 = f.gt(f.i, f.literal(1));
    final RexNode yGt2 = f.gt(f.dec, f.literal(2));
    final RexNode yGt3 = f.gt(f.dec, f.literal(3));
    final RexNode zGt4 = f.gt(f.lg, f.literal(4));
    final RexNode zGt5 = f.gt(f.lg, f.literal(5));
    final RexNode yGt2AndZGt4 = f.and(yGt2, zGt4);
    final RexNode yGt3AndZGt5 = f.and(yGt3, zGt5);
    final RexNode or = f.or(xGt1, yGt2AndZGt4);
    if (false) {
      f.checkNotImplies(or, yGt3AndZGt5);
    }
    f.checkImplies(yGt3AndZGt5, or);
  }

  @Test void testNotNull() {
    final Fixture f = new Fixture();
    final RexNode node1 = f.eq(f.str, f.rexBuilder.makeLiteral("en"));
    final RexNode node2 = f.notNull(f.str);
    final RexNode node3 = f.gt(f.str, f.rexBuilder.makeLiteral("abc"));
    f.checkImplies(node1, node2);
    f.checkNotImplies(node2, node1);
    f.checkImplies(node3, node2);
    f.checkImplies(node2, node2);
  }

  /** An unbound parameter is not necessarily null. A non-null binding
   * and i = 10 disprove both implications. */
  @Test void testDynamicParamIsNull() {
    final Fixture f = new Fixture();
    final RexNode param = f.rexBuilder.makeDynamicParam(f.i.getType(), 0);
    final RexNode isNull = f.isNull(param);
    final RexNode iGe10 = f.ge(f.i, f.literal(10));
    f.checkNotImplies(iGe10, isNull);
    f.checkNotImplies(iGe10, f.or(isNull, f.ge(f.i, f.literal(30))));
    f.checkImplies(f.and(iGe10, isNull), isNull);
    f.checkImplies(iGe10, f.or(isNull, f.ge(f.i, f.literal(5))));
  }

  @Test void testIsNull() {
    final Fixture f = new Fixture();
    final RexNode sEqEn = f.eq(f.str, f.charLiteral("en"));
    final RexNode sIsNotNull = f.notNull(f.str);
    final RexNode sIsNull = f.isNull(f.str);
    final RexNode iEq5 = f.eq(f.i, f.literal(5));
    final RexNode iIsNull = f.isNull(f.i);
    final RexNode iIsNotNull = f.notNull(f.i);
    f.checkNotImplies(sIsNotNull, sIsNull);
    f.checkNotImplies(sIsNull, sIsNotNull);
    f.checkNotImplies(sEqEn, sIsNull);
    f.checkNotImplies(sIsNull, sEqEn);
    f.checkImplies(sEqEn, sIsNotNull); // "s = literal" implies "s is not null"
    f.checkImplies(sIsNotNull, sIsNotNull); // "s is not null" implies "s is not null"
    f.checkImplies(sIsNull, sIsNull); // "s is null" implies "s is null"

    // "s is not null and y = 5" implies "s is not null"
    f.checkImplies(f.and(sIsNotNull, iEq5), sIsNotNull);

    // "y = 5 and s is not null" implies "s is not null"
    f.checkImplies(f.and(iEq5, sIsNotNull), sIsNotNull);

    // "y is not null" does not imply "s is not null"
    f.checkNotImplies(iIsNull, sIsNotNull);

    // "s is not null or i = 5" does not imply "s is not null"
    f.checkNotImplies(f.or(sIsNotNull, iEq5), sIsNotNull);

    // "s is not null" implies "s is not null or i = 5"
    f.checkImplies(sIsNotNull, f.or(sIsNotNull, iEq5));

    // "s is not null" implies "i = 5 or s is not null"
    f.checkImplies(sIsNotNull, f.or(iEq5, sIsNotNull));

    // "i > 10" implies "x is not null"
    f.checkImplies(f.gt(f.i, f.literal(10)), iIsNotNull);

    // "-20 > i" implies "x is not null"
    f.checkImplies(f.gt(f.literal(-20), f.i), iIsNotNull);

    // "s is null and -20 > i" implies "x is not null"
    f.checkImplies(f.and(sIsNull, f.gt(f.literal(-20), f.i)), iIsNotNull);

    // "i > 10" does not imply "x is null"
    f.checkNotImplies(f.gt(f.i, f.literal(10)), iIsNull);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2041">[CALCITE-2041]
   * When simplifying a nullable expression, allow the result to change type to
   * NOT NULL</a> and match nullability.
   *
   * @see RexSimplify#simplifyPreservingType(RexNode, RexUnknownAs, boolean) */
  @Test void testSimplifyCastMatchNullability() {
    final Fixture f = new Fixture();

    // The cast is nullable, while the literal is not nullable. When we simplify
    // it, we end up with the literal. If defaultSimplifier is used, a CAST is
    // introduced on top of the expression, as nullability of the new expression
    // does not match the nullability of the original one. If
    // nonMatchingNullabilitySimplifier is used, the CAST is not added and the
    // simplified expression only consists of the literal.
    final RexNode e = f.cast(f.intRelDataType, f.literal(2014));
    assertThat(
        f.simplify.simplifyPreservingType(e, RexUnknownAs.UNKNOWN, true),
        hasToString("CAST(2014):JavaType(class java.lang.Integer)"));
    assertThat(
        f.simplify.simplifyPreservingType(e, RexUnknownAs.UNKNOWN, false),
        hasToString("2014"));

    // In this case, the cast is not nullable. Thus, in both cases, the
    // simplified expression only consists of the literal.
    RelDataType notNullIntRelDataType = f.typeFactory.createJavaType(int.class);
    final RexNode e2 =
        f.cast(notNullIntRelDataType,
            f.cast(notNullIntRelDataType, f.literal(2014)));
    assertThat(
        f.simplify.simplifyPreservingType(e2, RexUnknownAs.UNKNOWN, true),
        hasToString("2014"));
    assertThat(
        f.simplify.simplifyPreservingType(e2, RexUnknownAs.UNKNOWN, false),
        hasToString("2014"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7042">[CALCITE-7042]
   * Eliminate nested TRIM calls, exploiting the fact that TRIM is idempotent</a>. */
  @Test void testSimplifyIdempotentFunctions() {
    final Fixture f = new Fixture();
    RexLiteral trimBoth = f.rexBuilder.makeLiteral("BOTH");
    RexLiteral trimed = f.rexBuilder.makeLiteral("a");
    RexLiteral trimString = f.rexBuilder.makeLiteral("bb");

    String[] trimWays = {"BOTH", "LEADING", "TRAILING"};
    for (String trim : trimWays) {
      // trim way and string are the same
      RexCall innerTrimCall =
          (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM,
              f.rexBuilder.makeLiteral(trim), trimed, trimString);
      RexCall outerTrimCall =
          (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM,
              f.rexBuilder.makeLiteral(trim), trimed, innerTrimCall);
      RexCall trimSimplifiedCall =
          (RexCall) f.simplify.simplifyPreservingType(outerTrimCall,
              RexUnknownAs.UNKNOWN, true);

      // after simplify trimSimplifiedCall is equal to innerTrimCall
      assertThat(trimSimplifiedCall.getKind(), is(SqlKind.TRIM));
      assertThat(((RexLiteral) trimSimplifiedCall.getOperands().get(1))
              .getValue(),
          is(((RexLiteral) innerTrimCall.getOperands().get(1)).getValue()));
      assertThat(((RexLiteral) trimSimplifiedCall.getOperands().get(2))
              .getValue(),
          is(((RexLiteral) innerTrimCall.getOperands().get(2)).getValue()));
    }

    // trim string are expression
    RexCall innerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimed, trimString);
    RexCall outerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimed, innerTrimCall);
    RexCall trimSimplified =
        (RexCall) f.simplify.simplifyPreservingType(outerTrimCall,
            RexUnknownAs.UNKNOWN, true);
    final RelDataType integer =
        f.rexBuilder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
    final RexNode lengthArg = f.rexBuilder.makeLiteral(1, integer, true);
    RexNode expressionTrim =
        f.rexBuilder.makeCall(SqlStdOperatorTable.SUBSTRING, trimed, lengthArg);
    innerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth,
            expressionTrim, trimString);
    outerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth,
            expressionTrim, innerTrimCall);
    trimSimplified =
        (RexCall) f.simplify.simplifyPreservingType(outerTrimCall,
            RexUnknownAs.UNKNOWN, true);
    // after simplify trimSimplifiedCall is equal to innerTrimCall
    assertThat(trimSimplified.getOperands().get(1),
        is(innerTrimCall.getOperands().get(1)));
    assertThat(trimSimplified.getOperands().get(2),
        is(innerTrimCall.getOperands().get(2)));

    // Negative test of trim way is not the same
    RexLiteral trimLeft = f.rexBuilder.makeLiteral("LEADING");
    innerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimed, trimString);
    RexCall outerLeftTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimLeft, trimed, innerTrimCall);
    trimSimplified =
        (RexCall) f.simplify.simplifyPreservingType(outerLeftTrimCall,
            RexUnknownAs.UNKNOWN, true);

    // after simplify trimSimplifiedCall is not equal to innerTrimCall
    assertThat(trimSimplified.getKind(), is(SqlKind.TRIM));
    assertThat(((RexLiteral) trimSimplified.getOperands().get(1))
            .getValue(),
        is(((RexLiteral) innerTrimCall.getOperands().get(1)).getValue()));
    assertThat(trimSimplified.getOperands().get(2),
        is(innerTrimCall));

    // Negative test of trimed string is null
    RexLiteral trimNull = f.rexBuilder.makeNullLiteral(trimString.getType());
    innerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimNull, trimString);
    RexCall outerNullTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimLeft, trimed, innerTrimCall);
    RexNode trimSimplifiedNullCall =
        f.simplify.simplifyPreservingType(outerNullTrimCall,
            RexUnknownAs.UNKNOWN, true);
    // after simplify trimSimplifiedCall is equal to null
    assertThat(trimSimplifiedNullCall, hasToString("null:VARCHAR(2)"));

    // Negative test of string is null
    trimNull = f.rexBuilder.makeNullLiteral(trimString.getType());
    innerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimed, trimNull);
    outerNullTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimLeft, trimed, innerTrimCall);
    trimSimplifiedNullCall =
        f.simplify.simplifyPreservingType(outerNullTrimCall,
            RexUnknownAs.UNKNOWN, true);
    // after simplify trimSimplifiedCall is equal to null
    assertThat(trimSimplifiedNullCall, hasToString("null:VARCHAR(2)"));

    // simplifyTrim supports recursive simplification
    RelDataType varcharType =
        f.typeFactory.createSqlType(SqlTypeName.VARCHAR);
    // castCall is CAST(CAST(1111):VARCHAR NOT NULL):VARCHAR NOT NULL
    final RexNode castCall =
        f.cast(varcharType,
            f.cast(varcharType, f.literal(1111)));
    innerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimed, castCall);
    // outerTrimCall is
    // TRIM('BOTH', 'a', TRIM('BOTH', 'a', CAST(CAST(1111):VARCHAR NOT NULL):VARCHAR NOT NULL))
    outerTrimCall =
        (RexCall) f.rexBuilder.makeCall(SqlStdOperatorTable.TRIM, trimBoth, trimed, innerTrimCall);
    trimSimplified =
        (RexCall) f.simplify.simplifyPreservingType(outerTrimCall,
            RexUnknownAs.UNKNOWN, true);
    assertThat(trimSimplified,
        hasToString("TRIM('BOTH', 'a', '1111':VARCHAR)"));
  }

  /** Test case for simplifier of ceil/floor. */
  @Test void testSimplifyCeilFloor() {
    // We can add more time units here once they are supported in
    // RexInterpreter, e.g., TimeUnitRange.HOUR, TimeUnitRange.MINUTE,
    // TimeUnitRange.SECOND.
    final ImmutableList<TimeUnitRange> timeUnitRanges =
        ImmutableList.of(TimeUnitRange.YEAR, TimeUnitRange.MONTH);
    final Fixture f = new Fixture();

    final RexNode literalTs =
        f.timestampLiteral(new TimestampString("2010-10-10 00:00:00"));
    for (int i = 0; i < timeUnitRanges.size(); i++) {
      final RexNode innerFloorCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, literalTs,
              f.rexBuilder.makeFlag(timeUnitRanges.get(i)));
      final RexNode innerCeilCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.CEIL, literalTs,
              f.rexBuilder.makeFlag(timeUnitRanges.get(i)));
      for (int j = 0; j <= i; j++) {
        final RexNode outerFloorCall =
            f.rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, innerFloorCall,
                f.rexBuilder.makeFlag(timeUnitRanges.get(j)));
        final RexNode outerCeilCall =
            f.rexBuilder.makeCall(SqlStdOperatorTable.CEIL, innerCeilCall,
                f.rexBuilder.makeFlag(timeUnitRanges.get(j)));
        final RexCall floorSimplifiedExpr =
            (RexCall) f.simplify.simplifyPreservingType(outerFloorCall,
                RexUnknownAs.UNKNOWN, true);
        assertThat(floorSimplifiedExpr.getKind(), is(SqlKind.FLOOR));
        assertThat(((RexLiteral) floorSimplifiedExpr.getOperands().get(1))
                .getValue(),
            hasToString(timeUnitRanges.get(j).toString()));
        assertThat(floorSimplifiedExpr.getOperands().get(0),
            hasToString(literalTs.toString()));
        final RexCall ceilSimplifiedExpr =
            (RexCall) f.simplify.simplifyPreservingType(outerCeilCall,
                RexUnknownAs.UNKNOWN, true);
        assertThat(ceilSimplifiedExpr.getKind(), is(SqlKind.CEIL));
        assertThat(((RexLiteral) ceilSimplifiedExpr.getOperands().get(1))
                .getValue(),
            hasToString(timeUnitRanges.get(j).toString()));
        assertThat(ceilSimplifiedExpr.getOperands().get(0),
            hasToString(literalTs.toString()));
      }
    }

    // Negative test
    for (int i = timeUnitRanges.size() - 1; i >= 0; i--) {
      final RexNode innerFloorCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, literalTs,
              f.rexBuilder.makeFlag(timeUnitRanges.get(i)));
      final RexNode innerCeilCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.CEIL, literalTs,
              f.rexBuilder.makeFlag(timeUnitRanges.get(i)));
      for (int j = timeUnitRanges.size() - 1; j > i; j--) {
        final RexNode outerFloorCall =
            f.rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, innerFloorCall,
                f.rexBuilder.makeFlag(timeUnitRanges.get(j)));
        final RexNode outerCeilCall =
            f.rexBuilder.makeCall(SqlStdOperatorTable.CEIL, innerCeilCall,
                f.rexBuilder.makeFlag(timeUnitRanges.get(j)));
        final RexCall floorSimplifiedExpr =
            (RexCall) f.simplify.simplifyPreservingType(outerFloorCall,
                RexUnknownAs.UNKNOWN, true);
        assertThat(floorSimplifiedExpr, hasToString(outerFloorCall.toString()));
        final RexCall ceilSimplifiedExpr =
            (RexCall) f.simplify.simplifyPreservingType(outerCeilCall,
                RexUnknownAs.UNKNOWN, true);
        assertThat(ceilSimplifiedExpr, hasToString(outerCeilCall.toString()));
      }
    }
  }

  /** Test case of
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7304">[CALCITE-7304]
   * Floor/Ceil can not simplify with WEEK TimeUnit</a>. */
  @Test void testSimplifyCeilFloorWeek() {
    final Fixture f = new Fixture();
    // RexInterpreter does not support WEEK and DAY, so we disable paranoid
    // verification for this test.
    final RexSimplify nonParanoidSimplify = f.simplify.withParanoid(false);
    final RexNode literalTs =
        f.timestampLiteral(new TimestampString("2010-10-10 00:00:00"));

    // Positive tests: floor(floor(x, inner), WEEK) -> floor(x, WEEK)
    // when inner is DAY or finer.
    for (TimeUnitRange innerRange : ImmutableList.of(
        TimeUnitRange.WEEK, TimeUnitRange.DAY)) {
      final RexNode innerFloorCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, literalTs,
              f.rexBuilder.makeFlag(innerRange));
      final RexNode innerCeilCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.CEIL, literalTs,
              f.rexBuilder.makeFlag(innerRange));
      final RexNode outerFloorCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, innerFloorCall,
              f.rexBuilder.makeFlag(TimeUnitRange.WEEK));
      final RexNode outerCeilCall =
          f.rexBuilder.makeCall(SqlStdOperatorTable.CEIL, innerCeilCall,
              f.rexBuilder.makeFlag(TimeUnitRange.WEEK));
      final RexCall floorSimplifiedExpr =
          (RexCall) nonParanoidSimplify.simplifyPreservingType(outerFloorCall,
              RexUnknownAs.UNKNOWN, true);
      assertThat(floorSimplifiedExpr.getKind(), is(SqlKind.FLOOR));
      assertThat(((RexLiteral) floorSimplifiedExpr.getOperands().get(1))
              .getValue(),
          hasToString(TimeUnitRange.WEEK.toString()));
      assertThat(floorSimplifiedExpr.getOperands().get(0),
          hasToString(literalTs.toString()));
      final RexCall ceilSimplifiedExpr =
          (RexCall) nonParanoidSimplify.simplifyPreservingType(outerCeilCall,
              RexUnknownAs.UNKNOWN, true);
      assertThat(ceilSimplifiedExpr.getKind(), is(SqlKind.CEIL));
      assertThat(((RexLiteral) ceilSimplifiedExpr.getOperands().get(1))
              .getValue(),
          hasToString(TimeUnitRange.WEEK.toString()));
      assertThat(ceilSimplifiedExpr.getOperands().get(0),
          hasToString(literalTs.toString()));
    }

    // Negative tests: WEEK cannot rollup to MONTH or DAY,
    // and MONTH cannot rollup to WEEK.
    for (TimeUnitRange outerRange : ImmutableList.of(
        TimeUnitRange.MONTH, TimeUnitRange.DAY)) {
      assertNotSimplified(f, nonParanoidSimplify, SqlStdOperatorTable.FLOOR, literalTs,
          TimeUnitRange.WEEK, outerRange);
      assertNotSimplified(f, nonParanoidSimplify, SqlStdOperatorTable.CEIL, literalTs,
          TimeUnitRange.WEEK, outerRange);
    }
    for (TimeUnitRange innerRange : ImmutableList.of(
        TimeUnitRange.MONTH, TimeUnitRange.YEAR)) {
      assertNotSimplified(f, nonParanoidSimplify, SqlStdOperatorTable.FLOOR, literalTs,
          innerRange, TimeUnitRange.WEEK);
      assertNotSimplified(f, nonParanoidSimplify, SqlStdOperatorTable.CEIL, literalTs,
          innerRange, TimeUnitRange.WEEK);
    }
  }

  private void assertNotSimplified(Fixture f, RexSimplify simplify, SqlOperator operator,
      RexNode timestamp, TimeUnitRange innerRange, TimeUnitRange outerRange) {
    final RexNode innerCall =
        f.rexBuilder.makeCall(operator, timestamp,
            f.rexBuilder.makeFlag(innerRange));
    final RexNode outerCall =
        f.rexBuilder.makeCall(operator, innerCall,
            f.rexBuilder.makeFlag(outerRange));
    final RexNode simplifiedExpr =
        simplify.simplifyPreservingType(outerCall, RexUnknownAs.UNKNOWN, true);
    assertThat(simplifiedExpr, hasToString(outerCall.toString()));
  }

}
