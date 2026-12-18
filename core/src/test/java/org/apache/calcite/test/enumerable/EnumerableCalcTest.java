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
package org.apache.calcite.test.enumerable;

import org.apache.calcite.adapter.java.ReflectiveSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.test.CalciteAssert;
import org.apache.calcite.test.schemata.catchall.CatchallSchema;
import org.apache.calcite.test.schemata.hr.HrSchema;

import org.junit.jupiter.api.Test;

/**
 * Unit test for
 * {@link org.apache.calcite.adapter.enumerable.EnumerableCalc}.
 */
class EnumerableCalcTest {

  /**
   * Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-3536">[CALCITE-3536]
   * NPE when executing plan with Coalesce due to wrong NullAs strategy</a>.
   */
  @Test void testCoalesceImplementation() {
    CalciteAssert.that()
        .withSchema("s", new ReflectiveSchema(new HrSchema()))
        .withRel(
            builder -> builder
                .scan("s", "emps")
                .project(
                  builder.call(
                    SqlStdOperatorTable.COALESCE,
                    builder.field("commission"),
                    builder.literal(0)))
                .build())
        .planContains("input_value != null ? input_value : 0")
        .returnsUnordered(
            "$f0=0",
            "$f0=250",
            "$f0=500",
            "$f0=1000");
  }

  /**
   * Test cases for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-4419">[CALCITE-4419]
   * Posix regex operators cannot be used within RelBuilder</a>.
   */
  @Test void testPosixRegexCaseSensitive() {
    checkPosixRegex("E..c", SqlStdOperatorTable.POSIX_REGEX_CASE_SENSITIVE)
        .returnsUnordered("empid=200; name=Eric");
    checkPosixRegex("e..c", SqlStdOperatorTable.POSIX_REGEX_CASE_SENSITIVE)
        .returnsUnordered();
  }

  @Test void testPosixRegexCaseInsensitive() {
    checkPosixRegex("E..c", SqlStdOperatorTable.POSIX_REGEX_CASE_INSENSITIVE)
        .returnsUnordered("empid=200; name=Eric");
    checkPosixRegex("e..c", SqlStdOperatorTable.POSIX_REGEX_CASE_INSENSITIVE)
        .returnsUnordered("empid=200; name=Eric");
  }

  @Test void testNegatedPosixRegexCaseSensitive() {
    checkPosixRegex("E..c", SqlStdOperatorTable.NEGATED_POSIX_REGEX_CASE_SENSITIVE)
        .returnsUnordered("empid=100; name=Bill",
            "empid=110; name=Theodore",
            "empid=150; name=Sebastian");
    checkPosixRegex("e..c", SqlStdOperatorTable.NEGATED_POSIX_REGEX_CASE_SENSITIVE)
        .returnsUnordered("empid=100; name=Bill",
            "empid=110; name=Theodore",
            "empid=150; name=Sebastian",
            "empid=200; name=Eric");
  }

  @Test void testNegatedPosixRegexCaseInsensitive() {
    checkPosixRegex("E..c", SqlStdOperatorTable.NEGATED_POSIX_REGEX_CASE_INSENSITIVE)
        .returnsUnordered("empid=100; name=Bill",
            "empid=110; name=Theodore",
            "empid=150; name=Sebastian");
    checkPosixRegex("e..c", SqlStdOperatorTable.NEGATED_POSIX_REGEX_CASE_INSENSITIVE)
        .returnsUnordered("empid=100; name=Bill",
            "empid=110; name=Theodore",
            "empid=150; name=Sebastian");
  }

  private CalciteAssert.AssertQuery checkPosixRegex(
      String literalValue,
      SqlOperator operator) {
    return CalciteAssert.that()
        .withSchema("s", new ReflectiveSchema(new HrSchema()))
        .withRel(
            builder -> builder
                .scan("s", "emps")
                .filter(
                    builder.call(
                        operator,
                        builder.field("name"),
                        builder.literal(literalValue)))
                .project(
                    builder.field("empid"),
                    builder.field("name"))
                .build());
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-6680">[CALCITE-6680]
   * RexImpTable erroneously declares NullPolicy.NONE for IS_EMPTY</a>. */
  @Test public void testEmptyCheckOnArray() {
    CalciteAssert.that()
        .withSchema("s", new ReflectiveSchema(new CatchallSchema()))
        .withRel(builder -> builder
            .scan("s", "everyTypes")
            .project(builder.call(SqlStdOperatorTable.IS_EMPTY, builder.field("list")))
            .build())
        .planContains("input_value != null && input_value.isEmpty()")
        .returnsUnordered("$f0=false", "$f0=true");
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7357">[CALCITE-7357]
   * Introduce the implementation of rex operator IS DISTINCT FROM</a>. */
  @Test public void testIsDistinctFromImplementationDirectly() {
    CalciteAssert.that()
        .withSchema("s", new ReflectiveSchema(new HrSchema()))
        .withRel(
            builder -> builder
                .scan("s", "emps")
                .project(
                    builder.field("commission"),
                    builder.call(
                        SqlStdOperatorTable.IS_DISTINCT_FROM,
                        builder.field("commission"),
                        builder.literal(null)))
                .build())
        .returnsUnordered(
            "commission=1000; $f1=true",
            "commission=250; $f1=true",
            "commission=500; $f1=true",
            "commission=null; $f1=false");
  }

  /** Tests that filtering on {@code COALESCE(nullable_col, 1) = 0} (and
   * related predicates across numeric types, {@code HAVING}, {@code LEFT JOIN},
   * and {@code CASE}) never matches rows where {@code nullable_col} is
   * {@code NULL}. */
  @Test void testCoalesceNullabilityNarrowingCastFilter() {
    final CalciteAssert.AssertThat that = CalciteAssert.that()
        .withSchema("s", new ReflectiveSchema(new HrSchema()));

    // WHERE COALESCE(commission, 1) = 0 (emps has commission: null, 250, 500, 1000)
    that.query("select \"empid\", \"commission\" from \"s\".\"emps\" "
            + "where coalesce(\"commission\", 1) = 0")
        .returnsUnordered();

    // HAVING COALESCE(commission, 1) = 0
    that.query("select \"empid\", \"commission\" from \"s\".\"emps\" "
            + "group by \"empid\", \"commission\" "
            + "having coalesce(\"commission\", 1) = 0")
        .returnsUnordered();

    // LEFT JOIN ... WHERE COALESCE(b.commission, 1) = 0
    that.query("select a.\"empid\", b.\"commission\" "
            + "from \"s\".\"emps\" a left join \"s\".\"emps\" b "
            + "on a.\"empid\" = b.\"empid\" "
            + "where coalesce(b.\"commission\", 1) = 0")
        .returnsUnordered();

    // Explicit CASE WHEN ... IS NOT NULL THEN ... ELSE 1 END = 0
    that.query("select \"empid\", \"commission\" from \"s\".\"emps\" "
            + "where (case when \"commission\" is not null then \"commission\" else 1 end) = 0")
        .returnsUnordered();

    // WHERE COALESCE(commission, 1) = 0 AND commission IS NOT NULL
    that.query("select \"empid\", \"commission\" from \"s\".\"emps\" "
            + "where coalesce(\"commission\", 1) = 0 and \"commission\" is not null")
        .returnsUnordered();

    // Predicates satisfied by primitive default 0 (< 1 and <> 1)
    that.query("select \"empid\", \"commission\" from \"s\".\"emps\" "
            + "where coalesce(\"commission\", 1) < 1")
        .returnsUnordered();
    that.query("select \"empid\", \"commission\" from \"s\".\"emps\" "
            + "where coalesce(\"commission\", 1) <> 1")
        .returnsUnordered(
            "empid=100; commission=1000",
            "empid=110; commission=250",
            "empid=200; commission=500");

    // All 6 primitive numeric SQL types via multi-row VALUES
    final String[] numericTypes = {
        "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "REAL", "DOUBLE"
    };
    for (String type : numericTypes) {
      final String sql = "select id from ("
          + "values (1, cast(null as " + type + ")), "
          + "(2, cast(5 as " + type + ")), "
          + "(3, cast(0 as " + type + "))"
          + ") as t(id, state) "
          + "where coalesce(state, cast(1 as " + type + ")) = cast(0 as " + type + ")";
      that.query(sql).returnsUnordered("ID=3");
    }
  }

  /** Tests that Enumerable codegen propagates nullness when an unguarded
   * {@code CAST(nullable AS INTEGER NOT NULL)} is evaluated on a {@code NULL}
   * input (defense in depth in {@code AbstractRexCallImplementor}). */
  @Test void testUnguardedNullabilityNarrowingCastCodegen() {
    final CalciteAssert.AssertThat that = CalciteAssert.that()
        .withSchema("s", new ReflectiveSchema(new HrSchema()));

    // CAST(commission AS INT NOT NULL) + 1 = 1 must not match NULL commission
    that.withRel(
        builder -> {
          builder.scan("s", "emps");
          final RelDataType notNullInt =
              builder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
          final RexNode castNotNull =
              builder.getRexBuilder().makeCast(notNullInt, builder.field("commission"));
          return builder
              .filter(
                  builder.equals(
                      builder.call(SqlStdOperatorTable.PLUS, castNotNull,
                          builder.literal(1)),
                      builder.literal(1)))
              .project(builder.field("empid"), builder.field("commission"))
              .build();
        })
        .returnsUnordered();

    // NOT(CAST(commission AS INT NOT NULL) = 0) must not match NULL commission
    // (disable RelBuilder simplification so LogicalNotImplementor is exercised directly)
    that.withRel(
        builder -> {
          builder.transform(c -> c.withSimplify(false));
          builder.scan("s", "emps");
          final RelDataType notNullInt =
              builder.getTypeFactory().createSqlType(SqlTypeName.INTEGER);
          final RexNode castNotNull =
              builder.getRexBuilder().makeCast(notNullInt, builder.field("commission"));
          return builder
              .filter(
                  builder.not(
                      builder.equals(castNotNull, builder.literal(0))))
              .project(builder.field("empid"), builder.field("commission"))
              .build();
        })
        .returnsUnordered(
            "empid=100; commission=1000",
            "empid=110; commission=250",
            "empid=200; commission=500");
  }
}
