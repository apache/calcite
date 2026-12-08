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

import org.apache.calcite.jdbc.JavaCollation;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.rules.AggregateRemoveDuplicateKeysRule;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlCollation;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.Util;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.text.Collator;
import java.util.Locale;

/**
 * Tests for {@link AggregateRemoveDuplicateKeysRule}.
 *
 * <p>Relevant tickets:
 * <ul>
 * <li><a href="https://issues.apache.org/jira/browse/CALCITE-7479">
 * [CALCITE-7479] Remove redundant aggregate group keys with FD
 * </a></li>
 * </ul>
 */
class AggregateRemoveDuplicateKeysRuleTest {

  private static RelOptFixture fixture() {
    return RelOptFixture.DEFAULT.withDiffRepos(
        DiffRepository.lookup(AggregateRemoveDuplicateKeysRuleTest.class));
  }

  private static RelOptFixture sql(String sql) {
    return fixture().sql(sql);
  }

  @Test void testRemoveOneRedundantGroupKey() {
    final String sql = "select deptno, name, count(*) as c\n"
        + "from sales.dept\n"
        + "group by deptno, name";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .check();
  }

  @Test void testRemoveMultipleRedundantGroupKeys() {
    final String sql = "select empno, ename, job, count(*) as c\n"
        + "from emp\n"
        + "group by empno, ename, job";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .check();
  }

  @Test void testRemoveRedundantComputedGroupKey() {
    // deptno + 2 is a deterministic function of deptno, so it is determined
    // by deptno and can be removed from the GROUP BY.
    final String sql = "select deptno, deptno + 2\n"
        + "from emp\n"
        + "group by deptno, deptno + 2";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .check();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>. Verifies that a null-generating join key does
   * not determine a preserved-side key. */
  @Test void testKeepsGroupKeyFromPreservedSideOfLeftJoin() {
    final String sql = "select d.deptno, e.deptno, count(*) as c\n"
        + "from emp e\n"
        + "left join dept d on e.deptno = d.deptno\n"
        + "group by d.deptno, e.deptno";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>.
   *
   * <p>The right Project has the functional dependency {@code r.a -> r.y},
   * where {@code r.y = COALESCE(r.a, 1)}. LEFT JOIN null padding adds
   * {@code (r.a, r.y) = (NULL, NULL)} alongside the matched
   * {@code (NULL, 1)} row, so the join must not preserve that dependency. */
  @Test void testKeepsFdFromNullGeneratingInputOfLeftJoin() {
    final String sql = "select r.a, r.y, count(*) as c\n"
        + "from (values (1), (2)) as l(z)\n"
        + "left join (\n"
        + "  select z, a, coalesce(a, 1) as y\n"
        + "  from (values (1, cast(null as integer))) as v(z, a)\n"
        + ") as r on l.z = r.z\n"
        + "group by r.a, r.y";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>. Verifies that functional-dependency ordinals
   * from an Aggregate input are mapped to Aggregate output ordinals. */
  @Test void testMapsAggregateInputFdOrdinalsToOutputOrdinals() {
    final String sql = "select a, b, c, count(*) as n\n"
        + "from (values (0, 1, 1, 10), (0, 1, 1, 20))\n"
        + "  as t(z, a, b, c)\n"
        + "where a = b\n"
        + "group by a, b, c";

    sql(sql).withPreRule(CoreRules.AGGREGATE_PROJECT_MERGE)
        .withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .check();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>. Verifies that equality between approximate
   * numeric values does not create a grouping-key dependency. */
  @Test void testKeepsDoubleGroupKeyInferredFromEquality() {
    // SQL equality considers 0.0 and -0.0 equal, but Enumerable grouping
    // distinguishes their Double keys. Therefore x = y does not prove that
    // x determines y for the purpose of removing y from the GROUP BY.
    final String sql = "select x, y, count(*) as c\n"
        + "from (values\n"
        + "  (cast(0 as double), cast(0 as double)),\n"
        + "  (cast(0 as double), -cast(0 as double))) as t(x, y)\n"
        + "where x = y\n"
        + "group by x, y";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>. Verifies that a nested approximate numeric
   * type prevents expression-derived grouping-key inference. */
  @Test void testArrayOfApproxNumericIsUnchanged() {
    final String sql = "select x, x[1] as y, count(*) as c\n"
        + "from (values (array[cast(0 as double)]),\n"
        + "  (array[cast(1 as double)])) as t(x)\n"
        + "group by x, x[1]";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>. Verifies that equality under a collation
   * that equates distinct strings does not create a grouping-key
   * dependency. */
  @Test void testKeepsCollatedGroupKeyInferredFromEquality() {
    // The primary-strength collation considers "abc" and "ABC" equal, so
    // x = y does not prove that x determines y.
    fixture().relFn(b -> {
      final RelDataTypeFactory typeFactory = b.getTypeFactory();
      final JavaCollation collation =
          new JavaCollation(SqlCollation.Coercibility.IMPLICIT, Locale.US,
              Util.getDefaultCharset(), Collator.PRIMARY);
      final RelDataType varchar =
          typeFactory.createTypeWithCharsetAndCollation(
              typeFactory.createSqlType(SqlTypeName.VARCHAR),
              typeFactory.getDefaultCharset(), collation);
      final RelDataType rowType =
          typeFactory.builder()
              .add("X", varchar)
              .add("Y", varchar)
              .build();
      return b.values(rowType, "abc", "abc", "abc", "ABC")
          .filter(b.equals(b.field("X"), b.field("Y")))
          .aggregate(b.groupKey("X", "Y"), b.countStar("C"))
          .build();
    }).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7757">[CALCITE-7757]
   * RelMdFunctionalDependency can infer unsound dependencies and cause
   * incorrect query results</a>. Verifies that a collated join equality does
   * not let a key determine an expression that distinguishes collation-equal
   * values. */
  @Test void testKeepsExpressionOverCollatedJoinKey() {
    // With a primary-strength collation, a = 'A' matches both b = 'A' and
    // b = 'a', but ASCII(b) returns 65 and 97 respectively. Thus a = b does
    // not establish a -> ASCII(b).
    fixture().relFn(b -> {
      final RelDataTypeFactory typeFactory = b.getTypeFactory();
      final JavaCollation collation =
          new JavaCollation(SqlCollation.Coercibility.IMPLICIT, Locale.US,
              Util.getDefaultCharset(), Collator.PRIMARY);
      final RelDataType varchar =
          typeFactory.createTypeWithCharsetAndCollation(
              typeFactory.createSqlType(SqlTypeName.VARCHAR),
              typeFactory.getDefaultCharset(), collation);
      final RelDataType leftType =
          typeFactory.builder().add("A", varchar).build();
      final RelDataType rightType =
          typeFactory.builder().add("B", varchar).build();
      return b.values(leftType, "A")
          .values(rightType, "A", "a")
          .join(JoinRelType.INNER,
              b.equals(b.field(2, 0, "A"), b.field(2, 1, "B")))
          .project(b.field("A"),
              b.alias(b.call(SqlStdOperatorTable.ASCII, b.field("B")), "C"))
          .aggregate(b.groupKey("A", "C"), b.countStar("N"))
          .build();
    }).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  @Test void testKeepsNonRedundantGroupKeys() {
    final String sql = "select deptno, job, count(*) as c\n"
        + "from emp\n"
        + "group by deptno, job";

    sql(sql).withRule(CoreRules.AGGREGATE_REMOVE_DUPLICATE_KEYS)
        .checkUnchanged();
  }

  @AfterAll static void checkActualAndReferenceFiles() {
    fixture().diffRepos.checkActualAndReferenceFiles();
  }
}
