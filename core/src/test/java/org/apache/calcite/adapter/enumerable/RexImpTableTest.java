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
package org.apache.calcite.adapter.enumerable;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;

import org.junit.jupiter.api.Test;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests for {@link RexImpTable}.
 */
public final class RexImpTableTest {
  private static RelDataType type(SqlTypeName typeName) {
    return new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT)
        .createSqlType(typeName);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8084">[CALCITE-8084]
   * GROUPING and GROUPING_ID with more than 63 arguments are accepted but
   * return wrong results</a>.
   *
   * <p>Tests that {@code GROUPING} accepts as many arguments as there are
   * bits in its result type, and rejects more. */
  @Test void testGroupingFits() {
    final RelDataType bigint = type(SqlTypeName.BIGINT);
    assertDoesNotThrow(() ->
        RexImpTable.GroupingImplementor.checkFits("GROUPING", 1, bigint));
    assertDoesNotThrow(() ->
        RexImpTable.GroupingImplementor.checkFits("GROUPING", 63, bigint));
    for (int argCount : new int[] {64, 65, 1000}) {
      final IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () ->
              RexImpTable.GroupingImplementor.checkFits("GROUPING", argCount,
                  bigint));
      assertThat(e.getMessage(),
          is("GROUPING with " + argCount + " arguments does not fit in BIGINT"));
    }
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8084">[CALCITE-8084]</a>.
   *
   * <p>As {@link #testGroupingFits()}, but the message has the name of the
   * function, so that a call to {@code GROUPING_ID} is not reported as a call
   * to {@code GROUPING}. */
  @Test void testGroupingIdFits() {
    final RelDataType bigint = type(SqlTypeName.BIGINT);
    final IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () ->
            RexImpTable.GroupingImplementor.checkFits("GROUPING_ID", 64,
                bigint));
    assertThat(e.getMessage(),
        is("GROUPING_ID with 64 arguments does not fit in BIGINT"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8084">[CALCITE-8084]</a>.
   *
   * <p>As {@link #testGroupingFits()}, but the call has a narrower integer
   * type, so the limit is lower. */
  @Test void testGroupingFitsInNarrowerType() {
    final RelDataType integer = type(SqlTypeName.INTEGER);
    assertDoesNotThrow(() ->
        RexImpTable.GroupingImplementor.checkFits("GROUPING", 31, integer));
    final IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () ->
            RexImpTable.GroupingImplementor.checkFits("GROUPING", 32,
                integer));
    assertThat(e.getMessage(),
        is("GROUPING with 32 arguments does not fit in INTEGER"));

    final RelDataType smallint = type(SqlTypeName.SMALLINT);
    assertDoesNotThrow(() ->
        RexImpTable.GroupingImplementor.checkFits("GROUPING", 15, smallint));
    assertThrows(IllegalArgumentException.class, () ->
        RexImpTable.GroupingImplementor.checkFits("GROUPING", 16, smallint));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8084">[CALCITE-8084]</a>.
   *
   * <p>As {@link #testGroupingFits()}, but the call does not have an integer
   * type, so no number of arguments is accepted. */
  @Test void testGroupingFitsInNonIntegerType() {
    final RelDataType type = type(SqlTypeName.DOUBLE);
    final IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () ->
            RexImpTable.GroupingImplementor.checkFits("GROUPING", 1, type));
    assertThat(e.getMessage(),
        is("GROUPING with 1 arguments does not fit in DOUBLE"));
  }
}
