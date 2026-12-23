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
import org.apache.calcite.avatica.util.ByteString;
import org.apache.calcite.avatica.util.DateTimeUtils;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.function.Function1;
import org.apache.calcite.linq4j.function.Predicate1;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.runtime.FlatLists;
import org.apache.calcite.runtime.SqlFunctions;
import org.apache.calcite.runtime.Utilities;

import com.google.common.collect.ImmutableList;

import org.hamcrest.Matcher;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Time;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.TimeZone;

import static org.apache.calcite.avatica.util.DateTimeUtils.MILLIS_PER_DAY;
import static org.apache.calcite.avatica.util.DateTimeUtils.dateStringToUnixDate;
import static org.apache.calcite.avatica.util.DateTimeUtils.timeStringToUnixDate;
import static org.apache.calcite.avatica.util.DateTimeUtils.timestampStringToUnixDate;
import static org.apache.calcite.runtime.SqlFunctions.FlatProductInputType.LIST;
import static org.apache.calcite.runtime.SqlFunctions.FlatProductInputType.SCALAR;
import static org.apache.calcite.runtime.SqlFunctions.FlatProductInputType.STRUCT;
import static org.apache.calcite.runtime.SqlFunctions.arraysOverlap;
import static org.apache.calcite.runtime.SqlFunctions.charLength;
import static org.apache.calcite.runtime.SqlFunctions.concat;
import static org.apache.calcite.runtime.SqlFunctions.concatMulti;
import static org.apache.calcite.runtime.SqlFunctions.concatMultiObjectWithSeparator;
import static org.apache.calcite.runtime.SqlFunctions.concatMultiTypeWithSeparator;
import static org.apache.calcite.runtime.SqlFunctions.concatMultiWithNull;
import static org.apache.calcite.runtime.SqlFunctions.concatMultiWithSeparator;
import static org.apache.calcite.runtime.SqlFunctions.concatWithNull;
import static org.apache.calcite.runtime.SqlFunctions.convertOracle;
import static org.apache.calcite.runtime.SqlFunctions.fromBase64;
import static org.apache.calcite.runtime.SqlFunctions.greater;
import static org.apache.calcite.runtime.SqlFunctions.initcap;
import static org.apache.calcite.runtime.SqlFunctions.internalToDate;
import static org.apache.calcite.runtime.SqlFunctions.internalToTime;
import static org.apache.calcite.runtime.SqlFunctions.internalToTimestamp;
import static org.apache.calcite.runtime.SqlFunctions.lesser;
import static org.apache.calcite.runtime.SqlFunctions.lower;
import static org.apache.calcite.runtime.SqlFunctions.ltrim;
import static org.apache.calcite.runtime.SqlFunctions.md5;
import static org.apache.calcite.runtime.SqlFunctions.overlay;
import static org.apache.calcite.runtime.SqlFunctions.position;
import static org.apache.calcite.runtime.SqlFunctions.replace;
import static org.apache.calcite.runtime.SqlFunctions.rtrim;
import static org.apache.calcite.runtime.SqlFunctions.sha1;
import static org.apache.calcite.runtime.SqlFunctions.sha256;
import static org.apache.calcite.runtime.SqlFunctions.sha512;
import static org.apache.calcite.runtime.SqlFunctions.substring;
import static org.apache.calcite.runtime.SqlFunctions.toBase64;
import static org.apache.calcite.runtime.SqlFunctions.toInt;
import static org.apache.calcite.runtime.SqlFunctions.toIntOptional;
import static org.apache.calcite.runtime.SqlFunctions.toLong;
import static org.apache.calcite.runtime.SqlFunctions.toLongOptional;
import static org.apache.calcite.runtime.SqlFunctions.toTimestampWithLocalTimeZone;
import static org.apache.calcite.runtime.SqlFunctions.trim;
import static org.apache.calcite.runtime.SqlFunctions.upper;
import static org.apache.calcite.test.Matchers.isListOf;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.hasToString;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Unit test for the methods in {@link SqlFunctions} that implement SQL
 * functions.
 *
 * <p>Developers, please use {@link org.hamcrest.MatcherAssert#assertThat assertThat}
 * rather than {@code assertEquals}.
 */
class SqlFunctionsTest {
  static <E> List<E> list(E... es) {
    return Arrays.asList(es);
  }

  static <E> List<E> list() {
    return ImmutableList.of();
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7837">[CALCITE-7837]
   * ARRAY_MIN, ARRAY_MAX and SORT_ARRAY throw ClassCastException for ROW elements</a>. */
  @Test void testArrayComparisonWithSpecialFloatingPointValues() {
    final List<Double> values =
        list(Double.NaN, null, Double.NEGATIVE_INFINITY, 1D, Double.POSITIVE_INFINITY);
    assertThat(SqlFunctions.arrayMax(values), is(Double.NaN));
    assertThat(SqlFunctions.arrayMin(values), is(Double.NEGATIVE_INFINITY));
    assertThat(SqlFunctions.sortArray(values, true),
        is(list(null, Double.NEGATIVE_INFINITY, 1D, Double.POSITIVE_INFINITY, Double.NaN)));
    assertThat(SqlFunctions.sortArray(values, false),
        is(list(Double.NaN, Double.POSITIVE_INFINITY, 1D, Double.NEGATIVE_INFINITY, null)));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7837">[CALCITE-7837]
   * ARRAY_MIN, ARRAY_MAX and SORT_ARRAY throw ClassCastException for ROW elements</a>. */
  @Test void testArrayRowComparisonWithSpecialFloatingPointValues() {
    for (double special : new double[] {
        Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
      final boolean specialFirst = Double.compare(special, 1D) < 0;
      checkArrayRowComparison(FlatLists.ofComparable(list(special)),
          FlatLists.ofComparable(list(1D)), specialFirst);
      checkArrayRowComparison(new Object[] {special}, new Object[] {1D}, specialFirst);
      checkArrayRowComparison(new Object[] {new Object[] {special}},
          new Object[] {new Object[] {1D}}, specialFirst);
    }
    for (float special : new float[] {
        Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY}) {
      final boolean specialFirst = Float.compare(special, 1F) < 0;
      checkArrayRowComparison(FlatLists.ofComparable(list(special)),
          FlatLists.ofComparable(list(1F)), specialFirst);
      checkArrayRowComparison(new Object[] {special}, new Object[] {1F}, specialFirst);
      checkArrayRowComparison(new Object[] {new Object[] {special}},
          new Object[] {new Object[] {1F}}, specialFirst);
    }
  }

  private static void checkArrayRowComparison(Object specialRow, Object normalRow,
      boolean specialFirst) {
    final List<Object> rows = list(specialRow, normalRow, null);
    final Object min = specialFirst ? specialRow : normalRow;
    final Object max = specialFirst ? normalRow : specialRow;
    assertSame(max, SqlFunctions.arrayMax(rows));
    assertSame(min, SqlFunctions.arrayMin(rows));
    assertThat(SqlFunctions.sortArray(new ArrayList<>(rows), true), is(list(null, min, max)));
    assertThat(SqlFunctions.sortArray(new ArrayList<>(rows), false), is(list(max, min, null)));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7836">[CALCITE-7836]
   * Array functions return incorrect results for ROW elements</a>. */
  @Test void testArrayFunctionsWithRows() {
    // A custom Python script ran the SQL regression cases in sql/row-equality.iq
    // against Apache Spark 3.5.5 (adapting ARRAY and ROW syntax) and confirmed
    // all results. The cases below add Java representation, MAP and hash
    // collision coverage that was not checked against Spark.
    final Object[][] rows = {
        {1, "Foo"},
        {null, "Foo"},
        {new Object[] {1, "Foo"}, 10},
        {list(new Object[] {1, "Foo"}, new Object[] {2, null}), 10},
        {Collections.singletonMap("key", new Object[] {1, null}), 10},
        {-31}, // Deep hash code is zero.
        {-30} // Deep hash code collides with the replacement for zero.
    };
    for (Object[] row : rows) {
      // Copy the outer row; the nested containers are checked separately below.
      checkArrayFunctionsWithRows(row, row.clone());
    }
    checkArrayFunctionsWithRows(new Object[] {new Object[] {1, null}, 10},
        new Object[] {list(1, null), 10});
    checkArrayFunctionsWithRows(
        new Object[] {list(new Object[] {1, "Foo"}, new Object[] {2, null}), 10},
        new Object[] {list(new Object[] {1, "Foo"}, new Object[] {2, null}), 10});
    checkArrayFunctionsWithRows(
        new Object[] {Collections.singletonMap("key", new Object[] {1, null})},
        new Object[] {Collections.singletonMap("key", new Object[] {1, null})});
    assertThat(SqlFunctions.distinct(list(new Object[] {-31}, new Object[] {-30})).size(),
        is(2));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7836">[CALCITE-7836]
   * Array functions return incorrect results for ROW elements</a>. */
  @Test void testArrayFunctionsWithMixedValues() {
    // These Java representation and mixed-type checks are Calcite-specific.
    // SQL regression cases for all eight functions were checked separately
    // against Apache Spark 3.5.5 using a custom Python script; see sql/row-equality.iq.
    checkArrayFunctionsWithRows(1, 1);
    checkArrayFunctionsWithRows("Foo", "Foo");
    checkArrayFunctionsWithRows(new byte[] {1, 2}, new byte[] {1, 2});
    checkArrayFunctionsWithRows(list(1, null), new Object[] {1, null});
    checkArrayFunctionsWithRows(
        Collections.singletonMap("key", new Object[] {1, null}),
        Collections.singletonMap("key", new Object[] {1, null}));

    final Object row = new Object[] {1, "Foo"};
    final List<Object> input = new ArrayList<>(list(2, row, null, "Foo", 2));
    final List<?> result = SqlFunctions.distinct(input);
    input.clear();
    assertThat(result, is(list(2, row, null, "Foo")));
    assertThat(result.get(1), is(row));
    assertThat(result.subList(1, 3), is(list(row, null)));
    assertThat(Arrays.asList(result.toArray()), is(list(2, row, null, "Foo")));
  }

  @Test void testArraysOverlap() {
    final List<Object> listWithOnlyNull = new ArrayList<>();
    listWithOnlyNull.add(null);

    // list2 is empty
    assertThat(arraysOverlap(list(), list()), is(false));
    assertThat(arraysOverlap(listWithOnlyNull, list()), is(false));
    assertThat(arraysOverlap(list(1, null), list()), is(false));
    assertThat(arraysOverlap(list(1, 2), list()), is(false));

    // list2 contains only nulls
    assertThat(arraysOverlap(list(), listWithOnlyNull), is(false));
    assertThat(arraysOverlap(listWithOnlyNull, listWithOnlyNull), is(nullValue()));
    assertThat(arraysOverlap(list(1, null), listWithOnlyNull), is(nullValue()));
    assertThat(arraysOverlap(list(1, 2), listWithOnlyNull), is(nullValue()));

    // list2 contains a mixture of nulls and non-nulls
    assertThat(arraysOverlap(list(), list(1, null)), is(false));
    assertThat(arraysOverlap(listWithOnlyNull, list(1, null)), is(nullValue()));
    assertThat(arraysOverlap(list(1, null), list(1, null)), is(true));
    assertThat(arraysOverlap(list(1, 2), list(1, null)), is(true));

    // list2 contains only non-null
    assertThat(arraysOverlap(list(), list(1, 2)), is(false));
    assertThat(arraysOverlap(listWithOnlyNull, list(1, 2)), is(nullValue()));
    assertThat(arraysOverlap(list(1, null), list(1, 2)), is(true));
    assertThat(arraysOverlap(list(1, 2), list(1, 2)), is(true));
  }

  @Test void testCharLength() {
    assertThat(charLength("xyz"), is(3));
  }

  @Test void testToString() {
    assertThat(SqlFunctions.toString(0f), is("0E0"));
    assertThat(SqlFunctions.toString(-0f), is("-0E0"));
    assertThat(SqlFunctions.toString(1f), is("1.0"));
    assertThat(SqlFunctions.toString(1.5f), is("1.5"));
    assertThat(SqlFunctions.toString(-1.5f), is("-1.5"));
    assertThat(SqlFunctions.toString(1.5e8f), is("1.5E8"));
    assertThat(SqlFunctions.toString(-0.0625f), is("-0.0625"));
    assertThat(SqlFunctions.toString(0.0625f), is("0.0625"));
    assertThat(SqlFunctions.toString(-5e-12f), is("-5.0E-12"));
    assertThat(SqlFunctions.toString(Float.NaN), is("NaN"));
    assertThat(SqlFunctions.toString(Float.POSITIVE_INFINITY), is("Infinity"));
    assertThat(SqlFunctions.toString(Float.NEGATIVE_INFINITY), is("-Infinity"));

    assertThat(SqlFunctions.toString(0d), is("0E0"));
    assertThat(SqlFunctions.toString(-0d), is("-0E0"));
    assertThat(SqlFunctions.toString(1d), is("1.0"));
    assertThat(SqlFunctions.toString(1.5d), is("1.5"));
    assertThat(SqlFunctions.toString(-1.5d), is("-1.5"));
    assertThat(SqlFunctions.toString(1.5e8d), is("1.5E8"));
    assertThat(SqlFunctions.toString(-0.0625d), is("-0.0625"));
    assertThat(SqlFunctions.toString(0.0625d), is("0.0625"));
    assertThat(SqlFunctions.toString(-5e-12d), is("-5.0E-12"));
    assertThat(SqlFunctions.toString(Double.NaN), is("NaN"));
    assertThat(SqlFunctions.toString(Double.POSITIVE_INFINITY), is("Infinity"));
    assertThat(SqlFunctions.toString(Double.NEGATIVE_INFINITY), is("-Infinity"));

    assertThat(SqlFunctions.toString(new BigDecimal("0")), is("0"));
    assertThat(SqlFunctions.toString(new BigDecimal("1")), is("1"));
    assertThat(SqlFunctions.toString(new BigDecimal("1.5")), is("1.5"));
    assertThat(SqlFunctions.toString(new BigDecimal("-1.5")), is("-1.5"));
    assertThat(SqlFunctions.toString(new BigDecimal("1.5e8")), is("1.5E+8"));
    assertThat(SqlFunctions.toString(new BigDecimal("-0.0625")), is("-.0625"));
    assertThat(SqlFunctions.toString(new BigDecimal("0.0625")), is(".0625"));
    assertThat(SqlFunctions.toString(new BigDecimal("-5e-12")), is("-5E-12"));
  }

  @Test void testConcat() {
    assertThat(concat("a b", "cd"), is("a bcd"));
    // The code generator will ensure that nulls are never passed in. If we
    // pass in null, it is treated like the string "null", as the following
    // tests show. Not the desired behavior for SQL.
    assertThat(concat("a", null), is("anull"));
    assertThat(concat((String) null, null), is("nullnull"));
    assertThat(concat(null, "b"), is("nullb"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6433">[CALCITE-6433]
   * SUBSTRING can return incorrect empty result for some parameters</a>. */
  @Test void testSubString() {
    // str vs single param
    assertThat(substring("string", -1), is("string"));
    assertThat(substring("string", -1L), is("string"));
    assertThat(substring("string", 2), is("tring"));
    assertThat(substring("string", 2L), is("tring"));
    assertThat(substring("string", Integer.MIN_VALUE), is("string"));
    assertThat(substring("string", Long.MIN_VALUE), is("string"));
    assertThat(substring("string", Integer.MIN_VALUE + 10), is("string"));
    assertThat(substring("string", Integer.MAX_VALUE), is(""));
    assertThat(substring("string", Long.MAX_VALUE), is(""));
    assertThat(substring("string", Integer.MAX_VALUE - 10), is(""));
    assertThat(substring("string", Integer.MIN_VALUE - 10L), is("string"));
    assertThat(substring("string", Integer.MAX_VALUE + 10L), is(""));

    // str vs multi params
    assertThat(substring("string", -1, 1), is(""));
    assertThat(substring("string", -1, 1L), is(""));
    assertThat(substring("string", -1L, 1), is(""));
    assertThat(substring("string", -1L, 1L), is(""));

    assertThat(substring("string", 1, 2), is("st"));
    assertThat(substring("string", 1, 2L), is("st"));
    assertThat(substring("string", 1L, 2), is("st"));
    assertThat(substring("string", 1L, 2L), is("st"));

    assertThat(substring("string", -1, 2), is(""));
    assertThat(substring("string", -1L, 2), is(""));
    assertThat(substring("string", -1, 2L), is(""));
    assertThat(substring("string", -1L, 2L), is(""));

    assertThat(substring("string", -1, 3), is("s"));
    assertThat(substring("string", -1L, 3), is("s"));
    assertThat(substring("string", -1, 3L), is("s"));
    assertThat(substring("string", -1L, 3L), is("s"));

    assertThat(substring("string", -10, 12), is("s"));
    assertThat(substring("string", -10L, 12), is("s"));
    assertThat(substring("string", -10, 12L), is("s"));
    assertThat(substring("string", -10L, 12L), is("s"));

    assertThat(substring("string", -1, Integer.MAX_VALUE), is("string"));
    assertThat(substring("string", -1L, Integer.MAX_VALUE), is("string"));
    assertThat(substring("string", -1, Long.MAX_VALUE), is("string"));

    assertThat(substring("string", Integer.MIN_VALUE, Integer.MAX_VALUE), is(""));
    assertThat(substring("string", Integer.MIN_VALUE, Integer.MAX_VALUE + 10L), is("string"));
    assertThat(substring("string", Long.MIN_VALUE, Integer.MAX_VALUE), is(""));
    assertThat(substring("string", Integer.MIN_VALUE, Long.MAX_VALUE), is("string"));
    assertThat(substring("string", Integer.MIN_VALUE - 10L, Long.MAX_VALUE), is("string"));
  }

  @Test void testConcatWithNull() {
    assertThat(concatWithNull("a b", "cd"), is("a bcd"));
    // Null value could be passed in. If we pass one null value,
    // it is treated like empty string, if both values are null, returns null.
    // As the following tests show.
    assertThat(concatWithNull("a", null), is("a"));
    assertThat(concatWithNull((String) null, null), is(nullValue()));
    assertThat(concatWithNull(null, "b"), is("b"));
    // Binary strings
    assertThat(concatWithNull(b("0a"), b("0b")), is(b("0a0b")));
    assertThat(concatWithNull(b("0a"), null), is(b("0a")));
    assertThat(concatWithNull(null, b("0b")), is(b("0b")));
    assertThat(concatWithNull((ByteString) null, null), is(nullValue()));
  }

  @Test void testConcatMulti() {
    assertThat(concatMulti("a b", "cd", "e"), is("a bcde"));
    // The code generator will ensure that nulls are never passed in. If we
    // pass in null, it is treated like the string "null", as the following
    // tests show. Not the desired behavior for SQL.
    assertThat(concatMulti((String) null), is("null"));
    assertThat(concatMulti((String) null, null), is("nullnull"));
    assertThat(concatMulti("a", null, "b"), is("anullb"));
    // Binary strings
    assertThat(concatMulti(b("0a"), b("0b"), b("0c")), is(b("0a0b0c")));
    assertThat(concatMulti(new ByteString[0]), is(ByteString.EMPTY));
  }

  @Test void testConcatMultiWithNull() {
    assertThat(concatMultiWithNull("a b", "cd", "e"), is("a bcde"));
    // Null value could be passed in which is treated as empty string
    assertThat(concatMultiWithNull((String) null), is(""));
    assertThat(concatMultiWithNull((String) null, ""), is(""));
    assertThat(concatMultiWithNull((String) null, null, null), is(""));
    assertThat(concatMultiWithNull("a", null, "b"), is("ab"));
    // Binary strings; null is treated as an empty binary string
    assertThat(concatMultiWithNull(b("0a"), null, b("0c")), is(b("0a0c")));
    assertThat(concatMultiWithNull((ByteString) null, null), is(ByteString.EMPTY));
  }

  /** Creates a {@link ByteString} from a hex string. */
  private static ByteString b(String hex) {
    return ByteString.of(hex, 16);
  }

  @Test void testConcatMultiWithSeparator() {
    assertThat(concatMultiWithSeparator(",", "a"), is("a"));
    assertThat(concatMultiWithSeparator(",", "a b", "cd"), is("a b,cd"));
    assertThat(concatMultiWithSeparator(",", "a b", null, "cd", null, "e"), is("a b,cd,e"));
    assertThat(concatMultiWithSeparator("-", "a", null), is("a"));
    assertThat(concatMultiWithSeparator("-", "a", "b", null, null), is("a-b"));
    assertThat(concatMultiWithSeparator(",", "a", "", null), is("a,"));
    assertThat(concatMultiWithSeparator(",", null, null), is(""));
    assertThat(concatMultiWithSeparator(",", "", ""), is(","));
    assertThat(concatMultiWithSeparator("", "a", "b", null, "c"), is("abc"));
    assertThat(concatMultiWithSeparator("", null, null), is(""));
    // The separator could be null, and it is treated as empty string
    assertThat(concatMultiWithSeparator(null, "a", "b", null, "c"), is("abc"));
    assertThat(concatMultiWithSeparator(null, null, null), is(""));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6446">[CALCITE-6446]
   * Add CONCAT_WS function (enabled in Spark library)</a>. */
  @Test void testConcatMultiTypeWithSeparator() {
    // string type
    assertThat(concatMultiTypeWithSeparator("a"), is(""));
    assertThat(concatMultiTypeWithSeparator(",", "a"), is("a"));
    assertThat(concatMultiTypeWithSeparator(",", "a b", "cd"), is("a b,cd"));
    assertThat(concatMultiTypeWithSeparator(",", "a b", null, "cd", null, "e"), is("a b,cd,e"));
    assertThat(concatMultiTypeWithSeparator(",", "", ""), is(","));
    assertThat(concatMultiTypeWithSeparator("", null, null), is(""));
    // array type
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList()), is(""));
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList("a")), is("a"));
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList("a", "b")), is("a,b"));
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList("a", null, "b")), is("a,b"));
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList(null, "b")), is("b"));
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList("a", null)), is("a"));
    assertThat(concatMultiTypeWithSeparator(",", Arrays.asList(null, null)), is(""));
    assertThat(
        concatMultiTypeWithSeparator(",",
            Arrays.asList("11", "11"), Arrays.asList("12", "12")), is("11,11,12,12"));
    // multi type
    assertThat(concatMultiTypeWithSeparator(",", "11", "11", Arrays.asList("12", "12")),
        is("11,11,12,12"));
    assertThat(concatMultiTypeWithSeparator(",", null, "11", Arrays.asList("12", "12")),
        is("11,12,12"));
    assertThat(concatMultiTypeWithSeparator(",", "11", null, Arrays.asList("12", "12")),
        is("11,12,12"));
    assertThat(
        concatMultiTypeWithSeparator(",", "11", "11", Arrays.asList("12", "12"),
            Arrays.asList("13", null, "13")),
        is("11,11,12,12,13,13"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6450">[CALCITE-6450]
   * Postgres CONCAT_WS function </a>. */
  @Test void testConcatMultiObjectWithSeparator() {
    assertThat(concatMultiObjectWithSeparator("a"), is(""));
    assertThat(concatMultiObjectWithSeparator(",", "a b", "cd"), is("a b,cd"));
    assertThat(concatMultiObjectWithSeparator(",", "a", 1, Arrays.asList("b", "c")),
        is("a,1,[b, c]"));
    assertThat(concatMultiObjectWithSeparator(",", "a", 1, Arrays.asList("b", "c"), null),
        is("a,1,[b, c]"));
    assertThat(concatMultiObjectWithSeparator("abc", null, null), is(""));
  }

  @Test void testConvertOracle() {
    assertThat(convertOracle("a", "UTF8", "LATIN1"), is("a"));
    assertThat(convertOracle("a", "UTF8"), is("a"));
  }

  @Test void testPosixRegex() {
    final SqlFunctions.PosixRegexFunction f =
        new SqlFunctions.PosixRegexFunction();
    assertThat(f.posixRegexSensitive("abc", "abc"), is(true));
    assertThat(f.posixRegexSensitive("abc", "^a"), is(true));
    assertThat(f.posixRegexSensitive("abc", "(b|d)"), is(true));
    assertThat(f.posixRegexSensitive("abc", "^(b|c)"), is(false));

    assertThat(f.posixRegexInsensitive("abc", "ABC"), is(true));
    assertThat(f.posixRegexInsensitive("abc", "^A"), is(true));
    assertThat(f.posixRegexInsensitive("abc", "(B|D)"), is(true));
    assertThat(f.posixRegexInsensitive("abc", "^(B|C)"), is(false));

    assertThat(f.posixRegexInsensitive("abc", "^[[:xdigit:]]$"), is(false));
    assertThat(f.posixRegexInsensitive("abc", "^[[:xdigit:]]+$"), is(true));
    assertThat(f.posixRegexInsensitive("abcq", "^[[:xdigit:]]+$"), is(false));

    assertThat(f.posixRegexInsensitive("abc", "[[:xdigit:]]"), is(true));
    assertThat(f.posixRegexInsensitive("abc", "[[:xdigit:]]+"), is(true));
    assertThat(f.posixRegexInsensitive("abcq", "[[:xdigit:]]"), is(true));
  }

  @Test void testRegexpContains() {
    final SqlFunctions.RegexFunction f = new SqlFunctions.RegexFunction();

    // Use same regex; should hit cache
    assertThat(f.regexpContains("abcdef", "abz*"), is(true));
    assertThat(f.regexpContains("zabzz", "abz*"), is(true));
    assertThat(f.regexpContains("zazbbzz", "abz*"), is(false));
    assertThat(f.regexpContains("abcadcabcaecghi", ""), is(true));

    try {
      final boolean b = f.regexpContains("abc def ghi", "(abc");
      fail("expected error, got " + b);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid regular expression for REGEXP_CONTAINS: 'Unclosed "
              + "group near index 4 (abc'"));
    }

    try {
      final boolean b = f.regexpContains("abc def ghi", "[z-a]");
      fail("expected error, got " + b);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid regular expression for REGEXP_CONTAINS: 'Illegal "
              + "character range near index 3 [z-a]    ^'"));
    }

    try {
      final boolean b = f.regexpContains("abc def ghi", "{2,1}");
      fail("expected error, got " + b);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid regular expression for REGEXP_CONTAINS: 'Illegal "
              + "repetition range near index 4 {2,1}     ^'"));
    }
  }

  @Test void testRegexpExtract() {
    final SqlFunctions.RegexFunction f = new SqlFunctions.RegexFunction();

    // basic extracts
    assertThat(f.regexpExtract("abcadcabcaecghi", "ac"), nullValue());
    assertThat(f.regexpExtract("abcadcabcaecghi", ""), is(""));
    assertThat(f.regexpExtract("a9cadca5c4aecghi", "a[0-9]c"), is("a9c"));
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.*c"), is("abcadcabcaec"));

    // capturing group extracts
    assertThat(f.regexpExtract("abcadcabcaecghi", "abc(a.c)"), is("adc"));
    assertThat(f.regexpExtract("abcadcabcaecghi", "abc(a.c)", 4), is("aec"));
    assertThat(f.regexpExtract("abcadcabcaecghi", "abc(a.c)", 1, 2), is("aec"));

    // position-based extracts
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.c", 25), nullValue());
    assertThat(f.regexpExtract("a9cadca5c4aecghi", "a[0-9]c", 1), is("a9c"));
    assertThat(f.regexpExtract("a9cadca5c4aecghi", "a[0-9]c", 6), is("a5c"));
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.*c", 7), is("abcaec"));

    // occurrence-based extracts
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.c", 1, 3), is("abc"));
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.c", 2, 3), is("aec"));
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.c", 1, 5), nullValue());
    assertThat(f.regexpExtract("abcadcabcaecghi", "a.+c", 1, 2), nullValue());

    // exceptional scenarios
    try {
      final String s = f.regexpExtract("abc def ghi", "(abc");
      fail("expected error, got " + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid regular expression for REGEXP_EXTRACT: 'Unclosed group near index 4 "
              + "(abc'"));
    }

    try {
      final String s = f.regexpExtract("abcadcabcaecghi", "(abc)ax(a.c)");
      fail("expected error, got " + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Multiple capturing groups (count=2) not allowed in regex input for "
              + "REGEXP_EXTRACT"));
    }

    try {
      final String s = f.regexpExtract("abcadcabcaecghi", "a.c", 0);
      fail("expected error, got " + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid integer input '0' for argument 'position' in REGEXP_EXTRACT"));
    }

    try {
      final String s = f.regexpExtract("abcadcabcaecghi", "a.c", 3, -1);
      fail("expected error, got " + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid integer input '-1' for argument 'occurrence' in REGEXP_EXTRACT"));
    }

    try {
      final String s = f.regexpExtract("abcadcabcaecghi", "a.c", -4, 4);
      fail("expected error, got " + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid integer input '-4' for argument 'position' in REGEXP_EXTRACT"));
    }
  }

  @Test void testRegexpExtractAll() {
    final SqlFunctions.RegexFunction f = new SqlFunctions.RegexFunction();

    assertThat(f.regexpExtractAll("abcadcabcaecghi", "ac"), is(list()));
    assertThat(f.regexpExtractAll("abcadc", ""), is(list("", "", "", "", "", "", "")));
    assertThat(f.regexpExtractAll("abcadcabcaecghi", "abc(a.c)"), is(list("adc", "aec")));
    assertThat(f.regexpExtractAll("abcadcabcaecghi", "a.c"), is(list("abc", "adc", "abc", "aec")));
    assertThat(f.regexpExtractAll("banana", "ana"), is(list("ana")));
    assertThat(f.regexpExtractAll("abacadaeafa", "a.a"), is(list("aba", "ada", "afa")));
    assertThat(f.regexpExtractAll("abcdefghijklmnop", ".+"), is(list("abcdefghijklmnop")));

    try {
      final List<String> s = f.regexpExtractAll("abc def ghi", "(abc");
      fail("expected error, got array: " + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid regular expression for REGEXP_EXTRACT_ALL: 'Unclosed group near index 4 "
              + "(abc'"));
    }

    try {
      final List<String> s = f.regexpExtractAll("abcadcabcaecghi", "(abc).(ax).(a.c)");
      fail("expected error, got array:" + s);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Multiple capturing groups (count=3) not allowed in regex input for "
              + "REGEXP_EXTRACT_ALL"));
    }
  }

  @Test void testRegexpInstr() {
    final SqlFunctions.RegexFunction f = new SqlFunctions.RegexFunction();

    // basic searches
    assertThat(f.regexpInstr("abcdefghij", "adc"), is(0));
    assertThat(f.regexpInstr("abcdefghij", ""), is(0));
    assertThat(f.regexpInstr("a9ca5c4aechi", "a[0-9]c"), is(1));
    assertThat(f.regexpInstr("abcadcabcaecghi", ".dc"), is(4));

    // capturing group searches
    assertThat(f.regexpInstr("abcadcabcaecghi", "abc(a.c)"), is(4));
    assertThat(f.regexpInstr("abcadcabcaecghi", "abc(a.c)", 4), is(10));
    assertThat(f.regexpInstr("abcadcabcaecghi", "abc(a.c)", 1, 2), is(10));
    assertThat(f.regexpInstr("abcadcabcaecghi", "abc(a.c)", 1, 2, 1), is(13));

    // position-based searches
    assertThat(f.regexpInstr("abcadcabcaecghi", ".ec", 25), is(0));
    assertThat(f.regexpInstr("a9cadca5c4aecghi", "a[0-9]c", 4), is(7));
    assertThat(f.regexpInstr("abcadcabcaecghi", "a.*c", 7), is(7));

    // occurrence-based searches
    assertThat(f.regexpInstr("a9cadca5c4aecghi", "a[0-9]c", 1, 3), is(0));
    assertThat(f.regexpInstr("a9cadca5c4aecghi", "a[0-9]c", 2, 1), is(7));
    assertThat(f.regexpInstr("a9cadca5c4aecghi", "a[0-9]c", 1, 1), is(1));

    // occurrence_position-based searches
    assertThat(f.regexpInstr("a9cadca5c4aecghi", "a[0-9]c", 1, 1, 0), is(1));
    assertThat(f.regexpInstr("abcadcabcaecghi", "abc(a.c)", 7, 1, 1), is(13));
    assertThat(f.regexpInstr("abcadcabcaec", "abc(a.c)", 4, 1, 1), is(13));

    // exceptional scenarios
    try {
      final int idx = f.regexpInstr("abc def ghi", "{4,1}");
      fail("expected error, got " + idx);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid regular expression for REGEXP_INSTR: 'Illegal repetition range near index 4"
              + " {4,1}     ^'"));
    }

    try {
      final int idx = f.regexpInstr("abcadcabcaecghi", "(.)a(.c)");
      fail("expected error, got " + idx);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Multiple capturing groups (count=2) not allowed in regex input for "
              + "REGEXP_INSTR"));
    }

    try {
      final int idx = f.regexpInstr("abcadcabcaecghi", "a.c", 0);
      fail("expected error, got " + idx);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid integer input '0' for argument 'position' in REGEXP_INSTR"));
    }

    try {
      final int idx = f.regexpInstr("abcadcabcaecghi", "a.c", 3, -1);
      fail("expected error, got " + idx);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid integer input '-1' for argument 'occurrence' in REGEXP_INSTR"));
    }

    try {
      final int idx = f.regexpInstr("abcadcabcaecghi", "a.c", 2, 4, -4);
      fail("expected error, got " + idx);
    } catch (RuntimeException e) {
      assertThat(e.getMessage(),
          is("Invalid integer input '-4' for argument 'occurrence_position' in REGEXP_INSTR"));
    }
  }

  @Test void testReplace() {
    assertThat(replace("", "ciao", "ci", true), is(""));
    assertThat(replace("ciao", "ciao", "", true), is(""));
    assertThat(replace("ciao", "", "ciao", true), is("ciao"));
    assertThat(replace("ci ao", " ", "ciao", true), is("ciciaoao"));
    assertThat(replace("ciAao", "a", "ciao", true), is("ciAciaoo"));
    assertThat(replace("ciAao", "A", "ciao", true), is("ciciaoao"));
    assertThat(replace("ciAao", "a", "ciao", false), is("ciciaociaoo"));
    assertThat(replace("ciAao", "A", "ciao", false), is("ciciaociaoo"));
    assertThat(replace("hello world", "o", "", true), is("hell wrld"));
  }

  @Test void testRegexpReplace() {
    final SqlFunctions.RegexFunction f = new SqlFunctions.RegexFunction();
    assertThat(f.regexpReplace("abc", "b"), is("ac"));
    assertThat(f.regexpReplace("a b c", "b", "X"), is("a X c"));
    assertThat(f.regexpReplace("abc def ghi", "[g-z]+", "X"), is("abc def X"));
    assertThat(f.regexpReplace("abc def ghi", "[a-z]+", "X"), is("X X X"));
    assertThat(f.regexpReplace("a b c", "a|b", "X"), is("X X c"));
    assertThat(f.regexpReplace("a b c", "y", "X"), is("a b c"));

    assertThat(f.regexpReplace("100-200", "(\\d+)", "num"), is("num-num"));
    assertThat(f.regexpReplace("100-200", "(\\d+)", "###"), is("###-###"));
    assertThat(f.regexpReplace("100-200", "(-)", "###"), is("100###200"));

    assertThat(f.regexpReplace("abc def ghi", "[a-z]+", "X", 1), is("X X X"));
    assertThat(f.regexpReplace("abc def ghi", "[a-z]+", "X", 2), is("aX X X"));
    assertThat(f.regexpReplace("abc def ghi", "[a-z]+", "X", 1, 3),
        is("abc def X"));
    assertThat(f.regexpReplace("abc def GHI", "[a-z]+", "X", 1, 3, "c"),
        is("abc def GHI"));
    assertThat(f.regexpReplace("abc def GHI", "[a-z]+", "X", 1, 3, "i"),
        is("abc def X"));
    assertThat(f.regexpReplacePg("abc def GHI", "[a-z]+", "X"), is("X def GHI"));
    assertThat(f.regexpReplacePg("abc def GHI", "[a-z]+", "X", "g"),
        is("X X GHI"));
    assertThat(f.regexpReplacePg("ABC def GHI", "[a-z]+", "X", "i"),
        is("X def GHI"));
    assertThat(f.regexpReplacePg("", "[a-z]+", "X", "i"), is(""));
    assertThat(f.regexpReplace("", "[a-z]+", "X", 1, 1, "i"), is(""));


    try {
      f.regexpReplace("abc def ghi", "[a-z]+", "X", 0);
      fail("'regexp_replace' on an invalid pos is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid input for REGEXP_REPLACE: '0'"));
    }

    try {
      f.regexpReplace("abc def ghi", "[a-z]+", "X", 1, 3, "WWW");
      fail("'regexp_replace' on an invalid matchType is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid input for REGEXP_REPLACE: 'WWW'"));
    }

    assertThat(f.regexpReplacePg("abc", "a(.*)c", "x\\1x", "i"),
        is("xbx"));
    assertThat(f.regexpReplace("abc", "a(.*)c", "x$1x"),
        is("xbx"));
    assertThat(f.regexpReplace("abc", "a(.*)c", "x\\1x"),
        is("x1x"));
  }

  @SuppressWarnings("deprecation")
  @Test void testReplaceNonDollarIndexedString() {
    assertThat(SqlFunctions.RegexFunction.replaceNonDollarIndexedString("\\\\4_\\\\2"),
        is("$4_$2"));
    assertThat(SqlFunctions.RegexFunction.replaceNonDollarIndexedString("abc123"),
        is("abc123"));
    assertThat(SqlFunctions.RegexFunction.replaceNonDollarIndexedString("$007"),
        is("\\$007"));
    assertThat(SqlFunctions.RegexFunction.replaceNonDollarIndexedString("\\\\\\\\ \\\\\\\\"),
        is("\\\\ \\\\"));
    assertThat(SqlFunctions.RegexFunction.replaceNonDollarIndexedString("\\\\\\\\$ $\\\\\\\\"),
        is("\\\\\\$ \\$\\\\"));
    try {
      SqlFunctions.RegexFunction.replaceNonDollarIndexedString("\\\\-x");
      fail("'regexp_replace' with invalid replacement pattern is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid replacement pattern for REGEXP_REPLACE: '\\\\-x'"));
    }
    try {
      SqlFunctions.RegexFunction.replaceNonDollarIndexedString("\\\\ \\\\");
      fail("'regexp_replace' with invalid replacement pattern is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid replacement pattern for REGEXP_REPLACE: '\\\\ \\\\'"));
    }
    try {
      SqlFunctions.RegexFunction.replaceNonDollarIndexedString("\\\\a");
      fail("'regexp_replace' with invalid replacement pattern is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid replacement pattern for REGEXP_REPLACE: '\\\\a'"));
    }
  }

  @Test void testRegexpReplaceNonDollarIndexed() {
    final SqlFunctions.RegexFunction f = new SqlFunctions.RegexFunction();
    assertThat(f.regexpReplaceNonDollarIndexed("abascusB", "b", "X"), is("aXascusB"));
    assertThat(f.regexpReplaceNonDollarIndexed("abc01def02ghi", "[a-z]+", "X"), is("X01X02X"));
    assertThat(f.regexpReplaceNonDollarIndexed("a0b1c2d3", "0|2", "X"), is("aXb1cXd3"));

    // Test backslash indexing for capturing groups
    assertThat(f.regexpReplaceNonDollarIndexed("abc_defcon", "([a-z])_([a-z])", "\\2_\\1"),
        is("abd_cefcon"));
    assertThat(f.regexpReplaceNonDollarIndexed("1\\2\\3\\4\\5", "2.(.).4", "\\1"),
        is("1\\3\\5"));
    assertThat(f.regexpReplaceNonDollarIndexed("abc16", "b(.*)(\\d)", "\\\\"),
        is("a\\"));
    assertThat(f.regexpReplaceNonDollarIndexed("qwerty123", "([0-9]+)", "$147"),
        is("qwerty$147"));

    try {
      f.regexpReplaceNonDollarIndexed("abcdefghijabc", "abc(.)", "\\-11x");
      fail("'regexp_replace' with invalid replacement pattern is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid replacement pattern for REGEXP_REPLACE: '\\-11x'"));
    }
    try {
      f.regexpReplaceNonDollarIndexed("abcdefghijabc", "abc(.)", "\\\11x");
      fail("'regexp_replace' with invalid replacement pattern is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid replacement pattern for REGEXP_REPLACE: '\\\tx'"));
    }
  }

  @Test void testLower() {
    assertThat(lower("A bCd Iijk"), is("a bcd iijk"));
  }

  @Test void testFromBase64() {
    final List<String> expectedList =
        Arrays.asList("", "\0", "0", "a", " ", "\n", "\r\n", "\u03C0",
            "hello\tword");
    for (String expected : expectedList) {
      assertThat(fromBase64(toBase64(expected)),
          is(new ByteString(expected.getBytes(UTF_8))));
    }
    assertThat("546869732069732061207465737420537472696e672e",
        is(fromBase64("VGhpcyB  pcyBh\rIHRlc3Qg\tU3Ry\naW5nLg==").toString()));
    assertThat(fromBase64("-1"), nullValue());
  }

  @Test void testToBase64() {
    final String s = ""
        + "This is a test String. check resulte out of 76This is a test String."
        + "This is a test String.This is a test String.This is a test String."
        + "This is a test String. This is a test String. check resulte out of 76"
        + "This is a test String.This is a test String.This is a test String."
        + "This is a test String.This is a test String. This is a test String. "
        + "check resulte out of 76This is a test String.This is a test String."
        + "This is a test String.This is a test String.This is a test String.";
    final String actual = ""
        + "VGhpcyBpcyBhIHRlc3QgU3RyaW5nLiBjaGVjayByZXN1bHRlIG91dCBvZiA3NlRoaXMgaXMgYSB0\n"
        + "ZXN0IFN0cmluZy5UaGlzIGlzIGEgdGVzdCBTdHJpbmcuVGhpcyBpcyBhIHRlc3QgU3RyaW5nLlRo\n"
        + "aXMgaXMgYSB0ZXN0IFN0cmluZy5UaGlzIGlzIGEgdGVzdCBTdHJpbmcuIFRoaXMgaXMgYSB0ZXN0\n"
        + "IFN0cmluZy4gY2hlY2sgcmVzdWx0ZSBvdXQgb2YgNzZUaGlzIGlzIGEgdGVzdCBTdHJpbmcuVGhp\n"
        + "cyBpcyBhIHRlc3QgU3RyaW5nLlRoaXMgaXMgYSB0ZXN0IFN0cmluZy5UaGlzIGlzIGEgdGVzdCBT\n"
        + "dHJpbmcuVGhpcyBpcyBhIHRlc3QgU3RyaW5nLiBUaGlzIGlzIGEgdGVzdCBTdHJpbmcuIGNoZWNr\n"
        + "IHJlc3VsdGUgb3V0IG9mIDc2VGhpcyBpcyBhIHRlc3QgU3RyaW5nLlRoaXMgaXMgYSB0ZXN0IFN0\n"
        + "cmluZy5UaGlzIGlzIGEgdGVzdCBTdHJpbmcuVGhpcyBpcyBhIHRlc3QgU3RyaW5nLlRoaXMgaXMg\n"
        + "YSB0ZXN0IFN0cmluZy4=";
    assertThat(toBase64(s), is(actual));
    assertThat(toBase64(""), is(""));
  }

  @Test void testUpper() {
    assertThat(upper("A bCd iIjk"), is("A BCD IIJK"));
  }

  @Test void testInitcap() {
    assertThat(initcap("aA"), is("Aa"));
    assertThat(initcap("zz"), is("Zz"));
    assertThat(initcap("AZ"), is("Az"));
    assertThat(initcap("tRy a littlE  "), is("Try A Little  "));
    assertThat(initcap("won't it?no"), is("Won'T It?No"));
    assertThat(initcap("1A"), is("1a"));
    assertThat(initcap(" b0123B"), is(" B0123b"));
  }

  @Test void testLesser() {
    assertThat(lesser("a", "bc"), is("a"));
    assertThat(lesser("bc", "ac"), is("ac"));
    assertThat(lesser("a", null), is("a"));
    assertThat(lesser(null, "a"), is("a"));
    assertThat(lesser((String) null, null), nullValue());
  }

  @Test void testGreater() {
    assertThat(greater("a", "bc"), is("bc"));
    assertThat(greater("bc", "ac"), is("bc"));
    assertThat(greater("a", null), is("a"));
    assertThat(greater(null, "a"), is("a"));
    assertThat(greater((String) null, null), nullValue());
  }

  /** Test for {@link SqlFunctions#rtrim}. */
  @Test void testRtrim() {
    assertThat(rtrim(""), is(""));
    assertThat(rtrim("    "), is(""));
    assertThat(rtrim("   x  "), is("   x"));
    assertThat(rtrim("   x "), is("   x"));
    assertThat(rtrim("   x y "), is("   x y"));
    assertThat(rtrim("   x"), is("   x"));
    assertThat(rtrim("x"), is("x"));
  }

  /** Test for {@link SqlFunctions#ltrim}. */
  @Test void testLtrim() {
    assertThat(ltrim(""), is(""));
    assertThat(ltrim("    "), is(""));
    assertThat(ltrim("   x  "), is("x  "));
    assertThat(ltrim("   x "), is("x "));
    assertThat(ltrim("x y "), is("x y "));
    assertThat(ltrim("   x"), is("x"));
    assertThat(ltrim("x"), is("x"));
  }

  /** Test for {@link SqlFunctions#trim}. */
  @Test void testTrim() {
    assertThat(trimSpacesBoth(""), is(""));
    assertThat(trimSpacesBoth("    "), is(""));
    assertThat(trimSpacesBoth("   x  "), is("x"));
    assertThat(trimSpacesBoth("   x "), is("x"));
    assertThat(trimSpacesBoth("   x y "), is("x y"));
    assertThat(trimSpacesBoth("   x"), is("x"));
    assertThat(trimSpacesBoth("x"), is("x"));
  }

  /** Test for {@link SqlFunctions#overlay}. */
  @Test void testOverlay() {
    assertThat(overlay("HelloWorld", "Java", 6), is("HelloJavad"));
    assertThat(overlay("Hello World", "World", 1), is("World World"));
    assertThat(overlay("HelloWorld", "Java", 6, 5), is("HelloJava"));
    assertThat(overlay("HelloWorld", "Java", 6, 0), is("HelloJavaWorld"));
  }


  static String trimSpacesBoth(String s) {
    return trim(true, true, " ", s);
  }

  @Test void testFloor() {
    checkFloor(0, 10, 0);
    checkFloor(27, 10, 20);
    checkFloor(30, 10, 30);
    checkFloor(-30, 10, -30);
    checkFloor(-27, 10, -30);
  }

  private void checkFloor(int x, int y, int result) {
    assertThat(SqlFunctions.floor(x, y), is(result));
    assertThat(SqlFunctions.floor((long) x, (long) y), is((long) result));
    assertThat(SqlFunctions.floor((short) x, (short) y), is((short) result));
    assertThat(SqlFunctions.floor((byte) x, (byte) y), is((byte) result));
    assertThat(
        SqlFunctions.floor(BigDecimal.valueOf(x), BigDecimal.valueOf(y)),
        is(BigDecimal.valueOf(result)));
  }

  @Test void testCeil() {
    checkCeil(0, 10, 0);
    checkCeil(27, 10, 30);
    checkCeil(30, 10, 30);
    checkCeil(-30, 10, -30);
    checkCeil(-27, 10, -20);
    checkCeil(-27, 1, -27);
  }

  private void checkCeil(int x, int y, int result) {
    assertThat(SqlFunctions.ceil(x, y), is(result));
    assertThat(SqlFunctions.ceil((long) x, (long) y), is((long) result));
    assertThat(SqlFunctions.ceil((short) x, (short) y), is((short) result));
    assertThat(SqlFunctions.ceil((byte) x, (byte) y), is((byte) result));
    assertThat(
        SqlFunctions.ceil(BigDecimal.valueOf(x), BigDecimal.valueOf(y)),
        is(BigDecimal.valueOf(result)));
  }

  /** Unit test for
   * {@link Utilities#compare(java.util.List, java.util.List)}. */
  @Test void testCompare() {
    final List<String> ac = Arrays.asList("a", "c");
    final List<String> abc = Arrays.asList("a", "b", "c");
    final List<String> a = Collections.singletonList("a");
    final List<String> empty = Collections.emptyList();
    assertThat(Utilities.compare(ac, ac), is(0));
    assertThat(Utilities.compare(ac, new ArrayList<>(ac)), is(0));
    assertThat(Utilities.compare(a, ac), is(-1));
    assertThat(Utilities.compare(empty, ac), is(-1));
    assertThat(Utilities.compare(ac, a), is(1));
    assertThat(Utilities.compare(ac, abc), is(1));
    assertThat(Utilities.compare(ac, empty), is(1));
    assertThat(Utilities.compare(empty, empty), is(0));
  }

  /** Composite null keys compare equally for sorting, but must not match in a merge join. */
  @Test void testCompareCompositeNullKeys() {
    final Object key = new Object[]{1, null};
    final Predicate1<Object> containsNull = row -> ((Object[]) row)[1] == null;
    assertThat(Utilities.compareCompositeNullsFirst(null, null), is(0));
    assertThat(Utilities.compareCompositeNullsLast(null, null), is(0));
    assertThat(Utilities.compareCompositeNullsLastForMergeJoin(null, key), is(1));
    assertThat(Utilities.compareCompositeNullsLastForMergeJoin(key, null), is(-1));
    assertThat(Utilities.compareCompositeNullsLast(key, new Object[]{1, null}), is(0));
    // The exception class is private; obtain it from the scalar comparator
    // and verify that composite comparisons use the same merge join signal.
    final RuntimeException exception =
        assertThrows(RuntimeException.class,
            () -> Utilities.compareNullsLastForMergeJoin(null, null));
    assertThrows(exception.getClass(),
        () -> Utilities.compareCompositeNullsLastForMergeJoin(null, null));
    assertThrows(exception.getClass(),
        () -> Utilities.compareCompositeNullsLastForMergeJoin(key, new Object[]{1, null},
            containsNull));
    // A NULL field must not change the ordering of unequal keys.
    final Object nextKey = new Object[]{2, null};
    assertThat(Utilities.compareCompositeNullsLastForMergeJoin(key, nextKey, containsNull), is(-1));
    assertThat(Utilities.compareCompositeNullsLastForMergeJoin(nextKey, key, containsNull), is(1));
  }

  @Test void testTruncateLong() {
    assertThat(SqlFunctions.truncate(12345L, 1000L), is(12000L));
    assertThat(SqlFunctions.truncate(12000L, 1000L), is(12000L));
    assertThat(SqlFunctions.truncate(12001L, 1000L), is(12000L));
    assertThat(SqlFunctions.truncate(11999L, 1000L), is(11000L));

    assertThat(SqlFunctions.truncate(-12345L, 1000L), is(-13000L));
    assertThat(SqlFunctions.truncate(-12000L, 1000L), is(-12000L));
    assertThat(SqlFunctions.truncate(-12001L, 1000L), is(-13000L));
    assertThat(SqlFunctions.truncate(-11999L, 1000L), is(-12000L));
  }

  @Test void testTruncateInt() {
    assertThat(SqlFunctions.truncate(12345, 1000), is(12000));
    assertThat(SqlFunctions.truncate(12000, 1000), is(12000));
    assertThat(SqlFunctions.truncate(12001, 1000), is(12000));
    assertThat(SqlFunctions.truncate(11999, 1000), is(11000));

    assertThat(SqlFunctions.truncate(-12345, 1000), is(-13000));
    assertThat(SqlFunctions.truncate(-12000, 1000), is(-12000));
    assertThat(SqlFunctions.truncate(-12001, 1000), is(-13000));
    assertThat(SqlFunctions.truncate(-11999, 1000), is(-12000));

    assertThat(SqlFunctions.round(12345, 1000), is(12000));
    assertThat(SqlFunctions.round(12845, 1000), is(13000));
    assertThat(SqlFunctions.round(-12345, 1000), is(-12000));
    assertThat(SqlFunctions.round(-12845, 1000), is(-13000));
  }

  @Test void testSTruncateDouble() {
    assertThat(SqlFunctions.struncate(12.345d, 3), closeTo(12.345d, 0.001));
    assertThat(SqlFunctions.struncate(12.345d, 2), closeTo(12.340d, 0.001));
    assertThat(SqlFunctions.struncate(12.345d, 1), closeTo(12.300d, 0.001));
    assertThat(SqlFunctions.struncate(12.999d, 0), closeTo(12.000d, 0.001));

    assertThat(SqlFunctions.struncate(-12.345d, 3), closeTo(-12.345d, 0.001));
    assertThat(SqlFunctions.struncate(-12.345d, 2), closeTo(-12.340d, 0.001));
    assertThat(SqlFunctions.struncate(-12.345d, 1), closeTo(-12.300d, 0.001));
    assertThat(SqlFunctions.struncate(-12.999d, 0), closeTo(-12.000d, 0.001));

    assertThat(SqlFunctions.struncate(12345d, -3), closeTo(12000d, 0.001));
    assertThat(SqlFunctions.struncate(12000d, -3), closeTo(12000d, 0.001));
    assertThat(SqlFunctions.struncate(12001d, -3), closeTo(12000d, 0.001));
    assertThat(SqlFunctions.struncate(12000d, -4), closeTo(10000d, 0.001));
    assertThat(SqlFunctions.struncate(12000d, -5), closeTo(0d, 0.001));
    assertThat(SqlFunctions.struncate(11999d, -3), closeTo(11000d, 0.001));

    assertThat(SqlFunctions.struncate(-12345d, -3), closeTo(-12000d, 0.001));
    assertThat(SqlFunctions.struncate(-12000d, -3), closeTo(-12000d, 0.001));
    assertThat(SqlFunctions.struncate(-11999d, -3), closeTo(-11000d, 0.001));
    assertThat(SqlFunctions.struncate(-12000d, -4), closeTo(-10000d, 0.001));
    assertThat(SqlFunctions.struncate(-12000d, -5), closeTo(0d, 0.001));
  }

  @Test void testSTruncateLong() {
    assertThat(SqlFunctions.struncate(12345L, -3), is(12000L));
    assertThat(SqlFunctions.struncate(12000L, -3), is(12000L));
    assertThat(SqlFunctions.struncate(12001L, -3), is(12000L));
    assertThat(SqlFunctions.struncate(12000L, -4), is(10000L));
    assertThat(SqlFunctions.struncate(12000L, -5), is(0L));
    assertThat(SqlFunctions.struncate(11999L, -3), is(11000L));

    assertThat(SqlFunctions.struncate(-12345L, -3), is(-12000L));
    assertThat(SqlFunctions.struncate(-12000L, -3), is(-12000L));
    assertThat(SqlFunctions.struncate(-11999L, -3), is(-11000L));
    assertThat(SqlFunctions.struncate(-12000L, -4), is(-10000L));
    assertThat(SqlFunctions.struncate(-12000L, -5), is(0L));
  }

  @Test void testSTruncateInt() {
    assertThat(SqlFunctions.struncate(12345, -3), is(12000));
    assertThat(SqlFunctions.struncate(12000, -3), is(12000));
    assertThat(SqlFunctions.struncate(12001, -3), is(12000));
    assertThat(SqlFunctions.struncate(12000, -4), is(10000));
    assertThat(SqlFunctions.struncate(12000, -5), is(0));
    assertThat(SqlFunctions.struncate(11999, -3), is(11000));

    assertThat(SqlFunctions.struncate(-12345, -3), is(-12000));
    assertThat(SqlFunctions.struncate(-12000, -3), is(-12000));
    assertThat(SqlFunctions.struncate(-11999, -3), is(-11000));
    assertThat(SqlFunctions.struncate(-12000, -4), is(-10000));
    assertThat(SqlFunctions.struncate(-12000, -5), is(0));
  }

  @Test void testSRoundDouble() {
    assertThat(SqlFunctions.sround(12.345d, 3), closeTo(12.345d, 0.001));
    assertThat(SqlFunctions.sround(12.345d, 2), closeTo(12.350d, 0.001));
    assertThat(SqlFunctions.sround(12.345d, 1), closeTo(12.300d, 0.001));
    assertThat(SqlFunctions.sround(12.999d, 2), closeTo(13.000d, 0.001));
    assertThat(SqlFunctions.sround(12.999d, 1), closeTo(13.000d, 0.001));
    assertThat(SqlFunctions.sround(12.999d, 0), closeTo(13.000d, 0.001));

    assertThat(SqlFunctions.sround(-12.345d, 3), closeTo(-12.345d, 0.001));
    assertThat(SqlFunctions.sround(-12.345d, 2), closeTo(-12.350d, 0.001));
    assertThat(SqlFunctions.sround(-12.345d, 1), closeTo(-12.300d, 0.001));
    assertThat(SqlFunctions.sround(-12.999d, 2), closeTo(-13.000d, 0.001));
    assertThat(SqlFunctions.sround(-12.999d, 1), closeTo(-13.000d, 0.001));
    assertThat(SqlFunctions.sround(-12.999d, 0), closeTo(-13.000d, 0.001));

    assertThat(SqlFunctions.sround(12345d, -1), closeTo(12350d, 0.001));
    assertThat(SqlFunctions.sround(12345d, -2), closeTo(12300d, 0.001));
    assertThat(SqlFunctions.sround(12345d, -3), closeTo(12000d, 0.001));
    assertThat(SqlFunctions.sround(12000d, -3), closeTo(12000d, 0.001));
    assertThat(SqlFunctions.sround(12001d, -3), closeTo(12000d, 0.001));
    assertThat(SqlFunctions.sround(12000d, -4), closeTo(10000d, 0.001));
    assertThat(SqlFunctions.sround(12000d, -5), closeTo(0d, 0.001));
    assertThat(SqlFunctions.sround(11999d, -3), closeTo(12000d, 0.001));

    assertThat(SqlFunctions.sround(-12345d, -1), closeTo(-12350d, 0.001));
    assertThat(SqlFunctions.sround(-12345d, -2), closeTo(-12300d, 0.001));
    assertThat(SqlFunctions.sround(-12345d, -3), closeTo(-12000d, 0.001));
    assertThat(SqlFunctions.sround(-12000d, -3), closeTo(-12000d, 0.001));
    assertThat(SqlFunctions.sround(-11999d, -3), closeTo(-12000d, 0.001));
    assertThat(SqlFunctions.sround(-12000d, -4), closeTo(-10000d, 0.001));
    assertThat(SqlFunctions.sround(-12000d, -5), closeTo(0d, 0.001));
  }

  @Test void testSRoundLong() {
    assertThat(SqlFunctions.sround(12345L, -1), is(12350L));
    assertThat(SqlFunctions.sround(12345L, -2), is(12300L));
    assertThat(SqlFunctions.sround(12345L, -3), is(12000L));
    assertThat(SqlFunctions.sround(12000L, -3), is(12000L));
    assertThat(SqlFunctions.sround(12001L, -3), is(12000L));
    assertThat(SqlFunctions.sround(12000L, -4), is(10000L));
    assertThat(SqlFunctions.sround(12000L, -5), is(0L));
    assertThat(SqlFunctions.sround(11999L, -3), is(12000L));

    assertThat(SqlFunctions.sround(-12345L, -1), is(-12350L));
    assertThat(SqlFunctions.sround(-12345L, -2), is(-12300L));
    assertThat(SqlFunctions.sround(-12345L, -3), is(-12000L));
    assertThat(SqlFunctions.sround(-12000L, -3), is(-12000L));
    assertThat(SqlFunctions.sround(-11999L, -3), is(-12000L));
    assertThat(SqlFunctions.sround(-12000L, -4), is(-10000L));
    assertThat(SqlFunctions.sround(-12000L, -5), is(0L));
  }

  @Test void testSRoundInt() {
    assertThat(SqlFunctions.sround(12345, -1), is(12350));
    assertThat(SqlFunctions.sround(12345, -2), is(12300));
    assertThat(SqlFunctions.sround(12345, -3), is(12000));
    assertThat(SqlFunctions.sround(12000, -3), is(12000));
    assertThat(SqlFunctions.sround(12001, -3), is(12000));
    assertThat(SqlFunctions.sround(12000, -4), is(10000));
    assertThat(SqlFunctions.sround(12000, -5), is(0));
    assertThat(SqlFunctions.sround(11999, -3), is(12000));

    assertThat(SqlFunctions.sround(-12345, -1), is(-12350));
    assertThat(SqlFunctions.sround(-12345, -2), is(-12300));
    assertThat(SqlFunctions.sround(-12345, -3), is(-12000));
    assertThat(SqlFunctions.sround(-12000, -3), is(-12000));
    assertThat(SqlFunctions.sround(-11999, -3), is(-12000));
    assertThat(SqlFunctions.sround(-12000, -4), is(-10000));
    assertThat(SqlFunctions.sround(-12000, -5), is(0));
  }

  @Test void testSplit() {
    assertThat("no occurrence of delimiter",
        SqlFunctions.split("abc", ","), is(list("abc")));
    assertThat("delimiter in middle",
        SqlFunctions.split("abc", "b"), is(list("a", "c")));
    assertThat("delimiter at end",
        SqlFunctions.split("abc", "c"), is(list("ab", "")));
    assertThat("delimiter at start",
        SqlFunctions.split("abc", "a"), is(list("", "bc")));
    assertThat("empty delimiter",
        SqlFunctions.split("abc", ""), is(list("abc")));
    assertThat("empty delimiter and string",
        SqlFunctions.split("", ""), is(list()));
    assertThat("empty string",
        SqlFunctions.split("", ","), is(list()));
    assertThat("long delimiter (occurs at start)",
        SqlFunctions.split("abracadabra", "ab"), is(list("", "racad", "ra")));
    assertThat("long delimiter (occurs at end)",
        SqlFunctions.split("sabracadabrab", "ab"),
        is(list("s", "racad", "r", "")));

    // Same as above but for ByteString
    final ByteString a = ByteString.of("aa", 16);
    final ByteString ab = ByteString.of("aabb", 16);
    final ByteString abc = ByteString.of("aabbcc", 16);
    final ByteString abracadabra = ByteString.of("aabb44aaccaaddaabb44aa", 16);
    final ByteString b = ByteString.of("bb", 16);
    final ByteString bc = ByteString.of("bbcc", 16);
    final ByteString c = ByteString.of("cc", 16);
    final ByteString f = ByteString.of("ff", 16);
    final ByteString r = ByteString.of("44", 16);
    final ByteString ra = ByteString.of("44aa", 16);
    final ByteString racad = ByteString.of("44aaccaadd", 16);
    final ByteString empty = ByteString.of("", 16);
    final ByteString s = ByteString.of("55", 16);
    final ByteString sabracadabrab =
        ByteString.of("55", 16).concat(abracadabra).concat(b);
    assertThat("no occurrence of delimiter",
        SqlFunctions.split(abc, f), is(list(abc)));
    assertThat("delimiter in middle",
        SqlFunctions.split(abc, b), is(list(a, c)));
    assertThat("delimiter at end",
        SqlFunctions.split(abc, c), is(list(ab, empty)));
    assertThat("delimiter at start",
        SqlFunctions.split(abc, a), is(list(empty, bc)));
    assertThat("empty delimiter",
        SqlFunctions.split(abc, empty), is(list(abc)));
    assertThat("empty delimiter and string",
        SqlFunctions.split(empty, empty), is(list()));
    assertThat("empty string",
        SqlFunctions.split(empty, f), is(list()));
    assertThat("long delimiter (occurs at start)",
        SqlFunctions.split(abracadabra, ab), is(list(empty, racad, ra)));
    assertThat("long delimiter (occurs at end)",
        SqlFunctions.split(sabracadabrab, ab),
        is(list(s, racad, r, empty)));
  }

  @Test void testSplitPart() {
    assertThat(SqlFunctions.splitPart("abc~@~def~@~ghi", "~@~", 2), is("def"));
    assertThat(SqlFunctions.splitPart("abc,def,ghi,jkl", ",", -2), is("ghi"));

    assertThat(SqlFunctions.splitPart("abc,,ghi", ",", 2), is(""));
    assertThat(SqlFunctions.splitPart("", ",", 1), is(""));
    // Tested on Postgres 17: empty delimiter
    assertThat(SqlFunctions.splitPart("abc", "", 1), is("abc"));
    assertThat(SqlFunctions.splitPart("abc", "", 2), is(""));
    assertThat(SqlFunctions.splitPart("abc,def", ",", 0), is(""));

    assertThat(SqlFunctions.splitPart("abc,def", ",", 3), is(""));
    assertThat(SqlFunctions.splitPart("abc,def", ",", -3), is(""));

    // Test case for https://issues.apache.org/jira/browse/CALCITE-7468
    // The SPLIT_PART implementation is incorrect for regex patterns
    assertThat(SqlFunctions.splitPart("abc.def", ".", 1), is("abc"));
  }

  @Test void testByteString() {
    final byte[] bytes = {(byte) 0xAB, (byte) 0xFF};
    final ByteString byteString = new ByteString(bytes);
    assertThat(byteString.length(), is(2));
    assertThat(byteString, hasToString("abff"));
    assertThat(byteString.toString(16), is("abff"));
    assertThat(byteString.toString(2), is("1010101111111111"));

    final ByteString emptyByteString = new ByteString(new byte[0]);
    assertThat(emptyByteString.length(), is(0));
    assertThat(emptyByteString, hasToString(""));
    assertThat(emptyByteString.toString(16), is(""));
    assertThat(emptyByteString.toString(2), is(""));

    assertThat(ByteString.EMPTY, is(emptyByteString));

    assertThat(byteString.substring(1, 2), hasToString("ff"));
    assertThat(byteString.substring(0, 2), hasToString("abff"));
    assertThat(byteString.substring(2, 2), hasToString(""));

    // Add empty string, get original string back
    assertSame(byteString.concat(emptyByteString), byteString);
    final ByteString byteString1 = new ByteString(new byte[]{(byte) 12});
    assertThat(byteString.concat(byteString1), hasToString("abff0c"));

    final byte[] bytes3 = {(byte) 0xFF};
    final ByteString byteString3 = new ByteString(bytes3);

    assertThat(byteString.indexOf(emptyByteString), is(0));
    assertThat(byteString.indexOf(byteString1), is(-1));
    assertThat(byteString.indexOf(byteString3), is(1));
    assertThat(byteString3.indexOf(byteString), is(-1));

    thereAndBack(bytes);
    thereAndBack(emptyByteString.getBytes());
    thereAndBack(new byte[]{10, 0, 29, -80});

    assertThat(ByteString.of("ab12", 16).toString(16), equalTo("ab12"));
    assertThat(ByteString.of("AB0001DdeAD3", 16).toString(16),
        equalTo("ab0001ddead3"));
    assertThat(ByteString.of("", 16), equalTo(emptyByteString));
    try {
      ByteString x = ByteString.of("ABg0", 16);
      fail("expected error, got " + x);
    } catch (IllegalArgumentException e) {
      assertThat(e.getMessage(), equalTo("invalid hex character: g"));
    }
    try {
      ByteString x = ByteString.of("ABC", 16);
      fail("expected error, got " + x);
    } catch (IllegalArgumentException e) {
      assertThat(e.getMessage(), equalTo("hex string has odd length"));
    }

    final byte[] bytes4 = {10, 0, 1, -80};
    final ByteString byteString4 = new ByteString(bytes4);
    final byte[] bytes5 = {10, 0, 1, 127};
    final ByteString byteString5 = new ByteString(bytes5);
    final ByteString byteString6 = new ByteString(bytes4);

    assertThat(byteString4.compareTo(byteString5) > 0, is(true));
    assertThat(byteString4.compareTo(byteString6) == 0, is(true));
    assertThat(byteString5.compareTo(byteString4) < 0, is(true));
  }

  private void thereAndBack(byte[] bytes) {
    final ByteString byteString = new ByteString(bytes);
    final byte[] bytes2 = byteString.getBytes();
    assertThat(bytes, equalTo(bytes2));

    final String base64String = byteString.toBase64String();
    final ByteString byteString1 = ByteString.ofBase64(base64String);
    assertThat(byteString, equalTo(byteString1));
  }

  @Test void testEqWithAny() {
    // Non-numeric same type equality check
    assertThat(SqlFunctions.eqAny("hello", "hello"), is(true));

    // Numeric types equality check
    assertThat(SqlFunctions.eqAny(1, 1L), is(true));
    assertThat(SqlFunctions.eqAny(1, 1.0D), is(true));
    assertThat(SqlFunctions.eqAny(1L, 1.0D), is(true));
    assertThat(SqlFunctions.eqAny(new BigDecimal(1L), 1), is(true));
    assertThat(SqlFunctions.eqAny(new BigDecimal(1L), 1L), is(true));
    assertThat(SqlFunctions.eqAny(new BigDecimal(1L), 1.0D), is(true));
    assertThat(SqlFunctions.eqAny(new BigDecimal(1L), new BigDecimal(1.0D)),
        is(true));

    // Non-numeric different type equality check
    assertThat(SqlFunctions.eqAny("2", 2), is(false));
  }

  @Test void testNeWithAny() {
    // Non-numeric same type inequality check
    assertThat(SqlFunctions.neAny("hello", "world"), is(true));

    // Numeric types inequality check
    assertThat(SqlFunctions.neAny(1, 2L), is(true));
    assertThat(SqlFunctions.neAny(1, 2.0D), is(true));
    assertThat(SqlFunctions.neAny(1L, 2.0D), is(true));
    assertThat(SqlFunctions.neAny(new BigDecimal(2L), 1), is(true));
    assertThat(SqlFunctions.neAny(new BigDecimal(2L), 1L), is(true));
    assertThat(SqlFunctions.neAny(new BigDecimal(2L), 1.0D), is(true));
    assertThat(SqlFunctions.neAny(new BigDecimal(2L), new BigDecimal(1.0D)),
        is(true));

    // Non-numeric different type inequality check
    assertThat(SqlFunctions.neAny("2", 2), is(true));
  }

  @Test void testLtWithAny() {
    // Non-numeric same type "less then" check
    assertThat(SqlFunctions.ltAny("apple", "banana"), is(true));

    // Numeric types "less than" check
    assertThat(SqlFunctions.ltAny(1, 2L), is(true));
    assertThat(SqlFunctions.ltAny(1, 2.0D), is(true));
    assertThat(SqlFunctions.ltAny(1L, 2.0D), is(true));
    assertThat(SqlFunctions.ltAny(new BigDecimal(1L), 2), is(true));
    assertThat(SqlFunctions.ltAny(new BigDecimal(1L), 2L), is(true));
    assertThat(SqlFunctions.ltAny(new BigDecimal(1L), 2.0D), is(true));
    assertThat(SqlFunctions.ltAny(new BigDecimal(1L), new BigDecimal(2.0D)),
        is(true));

    // Non-numeric different type but both implements Comparable
    // "less than" check
    try {
      assertThat(SqlFunctions.ltAny("1", 2L), is(false));
      fail("'lt' on non-numeric different type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for comparison: class java.lang.String < "
              + "class java.lang.Long"));
    }
  }

  @Test void testLeWithAny() {
    // Non-numeric same type "less or equal" check
    assertThat(SqlFunctions.leAny("apple", "banana"), is(true));
    assertThat(SqlFunctions.leAny("apple", "apple"), is(true));

    // Numeric types "less or equal" check
    assertThat(SqlFunctions.leAny(1, 2L), is(true));
    assertThat(SqlFunctions.leAny(1, 1L), is(true));
    assertThat(SqlFunctions.leAny(1, 2.0D), is(true));
    assertThat(SqlFunctions.leAny(1, 1.0D), is(true));
    assertThat(SqlFunctions.leAny(1L, 2.0D), is(true));
    assertThat(SqlFunctions.leAny(1L, 1.0D), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), 2), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), 1), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), 2L), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), 1L), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), 2.0D), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), 1.0D), is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), new BigDecimal(2.0D)),
        is(true));
    assertThat(SqlFunctions.leAny(new BigDecimal(1L), new BigDecimal(1.0D)),
        is(true));

    // Non-numeric different type but both implements Comparable
    // "less or equal" check
    try {
      assertThat(SqlFunctions.leAny("2", 2L), is(false));
      fail("'le' on non-numeric different type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for comparison: class java.lang.String <= "
              + "class java.lang.Long"));
    }
  }

  @Test void testGtWithAny() {
    // Non-numeric same type "greater then" check
    assertThat(SqlFunctions.gtAny("banana", "apple"), is(true));

    // Numeric types "greater than" check
    assertThat(SqlFunctions.gtAny(2, 1L), is(true));
    assertThat(SqlFunctions.gtAny(2, 1.0D), is(true));
    assertThat(SqlFunctions.gtAny(2L, 1.0D), is(true));
    assertThat(SqlFunctions.gtAny(new BigDecimal(2L), 1), is(true));
    assertThat(SqlFunctions.gtAny(new BigDecimal(2L), 1L), is(true));
    assertThat(SqlFunctions.gtAny(new BigDecimal(2L), 1.0D), is(true));
    assertThat(SqlFunctions.gtAny(new BigDecimal(2L), new BigDecimal(1.0D)),
        is(true));

    // Non-numeric different type but both implements Comparable
    // "greater than" check
    try {
      assertThat(SqlFunctions.gtAny("2", 1L), is(false));
      fail("'gt' on non-numeric different type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for comparison: class java.lang.String > "
              + "class java.lang.Long"));
    }
  }

  @Test void testGeWithAny() {
    // Non-numeric same type "greater or equal" check
    assertThat(SqlFunctions.geAny("banana", "apple"), is(true));
    assertThat(SqlFunctions.geAny("apple", "apple"), is(true));

    // Numeric types "greater or equal" check
    assertThat(SqlFunctions.geAny(2, 1L), is(true));
    assertThat(SqlFunctions.geAny(1, 1L), is(true));
    assertThat(SqlFunctions.geAny(2, 1.0D), is(true));
    assertThat(SqlFunctions.geAny(1, 1.0D), is(true));
    assertThat(SqlFunctions.geAny(2L, 1.0D), is(true));
    assertThat(SqlFunctions.geAny(1L, 1.0D), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(2L), 1), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(1L), 1), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(2L), 1L), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(1L), 1L), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(2L), 1.0D), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(1L), 1.0D), is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(2L), new BigDecimal(1.0D)),
        is(true));
    assertThat(SqlFunctions.geAny(new BigDecimal(1L), new BigDecimal(1.0D)),
        is(true));

    // Non-numeric different type but both implements Comparable
    // "greater or equal" check
    try {
      assertThat(SqlFunctions.geAny("2", 2L), is(false));
      fail("'ge' on non-numeric different type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for comparison: class java.lang.String >= "
              + "class java.lang.Long"));
    }
  }

  @Test void testPlusAny() {
    // null parameters
    assertThat(SqlFunctions.plusAny(null, null), nullValue());
    assertThat(SqlFunctions.plusAny(null, 1), nullValue());
    assertThat(SqlFunctions.plusAny(1, null), nullValue());

    // Numeric types
    assertThat(SqlFunctions.plusAny(2, 1L), is((Object) new BigDecimal(3)));
    assertThat(SqlFunctions.plusAny(2, 1.0D), is((Object) new BigDecimal(3)));
    assertThat(SqlFunctions.plusAny(2L, 1.0D), is((Object) new BigDecimal(3)));
    assertThat(SqlFunctions.plusAny(new BigDecimal(2L), 1),
        is((Object) new BigDecimal(3)));
    assertThat(SqlFunctions.plusAny(new BigDecimal(2L), 1L),
        is((Object) new BigDecimal(3)));
    assertThat(SqlFunctions.plusAny(new BigDecimal(2L), 1.0D),
        is((Object) new BigDecimal(3)));
    assertThat(SqlFunctions.plusAny(new BigDecimal(2L), new BigDecimal(1.0D)),
        is((Object) new BigDecimal(3)));

    // Non-numeric type
    try {
      SqlFunctions.plusAny("2", 2L);
      fail("'plus' on non-numeric type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for arithmetic: class java.lang.String + "
              + "class java.lang.Long"));
    }
  }

  @Test void testMinusAny() {
    // null parameters
    assertThat(SqlFunctions.minusAny(null, null), nullValue());
    assertThat(SqlFunctions.minusAny(null, 1), nullValue());
    assertThat(SqlFunctions.minusAny(1, null), nullValue());

    // Numeric types
    assertThat(SqlFunctions.minusAny(2, 1L), is((Object) new BigDecimal(1)));
    assertThat(SqlFunctions.minusAny(2, 1.0D), is((Object) new BigDecimal(1)));
    assertThat(SqlFunctions.minusAny(2L, 1.0D), is((Object) new BigDecimal(1)));
    assertThat(SqlFunctions.minusAny(new BigDecimal(2L), 1),
        is((Object) new BigDecimal(1)));
    assertThat(SqlFunctions.minusAny(new BigDecimal(2L), 1L),
        is((Object) new BigDecimal(1)));
    assertThat(SqlFunctions.minusAny(new BigDecimal(2L), 1.0D),
        is((Object) new BigDecimal(1)));
    assertThat(SqlFunctions.minusAny(new BigDecimal(2L), new BigDecimal(1.0D)),
        is((Object) new BigDecimal(1)));

    // Non-numeric type
    try {
      SqlFunctions.minusAny("2", 2L);
      fail("'minus' on non-numeric type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for arithmetic: class java.lang.String - "
              + "class java.lang.Long"));
    }
  }

  @Test void testMultiplyAny() {
    // null parameters
    assertThat(SqlFunctions.multiplyAny(null, null), nullValue());
    assertThat(SqlFunctions.multiplyAny(null, 1), nullValue());
    assertThat(SqlFunctions.multiplyAny(1, null), nullValue());

    // Numeric types
    assertThat(SqlFunctions.multiplyAny(2, 1L), is(new BigDecimal(2)));
    assertThat(SqlFunctions.multiplyAny(2, 1.0D),
        is(new BigDecimal(2)));
    assertThat(SqlFunctions.multiplyAny(2L, 1.0D),
        is(new BigDecimal(2)));
    assertThat(SqlFunctions.multiplyAny(new BigDecimal(2L), 1),
        is(new BigDecimal(2)));
    assertThat(SqlFunctions.multiplyAny(new BigDecimal(2L), 1L),
        is(new BigDecimal(2)));
    assertThat(SqlFunctions.multiplyAny(new BigDecimal(2L), 1.0D),
        is(new BigDecimal(2)));
    assertThat(SqlFunctions.multiplyAny(new BigDecimal(2L), new BigDecimal(1.0D)),
        is(new BigDecimal(2)));

    // Non-numeric type
    try {
      SqlFunctions.multiplyAny("2", 2L);
      fail("'multiply' on non-numeric type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for arithmetic: class java.lang.String * "
              + "class java.lang.Long"));
    }
  }

  @Test void testDivideAny() {
    // null parameters
    assertThat(SqlFunctions.divideAny(null, null), nullValue());
    assertThat(SqlFunctions.divideAny(null, 1), nullValue());
    assertThat(SqlFunctions.divideAny(1, null), nullValue());

    // Numeric types
    assertThat(SqlFunctions.divideAny(5, 2L),
        is(new BigDecimal("2.5")));
    assertThat(SqlFunctions.divideAny(5, 2.0D),
        is(new BigDecimal("2.5")));
    assertThat(SqlFunctions.divideAny(5L, 2.0D),
        is(new BigDecimal("2.5")));
    assertThat(SqlFunctions.divideAny(new BigDecimal(5L), 2),
        is(new BigDecimal(2.5)));
    assertThat(SqlFunctions.divideAny(new BigDecimal(5L), 2L),
        is(new BigDecimal(2.5)));
    assertThat(SqlFunctions.divideAny(new BigDecimal(5L), 2.0D),
        is(new BigDecimal(2.5)));
    assertThat(SqlFunctions.divideAny(new BigDecimal(5L), new BigDecimal(2.0D)),
        is(new BigDecimal(2.5)));

    // Non-numeric type
    try {
      SqlFunctions.divideAny("5", 2L);
      fail("'divide' on non-numeric type is not possible");
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid types for arithmetic: class java.lang.String / "
              + "class java.lang.Long"));
    }
  }

  @Test void testMultiset() {
    final List<String> abacee = Arrays.asList("a", "b", "a", "c", "e", "e");
    final List<String> adaa = Arrays.asList("a", "d", "a", "a");
    final List<String> addc = Arrays.asList("a", "d", "c", "d", "c");
    final List<String> z = Collections.emptyList();
    assertThat(SqlFunctions.multisetExceptAll(abacee, addc),
        isListOf("b", "a", "e", "e"));
    assertThat(SqlFunctions.multisetExceptAll(abacee, z), is(abacee));
    assertThat(SqlFunctions.multisetExceptAll(z, z), is(z));
    assertThat(SqlFunctions.multisetExceptAll(z, addc), is(z));

    assertThat(SqlFunctions.multisetExceptDistinct(abacee, addc),
        isListOf("b", "e"));
    assertThat(SqlFunctions.multisetExceptDistinct(abacee, z),
        isListOf("a", "b", "c", "e"));
    assertThat(SqlFunctions.multisetExceptDistinct(z, z), is(z));
    assertThat(SqlFunctions.multisetExceptDistinct(z, addc), is(z));

    Matcher<Object> result;
    result = isListOf("a", "c");
    assertThat(SqlFunctions.multisetIntersectAll(abacee, addc),
        result);
    assertThat(SqlFunctions.multisetIntersectAll(abacee, adaa),
        isListOf("a", "a"));
    assertThat(SqlFunctions.multisetIntersectAll(adaa, abacee),
        isListOf("a", "a"));
    assertThat(SqlFunctions.multisetIntersectAll(abacee, z), is(z));
    assertThat(SqlFunctions.multisetIntersectAll(z, z), is(z));
    assertThat(SqlFunctions.multisetIntersectAll(z, addc), is(z));

    assertThat(SqlFunctions.multisetIntersectDistinct(abacee, addc),
        isListOf("a", "c"));
    assertThat(SqlFunctions.multisetIntersectDistinct(abacee, adaa),
        isListOf("a"));
    assertThat(SqlFunctions.multisetIntersectDistinct(adaa, abacee),
        isListOf("a"));
    assertThat(SqlFunctions.multisetIntersectDistinct(abacee, z), is(z));
    assertThat(SqlFunctions.multisetIntersectDistinct(z, z), is(z));
    assertThat(SqlFunctions.multisetIntersectDistinct(z, addc), is(z));

    assertThat(SqlFunctions.multisetUnionAll(abacee, addc),
        isListOf("a", "b", "a", "c", "e", "e", "a", "d", "c", "d", "c"));
    assertThat(SqlFunctions.multisetUnionAll(abacee, z), is(abacee));
    assertThat(SqlFunctions.multisetUnionAll(z, z), is(z));
    assertThat(SqlFunctions.multisetUnionAll(z, addc), is(addc));

    assertThat(SqlFunctions.multisetUnionDistinct(abacee, addc),
        isListOf("a", "b", "c", "d", "e"));
    assertThat(SqlFunctions.multisetUnionDistinct(abacee, z),
        isListOf("a", "b", "c", "e"));
    assertThat(SqlFunctions.multisetUnionDistinct(z, z), is(z));
    assertThat(SqlFunctions.multisetUnionDistinct(z, addc),
        isListOf("a", "c", "d"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7842">[CALCITE-7842]
   * Multiset operators return incorrect results for ROW elements</a>. */
  @Test void testMultisetWithRows() {
    final Object row = new Object[] {1, "Foo"};
    final Object equalRow = new Object[] {1, "Foo"};
    final Object otherRow = new Object[] {2, "Bar"};
    final List<Object> left = list(row, equalRow, otherRow);
    final List<Object> right = list(equalRow);
    assertThat(SqlFunctions.memberOf(row, right), is(true));
    assertThat(SqlFunctions.memberOf(otherRow, right), is(false));
    assertThat(SqlFunctions.isASet(left), is(false));
    assertThat(SqlFunctions.isASet(list(row, otherRow)), is(true));
    assertThat(SqlFunctions.submultisetOf(list(row, otherRow), left), is(true));
    assertThat(SqlFunctions.submultisetOf(list(row, equalRow), right), is(false));
    assertThat(SqlFunctions.multisetIntersectAll(left, right), is(list(row)));
    assertThat(SqlFunctions.multisetIntersectDistinct(left, right), is(list(row)));
    assertThat(SqlFunctions.multisetExceptAll(left, right), is(list(equalRow, otherRow)));
    assertThat(SqlFunctions.multisetExceptDistinct(left, right), is(list(otherRow)));
    final List<?> union = SqlFunctions.multisetUnionDistinct(list(row, equalRow), right);
    assertThat(union, hasSize(1));
    assertSame(row, union.get(0));
    assertThat(SqlFunctions.multisetUnionAll(left, right),
        is(list(row, equalRow, otherRow, equalRow)));
    assertThat(left, is(list(row, equalRow, otherRow)));
    assertThat(right, is(list(equalRow)));

    final List<?> distinct =
        SqlFunctions.multisetUnionDistinct(Collections.singletonList(new Object[] {-31}),
        Collections.singletonList(new Object[] {-30}));
    assertThat(distinct, hasSize(2));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7842">[CALCITE-7842]
   * Multiset operators return incorrect results for ROW elements</a>. */
  @Test void testMultisetIntersectAllCounts() {
    final Object a1 = new Object[] {1, null};
    final Object a2 = new Object[] {1, null};
    final Object b = new Object[] {2, "Bar"};
    final Object equalB = new Object[] {2, "Bar"};
    final List<Object> left = list(a1, b, a2, null, new Object[] {1, null}, b, null);
    final List<Object> right = list(equalB, a2, null, a1, null, null, "other");
    assertThat(SqlFunctions.multisetIntersectAll(left, right), is(list(a1, b, a2, null, null)));
    assertThat(SqlFunctions.multisetIntersectAll(right, left),
        is(list(right.get(0), right.get(1), null, right.get(3), null)));

    // Deep hash zero and its replacement collide, but represent different rows.
    final Object zeroHash = new Object[] {-31};
    final Object collision = new Object[] {-30};
    assertThat(
        SqlFunctions.multisetIntersectAll(list(zeroHash, collision, zeroHash),
        list(new Object[] {-31}, new Object[] {-30}, new Object[] {-30})),
        is(list(zeroHash, collision)));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7842">[CALCITE-7842]
   * Multiset operators return incorrect results for ROW elements</a>. */
  @Test void testMultisetExceptAllCounts() {
    final Object a1 = new Object[] {1, null};
    final Object a2 = new Object[] {1, null};
    final Object a3 = new Object[] {1, null};
    final Object b = new Object[] {2, "Bar"};
    final Object equalB = new Object[] {2, "Bar"};
    final List<Object> left = list(a1, b, a2, null, a3, b, null);
    final List<Object> right = list(equalB, a2, null, a1, null, null, "other");
    assertThat(SqlFunctions.multisetExceptAll(left, right), is(list(a3, b)));
    assertThat(SqlFunctions.multisetExceptAll(right, left), is(list(null, "other")));
    assertThat(SqlFunctions.multisetExceptAll(left, list()), is(left));
    assertThat(SqlFunctions.multisetExceptAll(left, left), is(list()));
    assertThat(left, is(list(a1, b, a2, null, a3, b, null)));
    assertThat(right, is(list(equalB, a2, null, a1, null, null, "other")));

    // Deep hash zero and its replacement collide, but represent different rows.
    final Object zeroHash = new Object[] {-31};
    final Object collision = new Object[] {-30};
    assertThat(
        SqlFunctions.multisetExceptAll(list(zeroHash, collision, zeroHash),
        list(new Object[] {-31}, new Object[] {-30}, new Object[] {-30})),
        is(Collections.singletonList(zeroHash)));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7842">[CALCITE-7842]
   * Multiset operators return incorrect results for ROW elements</a>. */
  @Test void testSubmultisetOfCounts() {
    final Object row = new Object[] {1, null};
    final Object equalRow = new Object[] {1, null};
    final Object other = new Object[] {2, null};
    final List<Object> sub = list(row, equalRow, null);
    final List<Object> multiset = list(equalRow, other, null);
    assertThat(SqlFunctions.submultisetOf(sub, multiset), is(false));
    assertThat(SqlFunctions.submultisetOf(sub, list(equalRow, row, null, other)), is(true));
    assertThat(SqlFunctions.submultisetOf(list(null, null), list(null, other)), is(false));
    assertThat(SqlFunctions.submultisetOf(list(null, null), list(null, null)), is(true));
    assertThat(SqlFunctions.submultisetOf(list(), list()), is(true));
    assertThat(sub, is(list(row, equalRow, null)));
    assertThat(multiset, is(list(equalRow, other, null)));

    // Deep hash zero and its replacement collide, but represent different rows.
    final Object zeroHash = new Object[] {-31};
    final Object collision = new Object[] {-30};
    assertThat(
        SqlFunctions.submultisetOf(list(zeroHash, zeroHash),
        list(new Object[] {-31}, collision)), is(false));
    assertThat(
        SqlFunctions.submultisetOf(list(zeroHash, collision),
        list(new Object[] {-30}, new Object[] {-31})), is(true));
  }

  @Test void testMd5() {
    assertThat("d41d8cd98f00b204e9800998ecf8427e", is(md5("")));
    assertThat("d41d8cd98f00b204e9800998ecf8427e", is(md5(ByteString.of("", 16))));
    assertThat("902fbdd2b1df0c4f70b4a5d23525e932", is(md5("ABC")));
    assertThat("902fbdd2b1df0c4f70b4a5d23525e932",
        is(md5(new ByteString("ABC".getBytes(UTF_8)))));
    try {
      String o = md5((String) null);
      fail("Expected NPE, got " + o);
    } catch (NullPointerException e) {
      // ok
    }
  }

  @Test void testSha1() {
    assertThat("da39a3ee5e6b4b0d3255bfef95601890afd80709", is(sha1("")));
    assertThat("da39a3ee5e6b4b0d3255bfef95601890afd80709", is(sha1(ByteString.of("", 16))));
    assertThat("3c01bdbb26f358bab27f267924aa2c9a03fcfdb8", is(sha1("ABC")));
    assertThat("3c01bdbb26f358bab27f267924aa2c9a03fcfdb8",
        is(sha1(new ByteString("ABC".getBytes(UTF_8)))));
    try {
      String o = sha1((String) null);
      fail("Expected NPE, got " + o);
    } catch (NullPointerException e) {
      // ok
    }
  }

  @Test void testSha256() {
    assertThat("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        is(sha256("")));
    assertThat("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        is(sha256(ByteString.of("", 16))));
    assertThat("a591a6d40bf420404a011733cfb7b190d62c65bf0bcda32b57b277d9ad9f146e",
        is(sha256("Hello World")));
    assertThat("a591a6d40bf420404a011733cfb7b190d62c65bf0bcda32b57b277d9ad9f146e",
        is(sha256(new ByteString("Hello World".getBytes(UTF_8)))));
    try {
      String o = sha256((String) null);
      fail("Expected NPE, got " + o);
    } catch (NullPointerException e) {
      // ok
    }
  }

  @Test void testSha512() {
    assertThat("cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5"
            + "d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e",
        is(sha512("")));
    assertThat("cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5"
            + "d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e",
        is(sha512(ByteString.of("", 16))));
    assertThat("2c74fd17edafd80e8447b0d46741ee243b7eb74dd2149a0ab1b9246fb30382f27e853d858"
            + "5719e0e67cbda0daa8f51671064615d645ae27acb15bfb1447f459b",
        is(sha512("Hello World")));
    assertThat("2c74fd17edafd80e8447b0d46741ee243b7eb74dd2149a0ab1b9246fb30382f27e853d858"
            + "5719e0e67cbda0daa8f51671064615d645ae27acb15bfb1447f459b",
        is(sha512(new ByteString("Hello World".getBytes(UTF_8)))));
    try {
      String o = sha512((String) null);
      fail("Expected NPE, got " + o);
    } catch (NullPointerException e) {
      // ok
    }
  }

  @Test void testPosition() {
    assertThat(position("c", "abcdec"), is(3));
    assertThat(position("c", "abcdec", 2), is(3));
    assertThat(position("c", "abcdec", -2), is(3));
    assertThat(position("c", "abcdec", 4), is(6));
    assertThat(position("c", "abcdec", 1, 2), is(6));
    assertThat(position("cde", "abcdecde", -2, 1), is(6));
    assertThat(position("c", "abcdec", -1, 2), is(3));
    assertThat(position("f", "abcdec", 1, 1), is(0));
    assertThat(position("c", "abcdec", 1, 3), is(0));
    try {
      int i = position("c", "abcdec", 0, 1);
      fail("expected error, got: " + i);
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid input for POSITION function: from operand value must not be zero"));
    }
    try {
      int i = position("c", "abcdec", 1, 0);
      fail("expected error, got: " + i);
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid input for POSITION function: occurrence operand value must be positive"));
    }
    final ByteString abcdec = ByteString.of("aabbccddeecc", 16);
    final ByteString c = ByteString.of("cc", 16);
    final ByteString dec = ByteString.of("ddeecc", 16);
    final ByteString f = ByteString.of("ff", 16);
    assertThat(position(c, abcdec), is(3));
    assertThat(position(c, abcdec, 2), is(3));
    assertThat(position(c, abcdec, -2), is(3));
    assertThat(position(c, abcdec, 4), is(6));
    assertThat(position(dec, abcdec, -2), is(4));
    assertThat(position(c, abcdec, 1, 2), is(6));
    assertThat(position(c, abcdec, -1, 2), is(3));
    assertThat(position(f, abcdec, 1, 1), is(0));
    assertThat(position(c, abcdec, 1, 3), is(0));
    try {
      int i = position(c, abcdec, 0, 1);
      fail("expected error, got: " + i);
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid input for POSITION function: from operand value must not be zero"));
    }
    try {
      int i = position(c, abcdec, 1, 0);
      fail("expected error, got: " + i);
    } catch (CalciteException e) {
      assertThat(e.getMessage(),
          is("Invalid input for POSITION function: occurrence operand value must be positive"));
    }
  }


  /**
   * Tests that a date in the local time zone converts to a Unix timestamp in
   * UTC.
   */
  @Test void testToIntWithSqlDate() {
    assertThat(toInt(new java.sql.Date(0L)), is(0));  // rounded to closest day
    assertThat(sqlDate("1970-01-01"), is(0));
    assertThat(sqlDate("1500-04-30"), is(dateStringToUnixDate("1500-04-30")));
  }

  /**
   * Test calendar conversion from the standard Gregorian calendar used by
   * {@code java.sql} and the proleptic Gregorian calendar used by Unix
   * timestamps.
   */
  @Test void testToIntWithSqlDateInGregorianShift() {
    assertThat(sqlDate("1582-10-04"), is(dateStringToUnixDate("1582-10-04")));
    assertThat(sqlDate("1582-10-05"), is(dateStringToUnixDate("1582-10-15")));
    assertThat(sqlDate("1582-10-15"), is(dateStringToUnixDate("1582-10-15")));
  }

  /**
   * Test date range 0001-01-01 to 9999-12-31 required by ANSI SQL.
   *
   * <p>Java may not be able to represent 0001-01-01 depending on the default
   * time zone. If the date would fall outside of Anno Domini (AD) when
   * converted to the default time zone, that date should not be tested.
   *
   * <p>Not every time zone has a January 1st 12:00am, so this test skips those
   * dates.
   */
  @Test void testToIntWithSqlDateInAnsiDateRange() {
    for (int i = 2; i <= 9999; ++i) {
      final String str = String.format(Locale.ROOT, "%04d-01-01", i);
      final java.sql.Date date = java.sql.Date.valueOf(str);
      final Timestamp timestamp = new Timestamp(date.getTime());
      if (timestamp.toString().endsWith("00:00:00.0")) {
        // Test equality if the time is valid in Java
        assertThat("Converts '" + str + "' from SQL to Unix date",
            toInt(date),
            is(dateStringToUnixDate(str)));
      } else {
        // Test result matches legacy behavior if the time cannot be
        // represented in Java. This probably results in a different date but
        // is pretty rare.
        final long expected =
            (date.getTime() + DateTimeUtils.DEFAULT_ZONE.getOffset(date.getTime()))
                / DateTimeUtils.MILLIS_PER_DAY;
        assertThat("Converts '" + str
                + "' from SQL to Unix date using legacy behavior",
            toInt(date),
            is((int) expected));
      }
    }
  }

  /**
   * Test using a custom {@link TimeZone} to calculate the Unix timestamp.
   * Dates created by a {@link java.sql.Date} method should be converted
   * relative to the local time and not UTC.
   */
  @Test public void testToIntWithTimeZone() {
    // Dates created by a Calendar should be converted to a Unix date in that
    // time zone
    final Calendar utcCal =
        Calendar.getInstance(TimeZone.getTimeZone("UTC"), Locale.ROOT);
    utcCal.set(1970, Calendar.JANUARY, 1, 0, 0, 0);
    utcCal.set(Calendar.MILLISECOND, 0);
    assertThat(
        toInt(new java.sql.Date(utcCal.getTimeInMillis()),
            utcCal.getTimeZone()),
        is(0));

    // Dates should be relative to the local time and not UTC
    final java.sql.Date epoch = java.sql.Date.valueOf("1970-01-01");

    final TimeZone minusDayZone = TimeZone.getDefault();
    minusDayZone.setRawOffset((int) (minusDayZone.getRawOffset() - MILLIS_PER_DAY));
    assertThat(toInt(epoch, minusDayZone), is(-1));

    final TimeZone plusDayZone = TimeZone.getDefault();
    plusDayZone.setRawOffset((int) (plusDayZone.getRawOffset() + MILLIS_PER_DAY));
    assertThat(toInt(epoch, plusDayZone), is(1));
  }

  /**
   * Tests that a nullable date in the local time zone converts to a Unix
   * timestamp in UTC.
   */
  @Test void testToIntOptionalWithLocalTimeZone() {
    assertThat(toIntOptional(java.sql.Date.valueOf("1970-01-01")), is(0));
    assertThat(toIntOptional((java.sql.Date) null), is(nullValue()));
  }

  /**
   * Tests that a nullable date in the given time zone converts to a Unix
   * timestamp in UTC.
   */
  @Test void testToIntOptionalWithCustomTimeZone() {
    final TimeZone utc = TimeZone.getTimeZone("UTC");
    assertThat(toIntOptional(new java.sql.Date(0L), utc), is(0));
    assertThat(toIntOptional(null, utc), is(nullValue()));
  }

  /**
   * Tests that a time in the local time zone converts to a Unix time in UTC.
   */
  @Test void testToIntWithSqlTime() {
    assertThat(sqlTime("00:00:00"), is(timeStringToUnixDate("00:00:00")));
    assertThat(sqlTime("23:59:59"), is(timeStringToUnixDate("23:59:59")));
  }

  /**
   * Tests that a nullable time in the local time zone converts to a Unix time
   * in UTC.
   */
  @Test void testToIntOptionalWithSqlTime() {
    assertThat(toIntOptional(Time.valueOf("00:00:00")), is(0));
    assertThat(toIntOptional((Time) null), is(nullValue()));
  }

  /**
   * Tests that a timestamp in the local time zone converts to a Unix timestamp
   * in UTC.
   */
  @Test void testToLongWithSqlTimestamp() {
    assertThat(sqlTimestamp("1970-01-01 00:00:00"), is(0L));
    assertThat(sqlTimestamp("2014-09-30 15:28:27.356"),
        is(timestampStringToUnixDate("2014-09-30 15:28:27.356")));
    assertThat(sqlTimestamp("1500-04-30 12:00:00.123"),
        is(timestampStringToUnixDate("1500-04-30 12:00:00.123")));
  }

  /**
   * Test using a custom {@link TimeZone} to calculate the Unix timestamp.
   * Timestamps created by a {@link Calendar} should be converted to a Unix
   * timestamp in the given time zone. Timestamps created by a {@link Timestamp}
   * method should be converted relative to the local time and not UTC.
   */
  @Test void testToLongWithSqlTimestampAndCustomTimeZone() {
    final Timestamp epoch = java.sql.Timestamp.valueOf("1970-01-01 00:00:00");

    final Calendar utcCal =
        Calendar.getInstance(TimeZone.getTimeZone("UTC"), Locale.ROOT);
    utcCal.set(1970, Calendar.JANUARY, 1, 0, 0, 0);
    utcCal.set(Calendar.MILLISECOND, 0);
    assertThat(toLong(new Timestamp(utcCal.getTimeInMillis()), utcCal.getTimeZone()),
        is(0L));

    final TimeZone est = TimeZone.getTimeZone("GMT-5:00");
    assertThat(toLong(epoch, est),
        is(epoch.getTime() + est.getOffset(epoch.getTime())));

    final TimeZone ist = TimeZone.getTimeZone("GMT+5:00");
    assertThat(toLong(epoch, ist),
        is(epoch.getTime() + ist.getOffset(epoch.getTime())));
  }

  /**
   * Test calendar conversion from the standard Gregorian calendar used by
   * {@code java.sql} and the proleptic Gregorian calendar used by Unix
   * timestamps.
   */
  @Test void testToLongWithSqlTimestampInGregorianShift() {
    assertThat(sqlTimestamp("1582-10-04 00:00:00"),
        is(timestampStringToUnixDate("1582-10-04 00:00:00")));
    assertThat(sqlTimestamp("1582-10-05 00:00:00"),
        is(timestampStringToUnixDate("1582-10-15 00:00:00")));
    assertThat(sqlTimestamp("1582-10-15 00:00:00"),
        is(timestampStringToUnixDate("1582-10-15 00:00:00")));
  }

  /**
   * Test date range 0001-01-01 to 9999-12-31 required by ANSI SQL.
   *
   * <p>Java may not be able to represent 0001-01-01 depending on the default
   * time zone. If the date would fall outside of Anno Domini (AD) when
   * converted to the default time zone, that date should not be tested.
   *
   * <p>Not every time zone has a January 1st 12:00am, so this test skips those
   * dates.
   */
  @Test void testToLongWithSqlTimestampInAnsiDateRange() {
    for (int i = 2; i <= 9999; ++i) {
      final String str = String.format(Locale.ROOT, "%04d-01-01 00:00:00", i);
      final Timestamp timestamp = Timestamp.valueOf(str);
      if (timestamp.toString().endsWith("00:00:00.0")) {
        // Test equality if the time is valid in Java
        assertThat("Converts '" + str + "' from SQL to Unix timestamp",
            toLong(timestamp),
            is(timestampStringToUnixDate(str)));
      } else {
        // Test result matches legacy behavior if the time cannot be represented in Java
        // This probably results in a different date but is pretty rare
        final long expected = timestamp.getTime()
            + DateTimeUtils.DEFAULT_ZONE.getOffset(timestamp.getTime());
        assertThat("Converts '" + str
                + "' from SQL to Unix timestamp using legacy behavior",
            toLong(timestamp),
            is(expected));
      }
    }
  }

  /**
   * Tests that a nullable timestamp in the local time zone converts to a Unix
   * timestamp in UTC.
   */
  @Test void testToLongOptionalWithLocalTimeZone() {
    assertThat(toLongOptional(Timestamp.valueOf("1970-01-01 00:00:00")), is(0L));
    assertThat(toLongOptional(null), is(nullValue()));
  }

  /**
   * Test date after 0001-01-01 required by ANSI SQL - is passed.
   * Test date before 0001-01-01 and malformed date time literal - is failed.
   */
  @Test void testToTimestampWithLocalTimeZone() {
    Long ret = toTimestampWithLocalTimeZone("1970-01-01 00:00:01", TimeZone.getTimeZone("UTC"));
    assertThat(ret, is(1000L));

    ret = toTimestampWithLocalTimeZone("1970-01-01 00:00:01.010", TimeZone.getTimeZone("UTC"));
    assertThat(ret, is(1010L));

    ret = toTimestampWithLocalTimeZone("1970-01-01 00:00:01 "
        + TimeZone.getTimeZone("UTC").getID());
    assertThat(ret, is(1000L));

    // exceptional scenarios
    try {
      ret = toTimestampWithLocalTimeZone("malformed", TimeZone.getDefault());
      fail("expected error, got " + ret);
    } catch (CalciteException e) {
      assertThat(e.getMessage(), containsString("Illegal TIMESTAMP WITH LOCAL TIME ZONE literal"));
    }

    try {
      ret = toTimestampWithLocalTimeZone("0000-01-01 00:00:01", TimeZone.getDefault());
      fail("expected error, got " + ret);
    } catch (CalciteException e) {
      assertThat(e.getMessage(), containsString("Illegal TIMESTAMP WITH LOCAL TIME ZONE literal"));
    }

    try {
      ret = toTimestampWithLocalTimeZone("malformed " + TimeZone.getDefault().getID());
      fail("expected error, got " + ret);
    } catch (CalciteException e) {
      assertThat(e.getMessage(), containsString("Illegal TIMESTAMP WITH LOCAL TIME ZONE literal"));
    }
  }

  /**
   * Tests that a nullable timestamp in the given time zone converts to a Unix
   * timestamp in UTC.
   */
  @Test void testToLongOptionalWithCustomTimeZone() {
    final TimeZone utc = TimeZone.getTimeZone("UTC");
    assertThat(toLongOptional(new Timestamp(0L), utc), is(0L));
    assertThat(toLongOptional(null, utc), is(nullValue()));
  }

  /**
   * Tests that a Unix timestamp converts to a date in the local time zone.
   */
  @Test void testInternalToDate() {
    assertThat(internalToDate(0), is(java.sql.Date.valueOf("1970-01-01")));
    assertThat(internalToDate(dateStringToUnixDate("1500-04-30")),
        is(java.sql.Date.valueOf("1500-04-30")));
  }

  /**
   * Test calendar conversion from the standard Gregorian calendar used by
   * {@code java.sql} and the proleptic Gregorian calendar used by Unix
   * timestamps.
   */
  @Test void testInternalToDateWithGregorianShift() {
    // Gregorian shift
    assertThat(internalToDate(dateStringToUnixDate("1582-10-04")),
        is(java.sql.Date.valueOf("1582-10-04")));
    assertThat(internalToDate(dateStringToUnixDate("1582-10-05")),
        is(java.sql.Date.valueOf("1582-10-15")));
    assertThat(internalToDate(dateStringToUnixDate("1582-10-15")),
        is(java.sql.Date.valueOf("1582-10-15")));
  }

  /**
   * Test date range 0001-01-01 to 9999-12-31 required by ANSI SQL.
   *
   * <p>Java may not be able to represent all dates depending on the default time zone, but both
   * the expected and actual assertion values handles that in the same way.
   */
  @Test void testInternalToDateWithAnsiDateRange() {
    for (int i = 2; i <= 9999; ++i) {
      final String str = String.format(Locale.ROOT, "%04d-01-01", i);
      assertThat(internalToDate(dateStringToUnixDate(str)),
          is(java.sql.Date.valueOf(str)));
    }
  }

  /**
   * Tests that a Unix time converts to a SQL time in the local time zone.
   */
  @Test void testInternalToTime() {
    assertThat(internalToTime(0), is(Time.valueOf("00:00:00")));
    assertThat(internalToTime(86399000), is(Time.valueOf("23:59:59")));
  }

  /**
   * Tests that timestamp can be converted to a string given a custom pattern.
   */
  @Test void testToChar() {
    String pattern1 = "YYYY-MM-DD HH24:MI:SS.MS";
    String pattern2 = "Day, DD HH12:MI:SS";

    final SqlFunctions.DateFormatFunction f =
        new SqlFunctions.DateFormatFunction();
    assertThat(f.toChar(0, pattern1),
        is("1970-01-01 00:00:00.000"));

    assertThat(f.toChar(0, pattern2),
        is("Thursday, 01 12:00:00"));

    final long ts0 = timestampStringToUnixDate("2014-09-30 15:28:27.356");
    assertThat(f.toChar(ts0, pattern1),
        is("2014-09-30 15:28:27.356"));

    assertThat(f.toChar(ts0, pattern2),
        is("Tuesday, 30 03:28:27"));

    final long ts1 = timestampStringToUnixDate("1500-04-30 12:00:00.123");
    assertThat(f.toChar(ts1, pattern1),
        is("1500-04-30 12:00:00.123"));
  }

  @Test void testToDate() {
    String pattern1 = "YYYY-MM-DD";

    final SqlFunctions.DateFormatFunction f =
        new SqlFunctions.DateFormatFunction();

    assertThat(f.toDate("2001-10-06", pattern1), is(11601));
  }

  @Test void testToTimestamp() {
    String pattern1 = "HH24:MI:SS YYYY-MM-DD";

    final SqlFunctions.DateFormatFunction f =
        new SqlFunctions.DateFormatFunction();

    assertThat(f.toTimestamp("18:43:36 2001-10-06", pattern1), is(1002393816000L));
  }

  /**
   * Tests that a Unix timestamp converts to a SQL timestamp in the local time
   * zone.
   */
  @Test void testInternalToTimestamp() {
    assertThat(internalToTimestamp(0),
        is(Timestamp.valueOf("1970-01-01 00:00:00.0")));
    assertThat(internalToTimestamp(timestampStringToUnixDate("2014-09-30 15:28:27.356")),
        is(Timestamp.valueOf("2014-09-30 15:28:27.356")));
    assertThat(internalToTimestamp(timestampStringToUnixDate("1500-04-30 12:00:00.123")),
        is(Timestamp.valueOf("1500-04-30 12:00:00.123")));
  }

  /**
   * Test calendar conversion from the standard Gregorian calendar used by
   * {@code java.sql} and the proleptic Gregorian calendar used by Unix timestamps.
   */
  @Test void testInternalToTimestampWithGregorianShift() {
    assertThat(
        internalToTimestamp(timestampStringToUnixDate("1582-10-04 00:00:00")),
        is(Timestamp.valueOf("1582-10-04 00:00:00.0")));
    assertThat(
        internalToTimestamp(timestampStringToUnixDate("1582-10-05 00:00:00")),
        is(Timestamp.valueOf("1582-10-15 00:00:00.0")));
    assertThat(
        internalToTimestamp(timestampStringToUnixDate("1582-10-15 00:00:00")),
        is(Timestamp.valueOf("1582-10-15 00:00:00.0")));
  }

  /**
   * Test date range 0001-01-01 to 9999-12-31 required by ANSI SQL.
   *
   * <p>Java may not be able to represent all dates depending on the default
   * time zone, but both the expected and actual assertion values handles that
   * in the same way.
   */
  @Test void testInternalToTimestampWithAnsiDateRange() {
    for (int i = 2; i <= 9999; ++i) {
      final String str = String.format(Locale.ROOT, "%04d-01-01 00:00:00", i);
      assertThat(internalToTimestamp(timestampStringToUnixDate(str)),
          is(Timestamp.valueOf(str)));
    }
  }

  private int sqlDate(String str) {
    return toInt(java.sql.Date.valueOf(str));
  }

  private int sqlTime(String str) {
    return toInt(java.sql.Time.valueOf(str));
  }

  private long sqlTimestamp(String str) {
    return toLong(java.sql.Timestamp.valueOf(str));
  }
  @Test void testLeftShift() {
    // For every shift amount, cross-check the byte-array shift against the
    // equivalent shift computed on the value's integer interpretation. The byte
    // array is treated as a little-endian bit string of width 8 * length (index
    // 0 is the least-significant byte), and leftShift always shifts left by the
    // amount normalized modulo that width (so a negative amount wraps into range
    // rather than reversing direction).
    byte[] data1 = {(byte) 0x0F}; // 00001111
    for (int shift = -10; shift <= 10; shift++) {
      byte[] result = SqlFunctions.leftShift(data1.clone(), shift);
      assertEquals(1, result.length);
      int norm = Math.floorMod(shift, 8);
      int expected = ((data1[0] & 0xFF) << norm) & 0xFF;
      assertEquals((byte) expected, result[0]);
    }

    byte[] data2 = {(byte) 0x12, (byte) 0x34};
    for (int shift = -18; shift <= 18; shift++) {
      byte[] result = SqlFunctions.leftShift(data2.clone(), shift);
      assertEquals(2, result.length);
      int value = (data2[0] & 0xFF) | ((data2[1] & 0xFF) << 8); // little-endian
      int norm = Math.floorMod(shift, 16);
      int expected = (value << norm) & 0xFFFF;
      assertEquals((byte) expected, result[0]);
      assertEquals((byte) (expected >>> 8), result[1]);
    }

    // Verify specific known cases
    assertArrayEquals(new byte[]{(byte) 0xAB, (byte) 0xCD},
        SqlFunctions.leftShift(new byte[]{(byte) 0xAB, (byte) 0xCD}, 0));

    assertArrayEquals(new byte[]{(byte) 0x80, (byte) 0x00},
        SqlFunctions.leftShift(new byte[]{(byte) 0x40, (byte) 0x00}, 1));
  }

  @Test void testRightShift() {
    // Scalar arithmetic (sign-preserving) right shift. Binary right shift is
    // intentionally not supported (see [CALCITE-7651]), so there is no
    // byte-array overload to exercise here.
    assertEquals(2, SqlFunctions.rightShift(8, 2));
    assertEquals(-5, SqlFunctions.rightShift(-20, 2));
  }

  @Test void testCombineQueryResults() {
    // Test combining two equal-length lists
    List<Integer> list1 = Arrays.asList(1, 2, 3);
    List<Integer> list2 = Arrays.asList(10, 20, 30);
    List<Object[]> result = SqlFunctions.combineQueryResults(new List[]{list1, list2});

    assertThat(result, hasSize(3));
    assertArrayEquals(new Object[]{1, 10}, result.get(0));
    assertArrayEquals(new Object[]{2, 20}, result.get(1));
    assertArrayEquals(new Object[]{3, 30}, result.get(2));

    // Test combining lists of different lengths (shorter list padded with nulls)
    List<String> listA = Arrays.asList("a", "b");
    List<String> listB = Arrays.asList("x", "y", "z", "w");
    result = SqlFunctions.combineQueryResults(new List[]{listA, listB});

    assertThat(result, hasSize(4));
    assertArrayEquals(new Object[]{"a", "x"}, result.get(0));
    assertArrayEquals(new Object[]{"b", "y"}, result.get(1));
    assertArrayEquals(new Object[]{null, "z"}, result.get(2));
    assertArrayEquals(new Object[]{null, "w"}, result.get(3));

    // Test with empty list
    List<Integer> emptyList = Collections.emptyList();
    List<Integer> nonEmpty = Arrays.asList(100, 200);
    result = SqlFunctions.combineQueryResults(new List[]{emptyList, nonEmpty});

    assertThat(result, hasSize(2));
    assertArrayEquals(new Object[]{null, 100}, result.get(0));
    assertArrayEquals(new Object[]{null, 200}, result.get(1));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7560">[CALCITE-7560]
   * SqlFunctions.DateParseFunction.parseTimestamp(..., timeZone) accepts unknown
   * time zones and silently falls back to GMT</a>. */
  @Test void testParseTimestampRejectsUnknownTimeZone() {
    final SqlFunctions.DateParseFunction parse = new SqlFunctions.DateParseFunction();

    // A valid time zone is accepted.
    assertThat(
        parse.parseTimestamp("%Y-%m-%d %H:%M:%S", "2024-01-01 00:00:00", "UTC"),
        is(parse.parseTimestamp("%Y-%m-%d %H:%M:%S", "2024-01-01 00:00:00")));

    // An unknown time zone is rejected rather than silently reinterpreted as GMT.
    assertThrows(RuntimeException.class,
        () -> parse.parseTimestamp("%Y-%m-%d %H:%M:%S",
            "2024-01-01 00:00:00", "Asia/Sanghai"));
  }

  // Tests for SqlFunctions.flatUncollect, the runtime of the Enumerable
  // implementation of Uncollect. FIELD_IS_SCALAR marks a collection whose
  // elements occupy a single output column.
  static final int FIELD_IS_SCALAR = -1;

  // Tests for ZipPaddedEnumerator, accessed via the public
  // SqlFunctions.flatUncollect API (no pass-through fields, all
  // input fields are scalar collections).

  /** Invokes {@link SqlFunctions#flatUncollect} over scalar
   * collections (no pass-through fields) and collects output rows. */
  @SuppressWarnings({"rawtypes", "unchecked"})
  private static List<List<Object>> zipScalars(
      boolean withOrdinality, List<Comparable>... inputs) {
    final int n = inputs.length;
    final int[] collectionIndices = new int[n];
    final int[] fieldCounts = new int[n];
    final SqlFunctions.FlatProductInputType[] types =
        new SqlFunctions.FlatProductInputType[n];
    for (int i = 0; i < n; i++) {
      collectionIndices[i] = i;
      fieldCounts[i] = FIELD_IS_SCALAR;
      types[i] = SCALAR;
    }
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, collectionIndices, fieldCounts, types, withOrdinality, n, false);
    final Object arg = n == 1 ? inputs[0] : inputs;
    final List<List<Object>> rows = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row : fn.apply(arg)) {
      rows.add(new ArrayList<>(row));
    }
    return rows;
  }

  @Test void testZipPaddedSingleCollectionWithOrdinality() {
    // Single scalar collection with ordinality: two output columns
    // (element, ordinality), so no single-column scalar unwrapping applies.
    List<List<Object>> rows = zipScalars(true, Arrays.asList(10, 20, 30));
    assertThat(rows, hasSize(3));
    assertThat(rows.get(0), is(list(10, 1)));
    assertThat(rows.get(1), is(list(20, 2)));
    assertThat(rows.get(2), is(list(30, 3)));
  }

  @Test void testZipPaddedEqualLength() {
    List<List<Object>> rows =
        zipScalars(false, Arrays.asList(10, 20), Arrays.asList(4, 5));
    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(list(10, 4)));
    assertThat(rows.get(1), is(list(20, 5)));
  }

  @Test void testZipPaddedFirstLonger() {
    List<List<Object>> rows =
        zipScalars(false, Arrays.asList(10, 20, 30), Arrays.asList(4, 5));
    assertThat(rows, hasSize(3));
    assertThat(rows.get(0), is(list(10, 4)));
    assertThat(rows.get(1), is(list(20, 5)));
    assertThat(rows.get(2), is(Arrays.asList(30, null)));
  }

  @Test void testZipPaddedSecondLonger() {
    List<List<Object>> rows =
        zipScalars(false, Arrays.asList(10), Arrays.asList(4, 5, 6));
    assertThat(rows, hasSize(3));
    assertThat(rows.get(0), is(list(10, 4)));
    assertThat(rows.get(1), is(Arrays.asList(null, 5)));
    assertThat(rows.get(2), is(Arrays.asList(null, 6)));
  }

  @Test void testZipPaddedBothEmpty() {
    List<List<Object>> rows =
        zipScalars(false, Collections.emptyList(), Collections.emptyList());
    assertThat(rows, hasSize(0));
  }

  @Test void testZipPaddedOneEmpty() {
    List<List<Object>> rows =
        zipScalars(false, Arrays.asList(4, 5), Collections.emptyList());
    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(Arrays.asList(4, null)));
    assertThat(rows.get(1), is(Arrays.asList(5, null)));
  }

  @Test void testZipPaddedWithOrdinality() {
    List<List<Object>> rows =
        zipScalars(true, Arrays.asList(10, 20, 30), Arrays.asList(4, 5));
    assertThat(rows, hasSize(3));
    assertThat(rows.get(0), is(list(10, 4, 1)));
    assertThat(rows.get(1), is(list(20, 5, 2)));
    assertThat(rows.get(2), is(Arrays.asList(30, null, 3)));
  }

  @Test void testZipPaddedStructElements() {
    // Two LIST (struct) collections of width 2: [(1,2),(3,4)] and [(10,20)]
    // → [1,2,10,20], [3,4,null,null]
    @SuppressWarnings({"rawtypes", "unchecked"})
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0, 1}, new int[]{2, 2},
            new SqlFunctions.FlatProductInputType[]{LIST, LIST}, false, 2, false);
    final List<List<Comparable>> col1 =
        Arrays.asList(FlatLists.of(1, 2), FlatLists.of(3, 4));
    final List<List<Comparable>> col2 =
        Collections.singletonList(FlatLists.of(10, 20));
    final List<List<Object>> rows = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(new Object[]{col1, col2})) {
      rows.add(new ArrayList<>(row));
    }
    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(list(1, 2, 10, 20)));
    assertThat(rows.get(1), is(Arrays.asList(3, 4, null, null)));
  }

  /** The runtime representation of {@code ARRAY[ROW(1, 'x'), ROW(2, 'y')]}:
   * a list whose elements are the field lists of each ROW. */
  private static List<List<Comparable>> rowArray() {
    return Arrays.asList(FlatLists.of(1, "x"), FlatLists.of(2, "y"));
  }

  @Test void testZipPaddedWholeStructElements() {
    // Models the Trino semantics of
    //   UNNEST(ARRAY[ROW(1, 'x'), ROW(2, 'y')], ARRAY[10, 20]) AS t(s, i):
    // the STRUCT collection keeps each ROW element whole, so column s holds
    // the element as an Object[]; the scalar column i zips alongside.
    @SuppressWarnings({"rawtypes", "unchecked"})
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0, 1},
            new int[]{FIELD_IS_SCALAR, FIELD_IS_SCALAR}, // one output column per collection
            new SqlFunctions.FlatProductInputType[]{STRUCT, SCALAR},
            false, // no ordinality
            2, false);

    final List<List<Object>> rows = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(new Object[]{rowArray(), Arrays.asList(10, 20)})) {
      rows.add(new ArrayList<>(row));
    }

    // Expected rows: ({1, 'x'}, 10) and ({2, 'y'}, 20).
    assertThat(rows, hasSize(2));
    assertArrayEquals(new Object[]{1, "x"}, (Object[]) rows.get(0).get(0));
    assertThat(rows.get(0).get(1), is(10));
    assertArrayEquals(new Object[]{2, "y"}, (Object[]) rows.get(1).get(0));
    assertThat(rows.get(1).get(1), is(20));
  }

  @Test void testZipPaddedNullStructElement() {
    // A null element of an expanded ROW ARRAY is a null List, which
    // must be expanded to one null per ROW field rather than dereferencing the list.
    @SuppressWarnings({"rawtypes", "unchecked"})
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0, 1},
            new int[]{2, FIELD_IS_SCALAR}, // two columns from the struct, one scalar column
            new SqlFunctions.FlatProductInputType[]{LIST, SCALAR},
            false, // no ordinality
            2, false);

    final List<List<Object>> rows = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(new Object[]{
            Arrays.asList(FlatLists.of(1, "x"), null),
            Arrays.asList(10, 20)})) {
      rows.add(new ArrayList<>(row));
    }

    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(Arrays.asList(1, "x", 10)));
    assertThat(rows.get(1), is(Arrays.asList(null, null, 20)));
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Test void testFlatUncollectSingleWholeStructCollection() {
    // Models the Trino semantics of
    //   UNNEST(ARRAY[ROW(1, 'x'), ROW(2, 'y')]) AS t(s):
    // the output has the single ROW-typed column s, which PhysTypeImpl stores
    // in SCALAR row format, so each output row is the bare Object[] struct
    // value rather than a singleton list.
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0}, new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{STRUCT}, false, 1, false);

    final List<Object> rows = new ArrayList<>();
    for (Object row : (Enumerable) fn.apply(rowArray())) {
      rows.add(row);
    }

    // Expected rows: {1, 'x'} and {2, 'y'}.
    assertThat(rows, hasSize(2));
    assertArrayEquals(new Object[]{1, "x"}, (Object[]) rows.get(0));
    assertArrayEquals(new Object[]{2, "y"}, (Object[]) rows.get(1));

    // UNNEST of a null array yields no rows.
    assertThat(((Enumerable) fn.apply(null)).any(), is(false));
  }

  // Tests for the outer mode of flatUncollect (Uncollect.isOuter): an empty
  // or NULL collection produces one all-NULL output row instead of none.

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Test void testFlatUncollectOuterScalar() {
    // Models SELECT u.x FROM t LEFT JOIN UNNEST(t.arr) AS u(x) ON TRUE
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0}, new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR}, false, 1, true);

    // arr = [1, 2]
    assertThat(((Enumerable) fn.apply(Arrays.asList(1, 2))).toList(),
        is(Arrays.asList(1, 2)));
    // arr = []
    assertThat(((Enumerable) fn.apply(Collections.emptyList())).toList(),
        is(Collections.singletonList(null)));
    // arr = NULL
    assertThat(((Enumerable) fn.apply(null)).toList(),
        is(Collections.singletonList(null)));
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Test void testFlatUncollectOuterWholeStruct() {
    // Models, under PRESTO conformance (struct elements kept whole),
    // SELECT u.s FROM t LEFT JOIN UNNEST(t.arr) AS u(s) ON TRUE.
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0}, new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{STRUCT}, false, 1, true);

    // arr = [ROW(1, 'x'), ROW(2, 'y')]
    final List<Object> rows = ((Enumerable) fn.apply(rowArray())).toList();
    assertThat(rows, hasSize(2));
    assertArrayEquals(new Object[]{1, "x"}, (Object[]) rows.get(0));
    // arr = []
    assertThat(((Enumerable) fn.apply(Collections.emptyList())).toList(),
        is(Collections.singletonList(null)));
    // arr = NULL
    assertThat(((Enumerable) fn.apply(null)).toList(),
        is(Collections.singletonList(null)));
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Test void testFlatUncollectOuterWithOrdinality() {
    // Models SELECT u.x, u.o
    //     FROM t LEFT JOIN UNNEST(t.arr) WITH ORDINALITY AS u(x, o) ON TRUE
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0}, new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR}, true, 1, true);

    // arr = [7, 8]
    final List<List<Object>> rows = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(Arrays.asList(7, 8))) {
      rows.add(new ArrayList<>(row));
    }
    assertThat(rows,
        is(Arrays.asList(Arrays.asList(7, 1), Arrays.asList(8, 2))));

    // arr = []; the padded row has a NULL ordinal
    rows.clear();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(Collections.emptyList())) {
      rows.add(new ArrayList<>(row));
    }
    assertThat(rows, is(Collections.singletonList(Arrays.asList(null, null))));

    // arr = NULL
    rows.clear();
    for (FlatLists.ComparableList<Comparable> row : fn.apply(null)) {
      rows.add(new ArrayList<>(row));
    }
    assertThat(rows, is(Collections.singletonList(Arrays.asList(null, null))));
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Test void testFlatUncollectOuterMultipleCollections() {
    // Models SELECT u.x, u.y FROM t LEFT JOIN UNNEST(t.a, t.b) AS u(x, y) ON TRUE
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0, 1},
            new int[]{FIELD_IS_SCALAR, FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR, SCALAR}, false, 2, true);

    // (a, b) = ([], [7]): zip pads a
    final List<List<Object>> rows = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(new Object[]{Collections.emptyList(), Arrays.asList(7)})) {
      rows.add(new ArrayList<>(row));
    }
    assertThat(rows, is(Collections.singletonList(Arrays.asList(null, 7))));

    // (a, b) = ([], NULL): one all-NULL row
    rows.clear();
    for (FlatLists.ComparableList<Comparable> row
        : fn.apply(new Object[]{Collections.emptyList(), null})) {
      rows.add(new ArrayList<>(row));
    }
    assertThat(rows, is(Collections.singletonList(Arrays.asList(null, null))));
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Test void testFlatUncollectOuterSingleFieldStruct() {
    // Models SELECT u.x FROM t LEFT JOIN UNNEST(t.arr) AS u(x) ON TRUE
    // for arr ROW(a INTEGER) ARRAY: the single struct field expands to the
    // single output column, so rows are bare values (SCALAR row format).
    final Function1<Object, Enumerable<Object>> fn =
        (Function1) SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0}, new int[]{1},
            new SqlFunctions.FlatProductInputType[]{LIST}, false, 1, true);
    // arr = [ROW(1), ROW(2)]
    assertThat(((Enumerable) fn.apply(Arrays.asList(FlatLists.of(1), FlatLists.of(2)))).toList(),
        is(Arrays.asList(1, 2)));
    // arr = []
    assertThat(((Enumerable) fn.apply(Collections.emptyList())).toList(),
        is(Collections.singletonList(null)));
    // arr = NULL
    assertThat(((Enumerable) fn.apply(null)).toList(),
        is(Collections.singletonList(null)));
  }

  private static void checkArrayFunctionsWithRows(Object row, Object equalRow) {
    // The Spark-validated SQL results are recorded in sql/row-equality.iq.
    // This helper also exercises Java-specific inputs; its full set of inputs
    // and assertions was not run against Spark.
    final Object other = new Object[] {9, "Other"};
    final List<Object> input = list(row, null, other, equalRow);
    assertThat(SqlFunctions.arrayContains(input, equalRow), is(true));
    assertThat(SqlFunctions.arrayContains(list(other), row), is(false));
    assertThat(SqlFunctions.arrayPosition(input, equalRow), is(1L));
    assertThat(SqlFunctions.arrayPosition(list(other), row), is(0L));
    assertThat(SqlFunctions.arrayRemove(input, equalRow), is(list(null, other)));
    assertThat(SqlFunctions.distinct(input), is(list(row, null, other)));
    assertThat(SqlFunctions.arrayUnion(input, list(equalRow, other, null)),
        is(list(row, null, other)));
    assertThat(SqlFunctions.arrayIntersect(input, list(equalRow, null)),
        is(list(row, null)));
    assertThat(SqlFunctions.arrayIntersect(input, list(null, equalRow, null, equalRow)),
        is(list(row, null)));
    assertThat(SqlFunctions.arrayExcept(input, list(equalRow, null)), is(list(other)));
    assertThat(arraysOverlap(input, list(equalRow)), is(true));
    assertThat(arraysOverlap(list(row), list(other)), is(false));
    assertThat(arraysOverlap(list(row, null), list(other)), is(nullValue()));
    assertThat(arraysOverlap(list(), input), is(false));
    assertThat(input, is(list(row, null, other, equalRow)));
  }

  // Tests for the pass-through mode of flatUncollect: designated input
  // fields are copied unchanged into every output row.

  /** Applies {@code fn} to a single input row and collects all output rows. */
  private static List<List<Object>> collectRows(
      Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn,
      Object inputRow) {
    final List<List<Object>> result = new ArrayList<>();
    for (FlatLists.ComparableList<Comparable> row : fn.apply(inputRow)) {
      result.add(new ArrayList<>(row));
    }
    return result;
  }

  /** Like {@link #collectRows}, but for the single-output-column case, where
   * {@link SqlFunctions#flatUncollect} returns bare scalars
   * (matching {@link org.apache.calcite.adapter.enumerable.JavaRowFormat#SCALAR})
   * rather than singleton rows. */
  @SuppressWarnings("rawtypes")
  private static List<Object> collectScalarRows(
      Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn,
      Object inputRow) {
    final List<Object> result = new ArrayList<>();
    for (Object row : (Enumerable) fn.apply(inputRow)) {
      result.add(row);
    }
    return result;
  }

  @Test void testFlatUncollectPassthroughInner() {
    // Models SELECT t.name, u.x FROM t, UNNEST(t.arr) AS u(x)
    //    TABLE t(name VARCHAR, arr INTEGER ARRAY)
    // name passes through, arr is unnested, INNER semantics.
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{0}, new int[]{1},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            false,
            2,
            false);

    // Non-empty collection: one output row per element.
    List<List<Object>> rows =
        collectRows(fn, new Object[]{"a", Arrays.asList(10, 20, 30)});
    assertThat(rows, hasSize(3));
    assertThat(rows.get(0), is(list("a", 10)));
    assertThat(rows.get(1), is(list("a", 20)));
    assertThat(rows.get(2), is(list("a", 30)));
    // Empty collection: row dropped.
    assertThat(collectRows(fn, new Object[]{"b", Collections.emptyList()}), hasSize(0));
    // Null collection: row dropped (null-safe).
    assertThat(collectRows(fn, new Object[]{"c", null}), hasSize(0));
  }

  @Test void testFlatUncollectPassthroughOuter() {
    // Models SELECT t.name, u.x FROM t LEFT JOIN UNNEST(t.arr) AS u(x) ON TRUE
    // for TABLE t(name VARCHAR, arr INTEGER ARRAY)
    // name passes through, arr is unnested, OUTER (LEFT JOIN) semantics.
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{0}, new int[]{1},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            false,
            2,
            true);

    // Non-empty collection: same behaviour as INNER.
    List<List<Object>> rows =
        collectRows(fn, new Object[]{"a", Arrays.asList(1, 2)});
    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(list("a", 1)));
    assertThat(rows.get(1), is(list("a", 2)));

    // Empty collection: one null row; passthrough field preserved.
    List<List<Object>> emptyRows =
        collectRows(fn, new Object[]{"b", Collections.emptyList()});
    assertThat(emptyRows, hasSize(1));
    assertThat(emptyRows.get(0), is(Arrays.asList("b", null)));

    // Null collection: one null row; passthrough field preserved.
    List<List<Object>> nullRows =
        collectRows(fn, new Object[]{"c", null});
    assertThat(nullRows, hasSize(1));
    assertThat(nullRows.get(0), is(Arrays.asList("c", null)));
  }

  @Test void testFlatUncollectPassthroughOrdinality() {
    // Models SELECT t.name, u.x, u.o
    //     FROM t, UNNEST(t.arr) WITH ORDINALITY AS u(x, o)
    // for TABLE t(name VARCHAR, arr INTEGER ARRAY)
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> innerFn =
        SqlFunctions.flatUncollect(
            new int[]{0}, new int[]{1},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            true,
            2,
            false);

    List<List<Object>> rows =
        collectRows(innerFn, new Object[]{"a", Arrays.asList(10, 20)});
    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(list("a", 10, 1)));
    assertThat(rows.get(1), is(list("a", 20, 2)));

    // Models SELECT t.name, u.x, u.o
    //     FROM t LEFT JOIN UNNEST(t.arr) WITH ORDINALITY AS u(x, o) ON TRUE
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> outerFn =
        SqlFunctions.flatUncollect(
            new int[]{0}, new int[]{1},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            true,
            2,
            true);

    List<List<Object>> outerEmpty =
        collectRows(outerFn, new Object[]{"b", Collections.emptyList()});
    assertThat(outerEmpty, hasSize(1));
    assertThat(outerEmpty.get(0), is(Arrays.asList("b", null, null)));
  }

  @Test void testFlatUncollectDroppedField() {
    // Models SELECT t.y, u.x FROM t, UNNEST(t.arr) AS u(x)
    // for TABLE t(x VARCHAR, arr INTEGER ARRAY, y VARCHAR)
    // column x is dropped from the output
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{2}, new int[]{1},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            false,
            3,
            false);

    List<List<Object>> rows =
        collectRows(fn, new Object[]{"x", Arrays.asList(10, 20), "y"});
    assertThat(rows, hasSize(2));
    assertThat(rows.get(0), is(list("y", 10)));
    assertThat(rows.get(1), is(list("y", 20)));
  }

  @Test void testFlatUncollectScalarRowFormat() {
    // Models SELECT u.x FROM t, UNNEST(t.arr) AS u(x)
    // for TABLE t(arr INTEGER ARRAY).
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> fn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            false,
            1,
            false);

    List<Object> rows = collectScalarRows(fn, Arrays.asList(10, 20, 30));
    assertThat(rows, hasSize(3));
    assertThat(rows.get(0), is(10));
    assertThat(rows.get(1), is(20));
    assertThat(rows.get(2), is(30));

    // Empty in OUTER scalar format: one bare null row.
    final Function1<Object, Enumerable<FlatLists.ComparableList<Comparable>>> outerFn =
        SqlFunctions.flatUncollect(
            new int[]{}, new int[]{0},
            new int[]{FIELD_IS_SCALAR},
            new SqlFunctions.FlatProductInputType[]{SCALAR},
            false,
            1,
            true);

    List<Object> outerEmpty = collectScalarRows(outerFn, Collections.emptyList());
    assertThat(outerEmpty, hasSize(1));
    assertThat(outerEmpty.get(0), is(nullValue()));
  }
}
