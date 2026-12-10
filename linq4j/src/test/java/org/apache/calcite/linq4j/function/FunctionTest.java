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
package org.apache.calcite.linq4j.function;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.lessThan;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Test for {@link Functions}.
 */
class FunctionTest {
  /** Unit test for {@link Functions#filter}. */
  @Test void testFilter() {
    final List<String> abc = Arrays.asList("A", "B", "C", "D");
    // a miss, then a hit
    assertThat(Functions.filter(abc, v1 -> !v1.equals("B")),
        hasToString("[A, C, D]"));
    // a hit, then all misses
    assertThat(Functions.filter(abc, v1 -> v1.equals("A")),
        hasToString("[A]"));
    // two hits, then a miss
    assertThat(Functions.filter(abc, v1 -> !v1.equals("C")),
        hasToString("[A, B, D]"));
    assertSame(Collections.emptyList(),
        Functions.filter(abc, Functions.falsePredicate1()));
    assertSame(abc,
        Functions.filter(abc, Functions.truePredicate1()));
  }

  /** Unit test for {@link Functions#exists}. */
  @Test void testExists() {
    final List<Integer> ints = Arrays.asList(1, 10, 2);
    final List<Integer> empty = Collections.emptyList();
    assertFalse(
        Functions.exists(ints, v1 -> v1 > 20));
    assertFalse(
        Functions.exists(empty, Functions.falsePredicate1()));
    assertFalse(
        Functions.exists(empty, Functions.truePredicate1()));
  }

  /** Unit test for {@link Functions#all}. */
  @Test void testAll() {
    final List<Integer> ints = Arrays.asList(1, 10, 2);
    final List<Integer> empty = Collections.emptyList();
    assertFalse(
        Functions.all(ints, v1 -> v1 > 20));
    assertTrue(
        Functions.all(ints, v1 -> v1 < 20));
    assertFalse(
        Functions.all(ints, v1 -> v1 < 10));
    assertTrue(
        Functions.all(empty, Functions.falsePredicate1()));
    assertTrue(
        Functions.all(empty, Functions.truePredicate1()));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7952">[CALCITE-7952]
   * Functions.deepEquals and Functions.deepHashCode should ignore BigDecimal scale</a>. */
  @Test void testDeepComparerBigDecimal() {
    final BigDecimal a = new BigDecimal("1.0");
    final BigDecimal b = new BigDecimal("1.00");
    final EqualityComparer<Object> comparer = Functions.deepComparer();
    assertTrue(comparer.equal(a, b));
    assertThat(comparer.hashCode(a), is(comparer.hashCode(b)));
    assertFalse(comparer.equal(a, new BigDecimal("1.01")));

    final Object[] array = {map(a, a)};
    final List<?> list = Collections.singletonList(map(b, b));
    assertTrue(comparer.equal(array, list));
    assertThat(comparer.hashCode(array), is(comparer.hashCode(list)));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7952">[CALCITE-7952]
   * Functions.deepEquals and Functions.deepHashCode should ignore BigDecimal scale</a>. */
  @Test void testDeepComparerBigDecimalAtMinimumScale() {
    final BigDecimal a = BigDecimal.valueOf(10, Integer.MIN_VALUE);
    final BigDecimal b = BigDecimal.valueOf(100, Integer.MIN_VALUE + 1);
    assertTrue(Functions.deepEquals(a, b));
    assertThat(Functions.deepHashCode(a), is(Functions.deepHashCode(b)));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7841">[CALCITE-7841]
   * Optimize deep equality comparison of maps</a>. */
  @Test void testDeepEqualsMaps() {
    assertTrue(Functions.deepEquals(map(), map()));
    assertNotDeepEqual(map(1, "a", 2, "b"), map(1, "a"), "sizes differ");

    final IntFunction<Object> values = i -> "v" + i / 2;
    for (int size : new int[] {4, 17, 20, 100}) {
      final int last = size - 1;
      final Map<String, IntFunction<Object>> keyKinds = new LinkedHashMap<>();
      keyKinds.put("string keys", i -> i == last - 1 ? null : "k" + i);
      keyKinds.put("decimal keys", i -> new BigDecimal(i / 2).setScale(i % 2));
      keyKinds.put("row keys", i -> new Object[] {i / 2});
      keyKinds.put("string and row keys",
          i -> i % 3 == 0 ? "k" + i : new Object[] {i / 2});
      keyKinds.forEach((kind, keys) -> {
        final String message = kind + ", size " + size;
        final Map<Object, Object> map = blockReversedMap(size, 1, keys, values);
        for (int block : new int[] {1, 7, 30, size}) {
          assertTrue(
              Functions.deepEquals(map,
                  blockReversedMap(size, block, keys, values)),
              message + ", block " + block);
        }
        assertNotDeepEqual(map,
            blockReversedMap(size, size, keys,
                i -> i == last ? "x" : values.apply(i)),
            "value differs, " + message);
        assertNotDeepEqual(map,
            blockReversedMap(size, size, i -> i == last ? "x" : keys.apply(i),
                values),
            "key differs, " + message);
      });
    }

    assertNotDeepEqual(
        blockReversedMap(100, 1, i -> i == 99 ? "Aa" : "k" + i, values),
        blockReversedMap(100, 100, i -> i == 99 ? "BB" : "k" + i, values),
        "key differs but has the same hash code");
    final IntFunction<Object> sameHashKeys = i -> ((long) i << 32) | i;
    assertTrue(
        Functions.deepEquals(blockReversedMap(100, 1, sameHashKeys, values),
            blockReversedMap(100, 100, sameHashKeys, values)),
        "keys that all have the same hash code");
    assertTrue(
        Functions.deepEquals(
            blockReversedMap(100, 1, i -> new BigDecimal(i), values),
            blockReversedMap(100, 100, i -> new BigDecimal(i).setScale(2),
                values)),
        "decimal keys of different scales");
    assertTrue(
        Functions.deepEquals(
            blockReversedMap(100, 1, i -> new Object[] {i}, values),
            blockReversedMap(100, 100, i -> Collections.singletonList(i),
                values)),
        "array keys and list keys");

    final Object[] cyclic = new Object[1];
    cyclic[0] = cyclic;
    final IntFunction<Object> cyclicKeys = i -> i == 99 ? cyclic : "k" + i;
    assertTrue(
        Functions.deepEquals(blockReversedMap(100, 1, cyclicKeys, values),
            blockReversedMap(100, 100, cyclicKeys, values)),
        "key that contains itself");
    assertNotDeepEqual(blockReversedMap(100, 1, i -> "k" + i, values),
        blockReversedMap(100, 100, cyclicKeys, values),
        "key that contains itself, in the second map");
    assertNotDeepEqual(blockReversedMap(100, 1, cyclicKeys, values),
        blockReversedMap(100, 100, i -> "k" + i, values),
        "key that contains itself, in the first map");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7841">[CALCITE-7841]
   * Optimize deep equality comparison of maps</a>. */
  @Test void testDeepEqualsMapsReadsKeysLinearly() {
    final int size = 1000;
    final AtomicInteger keyReads = new AtomicInteger();
    final IntFunction<Object> keys = i -> "k" + i;
    final IntFunction<Object> values = i -> i;
    final Map<Object, Object> forward =
        countingMap(blockReversedMap(size, 1, keys, values), keyReads);
    final Map<Object, Object> reverse =
        countingMap(blockReversedMap(size, size, keys, values), keyReads);
    assertTrue(Functions.deepEquals(forward, reverse));
    assertThat(keyReads.get(), lessThan(100 * size));
  }

  private static void assertNotDeepEqual(Object v1, Object v2, String message) {
    assertFalse(Functions.deepEquals(v1, v2), message);
    assertFalse(Functions.deepEquals(v2, v1), message);
  }

  /** Creates a map of entries 0 to {@code size} - 1, where entry {@code i}
   * has key {@code keys.apply(i)} and value {@code values.apply(i)}. The
   * entries are in blocks of at most {@code block} entries, and each block
   * is in reverse order. */
  private static Map<Object, Object> blockReversedMap(int size, int block,
      IntFunction<Object> keys, IntFunction<Object> values) {
    final Map<Object, Object> result = new LinkedHashMap<>();
    for (int start = 0; start < size; start += block) {
      for (int i = Math.min(start + block, size) - 1; i >= start; i--) {
        result.put(keys.apply(i), values.apply(i));
      }
    }
    return result;
  }

  /** Creates a map with the entries of {@code map}, in the same order. Each
   * call of the {@code getKey} method of an entry adds one to
   * {@code keyReads}. */
  private static Map<Object, Object> countingMap(Map<Object, Object> map,
      AtomicInteger keyReads) {
    final List<Map.Entry<Object, Object>> entries = new ArrayList<>();
    map.forEach((key, value) ->
        entries.add(
            new AbstractMap.SimpleImmutableEntry<Object, Object>(key, value) {
              @Override public Object getKey() {
                keyReads.incrementAndGet();
                return super.getKey();
              }
            }));
    return new AbstractMap<Object, Object>() {
      @Override public Set<Map.Entry<Object, Object>> entrySet() {
        return new AbstractSet<Map.Entry<Object, Object>>() {
          @Override public Iterator<Map.Entry<Object, Object>> iterator() {
            return entries.iterator();
          }

          @Override public int size() {
            return entries.size();
          }
        };
      }
    };
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7837">[CALCITE-7837]
   * ARRAY_MIN, ARRAY_MAX and SORT_ARRAY throw ClassCastException for ROW elements</a>. */
  @Test void testCompareNumbersWithSpecialFloatingPointValues() {
    final List<List<Number>> types =
        Arrays.asList(
            Arrays.asList(Double.NEGATIVE_INFINITY, -1D, 1D, Double.POSITIVE_INFINITY, Double.NaN),
        Arrays.asList(Float.NEGATIVE_INFINITY, -1F, 1F, Float.POSITIVE_INFINITY, Float.NaN));
    for (List<Number> values : types) {
      for (int i = 0; i < values.size(); i++) {
        for (int j = 0; j < values.size(); j++) {
          assertThat(values.get(i) + " compared with " + values.get(j),
              Integer.signum(Functions.compareListItems(values.get(i), values.get(j))),
              is(Integer.compare(i, j)));
        }
      }
    }
    assertThat(Functions.compareListItems(-0D, 0D), is(0));
    assertThat(Functions.compareListItems(0D, -0D), is(0));
    assertThat(Functions.compareListItems(-0F, 0F), is(0));
    assertThat(Functions.compareListItems(0F, -0F), is(0));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7837">[CALCITE-7837]
   * ARRAY_MIN, ARRAY_MAX and SORT_ARRAY throw ClassCastException for ROW elements</a>. */
  @Test void testCompareNumbersOfDifferentTypes() {
    final List<Number> ones = Arrays.asList(1, 1L, 1F, 1D, BigInteger.ONE, BigDecimal.ONE);
    for (Number a : ones) {
      for (Number b : ones) {
        assertThat(Functions.compareListItems(a, b), is(0));
      }
    }
    // Finite numbers must still be compared without losing decimal precision.
    assertTrue(Functions.compareListItems(1D, new BigDecimal("1.0000000000000000001")) < 0);
    assertTrue(Functions.compareListItems(Long.MAX_VALUE, Long.MAX_VALUE - 1) > 0);
    assertTrue(Functions.compareListItems(Double.MAX_VALUE, new BigDecimal("1E400")) < 0);
    assertThat(Functions.compareListItems(BigInteger.TEN.pow(400), new BigDecimal("1E400")),
        is(0));
  }

  /** Unit test for {@link Functions#compareMaps}. Maps are unordered, so the
   * comparison must not depend on insertion order, and must return 0 exactly
   * when the maps have equal contents; see
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7689">[CALCITE-7689]
   * MAP equality compares maps by insertion order</a>. */
  @Test void testCompareMaps() {
    // Equal contents, same and different insertion order
    assertThat(Functions.compareMaps(map(1, 2, 3, 4), map(1, 2, 3, 4)), is(0));
    assertThat(Functions.compareMaps(map(1, 2, 3, 4), map(3, 4, 1, 2)), is(0));
    assertThat(Functions.compareMaps(map(3, 4, 1, 2), map(1, 2, 3, 4)), is(0));

    // Different value for one key: unequal, antisymmetric
    final Map<Object, Object> a = map(1, 2, 3, 4);
    final Map<Object, Object> c = map(1, 2, 3, 5);
    assertTrue(Functions.compareMaps(a, c) < 0);
    assertTrue(Functions.compareMaps(c, a) > 0);

    // Different keys and different sizes
    assertTrue(Functions.compareMaps(map(1, 2), map(2, 2)) != 0);
    assertTrue(Functions.compareMaps(map(1, 2), map(1, 2, 3, 4)) < 0);
    assertTrue(Functions.compareMaps(map(1, 2, 3, 4), map(1, 2)) > 0);

    // The order must be transitive: b equals a, so b and a must compare to c
    // with the same sign
    final Map<Object, Object> b = map(3, 4, 1, 2);
    assertTrue(Functions.compareMaps(b, c) < 0);

    // Null values compare equal to each other and follow the same rule
    assertThat(Functions.compareMaps(map(1, null, 3, 4), map(3, 4, 1, null)),
        is(0));
    assertTrue(Functions.compareMaps(map(1, null, 3, 4), map(1, 2, 3, 4)) != 0);

    // Nested maps as values are also compared by contents
    assertThat(
        Functions.compareMaps(map("k", map(1, 2, 3, 4)),
            map("k", map(3, 4, 1, 2))),
        is(0));
  }

  /** Creates a {@link LinkedHashMap} whose iteration order is the order of
   * the given alternating keys and values. */
  private static Map<Object, Object> map(Object... kv) {
    final Map<Object, Object> result = new LinkedHashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      result.put(kv[i], kv[i + 1]);
    }
    return result;
  }

  /** Unit test for {@link Functions#generate}. */
  @Test void testGenerate() {
    final IntFunction<String> xx =
        new IntFunction<String>() {
          public String apply(int a0) {
            return a0 == 0 ? "0" : "x" + apply(a0 - 1);
          }
        };
    assertThat(Functions.generate(0, xx), hasToString("[]"));
    assertThat(Functions.generate(1, xx), hasToString("[0]"));
    assertThat(Functions.generate(3, xx), hasToString("[0, x0, xx0]"));
    try {
      final List<String> generate = Functions.generate(-2, xx);
      fail("expected error, got " + generate);
    } catch (IllegalArgumentException e) {
      // ok
    }
  }
}
