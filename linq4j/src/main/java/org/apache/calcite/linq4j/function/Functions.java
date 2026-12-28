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

import org.jspecify.annotations.Nullable;

import java.io.Serializable;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.RandomAccess;
import java.util.function.IntFunction;

import static java.util.Objects.requireNonNull;

/**
 * Utilities relating to functions.
 */
public abstract class Functions {
  private Functions() {}

  public static final Map<Class<? extends Function>, Class> FUNCTION_RESULT_TYPES =
      Collections.unmodifiableMap(
          map(Function0.class, Object.class,
              Function1.class, Object.class,
              Function2.class, Object.class,
              BigDecimalFunction1.class, BigDecimal.class,
              DoubleFunction1.class, Double.TYPE,
              FloatFunction1.class, Float.TYPE,
              IntegerFunction1.class, Integer.TYPE,
              LongFunction1.class, Long.TYPE,
              NullableBigDecimalFunction1.class, BigDecimal.class,
              NullableDoubleFunction1.class, Double.class,
              NullableFloatFunction1.class, Float.class,
              NullableIntegerFunction1.class, Integer.class,
              NullableLongFunction1.class, Long.class));

  private static final Map<Class, Class<? extends Function>> FUNCTION1_CLASSES =
      Collections.unmodifiableMap(
          new HashMap<>(inverse(FUNCTION_RESULT_TYPES)));

  private static final Comparator NULLS_FIRST_COMPARATOR =
      new NullsFirstComparator();

  private static final Comparator NULLS_LAST_COMPARATOR =
      new NullsLastComparator();

  private static final Comparator NULLS_LAST_REVERSE_COMPARATOR =
      new NullsLastReverseComparator();

  private static final Comparator NULLS_FIRST_REVERSE_COMPARATOR =
      new NullsFirstReverseComparator();

  private static final EqualityComparer<Object> IDENTITY_COMPARER =
      new IdentityEqualityComparer();

  private static final EqualityComparer<@Nullable Object[]> ARRAY_COMPARER =
      new ArrayEqualityComparer();

  private static final EqualityComparer<@Nullable Object> DEEP_COMPARER =
      new DeepEqualityComparer();

  /** Number of entries that {@link #mapDeepEquals} lets the search for the
   * partner of an entry pass over: on average for each entry, before it
   * tries to hash the keys; and among the keys of one hash code, after. */
  private static final int MAP_SCAN_LIMIT = 8;

  private static final Function1 CONSTANT_NULL_FUNCTION1 =
      (Function1<Object, @Nullable Object>) s -> null;

  private static final Function1 TO_STRING_FUNCTION1 =
      (Function1<Object, String>) Object::toString;

  @SuppressWarnings("unchecked")
  private static <K, V> Map<K, V> map(K k, V v, Object... rest) {
    final Map<K, V> map = new HashMap<>();
    map.put(k, v);
    for (int i = 0; i < rest.length; i++) {
      map.put((K) rest[i++], (V) rest[i++]);
    }
    return map;
  }

  private static <K, V> Map<V, K> inverse(Map<K, V> map) {
    HashMap<V, K> inverseMap = new HashMap<>();
    for (Map.Entry<K, V> entry : map.entrySet()) {
      inverseMap.put(entry.getValue(), entry.getKey());
    }
    return inverseMap;
  }

  /** Returns a 1-parameter function that always returns the same value. */
  public static <T, R> Function1<T, R> constant(final R r) {
    return s -> r;
  }

  /** Returns a 1-parameter function that always returns null. */
  @SuppressWarnings("unchecked")
  public static <T, R> Function1<T, R> constantNull() {
    return CONSTANT_NULL_FUNCTION1;
  }

  /**
   * A predicate with one parameter that always returns {@code true}.
   *
   * @param <T> First parameter type
   *
   * @return Predicate that always returns true
   */
  public static <T> Predicate1<T> truePredicate1() {
    //noinspection unchecked
    return (Predicate1<T>) Predicate1.TRUE;
  }

  /**
   * A predicate with one parameter that always returns {@code true}.
   *
   * @param <T> First parameter type
   *
   * @return Predicate that always returns true
   */
  public static <T> Predicate1<T> falsePredicate1() {
    //noinspection unchecked
    return (Predicate1<T>) Predicate1.FALSE;
  }

  /**
   * A predicate with two parameters that always returns {@code true}.
   *
   * @param <T1> First parameter type
   * @param <T2> Second parameter type
   *
   * @return Predicate that always returns true
   */
  public static <T1, T2> Predicate2<T1, T2> truePredicate2() {
    //noinspection unchecked
    return (Predicate2<T1, T2>) Predicate2.TRUE;
  }

  /**
   * A predicate with two parameters that always returns {@code false}.
   *
   * @param <T1> First parameter type
   * @param <T2> Second parameter type
   *
   * @return Predicate that always returns false
   */
  public static <T1, T2> Predicate2<T1, T2> falsePredicate2() {
    //noinspection unchecked
    return (Predicate2<T1, T2>) Predicate2.FALSE;
  }

  public static <TSource> Function1<TSource, TSource> identitySelector() {
    //noinspection unchecked
    return (Function1) Function1.IDENTITY;
  }

  /** Returns a selector that calls the {@link Object#toString()} method on
   * each element. */
  public static <TSource> Function1<TSource, String> toStringSelector() {
    //noinspection unchecked
    return TO_STRING_FUNCTION1;
  }

  /**
   * Creates a predicate that returns whether an object is an instance of a
   * particular type or is null.
   *
   * @param clazz Desired type
   * @param <T> Type of objects to test
   * @param <T2> Desired type
   *
   * @return Predicate that tests for desired type
   */
  public static <T, T2> Predicate1<T> ofTypePredicate(final Class<T2> clazz) {
    return v1 -> v1 == null || clazz.isInstance(v1);
  }

  public static <T1, T2> Predicate2<T1, T2> toPredicate2(
      final Predicate1<T1> p1) {
    return (v1, v2) -> p1.apply(v1);
  }

  /**
   * Converts a 2-parameter function to a predicate.
   */
  public static <T1, T2> Predicate2<T1, T2> toPredicate(
      final Function2<T1, T2, Boolean> function) {
    return function::apply;
  }

  /**
   * Returns the appropriate interface for a lambda function with
   * 1 argument and the given return type.
   *
   * <p>For example:
   * functionClass(Integer.TYPE) returns IntegerFunction1.class;
   * functionClass(String.class) returns Function1.class.
   *
   * @param aClass Return type
   *
   * @return Function class
   */
  public static Class<? extends Function> functionClass(Type aClass) {
    Class<? extends Function> c = FUNCTION1_CLASSES.get(aClass);
    if (c != null) {
      return c;
    }
    return Function1.class;
  }

  /**
   * Adapts an {@link IntegerFunction1} (that returns an {@code int}) to
   * an {@link Function1} returning an {@link Integer}.
   */
  public static <T1> Function1<T1, Integer> adapt(
      final IntegerFunction1<T1> f) {
    return f::apply;
  }

  /**
   * Adapts a {@link DoubleFunction1} (that returns a {@code double}) to
   * an {@link Function1} returning a {@link Double}.
   */
  public static <T1> Function1<T1, Double> adapt(final DoubleFunction1<T1> f) {
    return f::apply;
  }

  /**
   * Adapts a {@link LongFunction1} (that returns a {@code long}) to
   * an {@link Function1} returning a {@link Long}.
   */
  public static <T1> Function1<T1, Long> adapt(final LongFunction1<T1> f) {
    return f::apply;
  }

  /**
   * Adapts a {@link FloatFunction1} (that returns a {@code float}) to
   * an {@link Function1} returning a {@link Float}.
   */
  public static <T1> Function1<T1, Float> adapt(final FloatFunction1<T1> f) {
    return f::apply;
  }

  /**
   * Creates a view of a list that applies a function to each element.
   *
   * @deprecated Use {@link com.google.common.collect.Lists#transform}
   */
  @Deprecated // to be removed before 2.0
  public static <T1, R> List<R> adapt(final List<T1> list,
      final Function1<T1, R> f) {
    return new AbstractList<R>() {
      @Override public R get(int index) {
        return f.apply(list.get(index));
      }

      @Override public int size() {
        return list.size();
      }
    };
  }

  /**
   * Creates a view of an array that applies a function to each element.
   *
   * @deprecated Use {@link com.google.common.collect.Lists#transform}
   * and {@link Arrays#asList(Object[])}
   */
  @Deprecated // to be removed before 2.0
  public static <T, R> List<R> adapt(final T[] ts,
      final Function1<T, R> f) {
    return new AbstractList<R>() {
      @Override public R get(int index) {
        return f.apply(ts[index]);
      }

      @Override public int size() {
        return ts.length;
      }
    };
  }

  /**
   * Creates a copy of a list, applying a function to each element.
   */
  public static <T1, R> List<R> apply(final List<T1> list,
      final Function1<T1, R> f) {
    final List<R> list2 = new ArrayList<>(list.size());
    for (T1 t : list) {
      list2.add(f.apply(t));
    }
    return list2;
  }

  /** Returns a list that contains only elements of {@code list} that match
   * {@code predicate}. Avoids allocating a list if all elements match or no
   * elements match. */
  @SuppressWarnings("MixedMutabilityReturnType")
  public static <E> List<E> filter(List<E> list, Predicate1<E> predicate) {
  sniff:
    {
      int hitCount = 0;
      int missCount = 0;
      for (E e : list) {
        if (predicate.apply(e)) {
          if (missCount > 0) {
            break sniff;
          }
          ++hitCount;
        } else {
          if (hitCount > 0) {
            break sniff;
          }
          ++missCount;
        }
      }
      if (hitCount == 0) {
        return Collections.emptyList();
      }
      if (missCount == 0) {
        return list;
      }
    }
    final List<E> list2 = new ArrayList<>(list.size());
    for (E e : list) {
      if (predicate.apply(e)) {
        list2.add(e);
      }
    }
    return list2;
  }

  /** Returns whether there is an element in {@code list} for which
   * {@code predicate} is true. */
  public static <E> boolean exists(List<? extends E> list,
      Predicate1<E> predicate) {
    for (E e : list) {
      if (predicate.apply(e)) {
        return true;
      }
    }
    return false;
  }

  /** Returns whether {@code predicate} is true for all elements of
   * {@code list}. */
  public static <E> boolean all(List<? extends E> list,
      Predicate1<E> predicate) {
    for (E e : list) {
      if (!predicate.apply(e)) {
        return false;
      }
    }
    return true;
  }

  /** Returns a list generated by applying a function to each index between
   * 0 and {@code size} - 1. */
  public static <E extends @Nullable Object> List<E> generate(final int size,
      final IntFunction<E> fn) {
    if (size < 0) {
      throw new IllegalArgumentException();
    }
    return new GeneratingList<>(size, fn);
  }

  /**
   * Returns a function of arity 0 that does nothing.
   *
   * @param <R> Return type
   * @return Function that does nothing.
   */
  public static <R> Function0<R> ignore0() {
    //noinspection unchecked
    return Ignore.INSTANCE;
  }

  /**
   * Returns a function of arity 1 that does nothing.
   *
   * @param <R> Return type
   * @param <T0> Type of parameter 0
   * @return Function that does nothing.
   */
  public static <R, T0> Function1<R, T0> ignore1() {
    //noinspection unchecked
    return Ignore.INSTANCE;
  }

  /**
   * Returns a function of arity 2 that does nothing.
   *
   * @param <R> Return type
   * @param <T0> Type of parameter 0
   * @param <T1> Type of parameter 1
   * @return Function that does nothing.
   */
  public static <R extends @Nullable Object, T0 extends @Nullable Object,
      T1 extends @Nullable Object> Function2<R, T0, T1> ignore2() {
    //noinspection unchecked
    return Ignore.INSTANCE;
  }

  /**
   * Returns a {@link Comparator} that handles null values.
   *
   * @param nullsFirst Whether nulls come before all other values
   * @param reverse Whether to reverse the usual order of {@link Comparable}s
   */
  @SuppressWarnings("unchecked")
  public static <T extends Comparable<T>> Comparator<T> nullsComparator(
      boolean nullsFirst,
      boolean reverse) {
    return (Comparator<T>)
        (reverse
        ? (nullsFirst
          ? NULLS_FIRST_REVERSE_COMPARATOR
          : NULLS_LAST_REVERSE_COMPARATOR)
        : (nullsFirst
          ? NULLS_FIRST_COMPARATOR
          : NULLS_LAST_COMPARATOR));
  }

  /**
   * Returns a {@link Comparator} that handles null values.
   *
   * @param nullsFirst Whether nulls come before all other values
   * @param reverse Whether to reverse the usual order of {@link Comparable}s
   * @param comparator Comparator to be used for comparison
   */
  @SuppressWarnings("unchecked")
  public static <T extends Comparable<T>> Comparator<T> nullsComparator(
      boolean nullsFirst,
      boolean reverse,
      Comparator<T> comparator) {
    return (T o1, T o2) -> {
      if (o1 == o2) {
        return 0;
      }
      if (o1 == null) {
        return nullsFirst ? -1 : 1;
      }
      if (o2 == null) {
        return nullsFirst ? 1 : -1;
      }
      return reverse ? -comparator.compare(o1, o2) : comparator.compare(o1, o2);
    };
  }

  /**
   * Returns an {@link EqualityComparer} that uses object identity and hash
   * code.
   */
  @SuppressWarnings("unchecked")
  public static <T> EqualityComparer<T> identityComparer() {
    return (EqualityComparer) IDENTITY_COMPARER;
  }

  /**
   * Returns an {@link EqualityComparer} that works on arrays of objects.
   */
  @SuppressWarnings("unchecked")
  public static <T> EqualityComparer<T[]> arrayComparer() {
    return (EqualityComparer) ARRAY_COMPARER;
  }

  /**
   * Returns an {@link EqualityComparer} that uses a selector function.
   */
  public static <T, T2> EqualityComparer<T> selectorComparer(
      Function1<T, T2> selector) {
    return new SelectorEqualityComparer<>(selector);
  }

  /**
   * Returns an {@link EqualityComparer} that compares values deeply:
   * {@code Object[]} arrays and {@link List}s are compared element-wise and
   * recursively, and compare equal to each other when their elements are
   * equal, regardless of container kind; primitive arrays are compared by
   * content; {@link BigDecimal} values are compared numerically, ignoring scale;
   * {@code null} equals {@code null}.
   *
   * <p>This implements the SQL "not distinct" semantics used by
   * {@code GROUP BY}, {@code DISTINCT} and set operations. */
  @SuppressWarnings("unchecked")
  public static <T> EqualityComparer<T> deepComparer() {
    return (EqualityComparer) DEEP_COMPARER;
  }

  /** Array equality comparer. */
  private static class ArrayEqualityComparer
      implements EqualityComparer<@Nullable Object[]> {
    @Override public boolean equal(@Nullable Object[] v1, @Nullable Object[] v2) {
      return Arrays.deepEquals(v1, v2);
    }

    @Override public int hashCode(@Nullable Object[] t) {
      return Arrays.deepHashCode(t);
    }
  }

  /** Deep equality comparer; see {@link #deepComparer()}. */
  private static class DeepEqualityComparer
      implements EqualityComparer<@Nullable Object> {
    @Override public boolean equal(@Nullable Object v1, @Nullable Object v2) {
      return deepEquals(v1, v2);
    }

    @Override public int hashCode(@Nullable Object t) {
      return deepHashCode(t);
    }
  }

  /** Compares values recursively; see {@link #deepComparer()}. */
  public static boolean deepEquals(@Nullable Object v1, @Nullable Object v2) {
    if (v1 == v2) {
      return true;
    }
    if (v1 == null || v2 == null) {
      return false;
    }
    // Normalize both to List: an ARRAY of ROW is a List of Object[],
    // and each element is normalized in turn.
    final List<?> list1 = asListOrNull(v1);
    final List<?> list2 = asListOrNull(v2);
    if (list1 != null && list2 != null) {
      final int n = list1.size();
      if (n != list2.size()) {
        return false;
      }
      for (int i = 0; i < n; i++) {
        if (!deepEquals(list1.get(i), list2.get(i))) {
          return false;
        }
      }
      return true;
    }
    if (list1 != null || list2 != null) {
      return false;
    }
    if (v1 instanceof Map && v2 instanceof Map) {
      return mapDeepEquals((Map<?, ?>) v1, (Map<?, ?>) v2);
    }
    if (v1.getClass().isArray() && v2.getClass().isArray()) {
      // Primitive arrays (e.g. byte[] for BINARY values).
      return Arrays.deepEquals(new Object[] {v1}, new Object[] {v2});
    }
    if (v1 instanceof BigDecimal && v2 instanceof BigDecimal) {
      return ((BigDecimal) v1).compareTo((BigDecimal) v2) == 0;
    }
    return v1.equals(v2);
  }

  /** Compares two maps as unordered sets of entries, comparing keys and
   * values deeply.
   *
   * <p>Java {@link Map#equals} is already order-independent, but it looks a
   * key up by that key's own hashCode and equals, which matches a struct key
   * only by reference; hence the scan.
   *
   * <p>Each entry of {@code m1} is paired with the first unpaired entry of
   * {@code m2} that it is deep-equal to. */
  private static boolean mapDeepEquals(Map<?, ?> m1, Map<?, ?> m2) {
    if (m1.size() != m2.size()) {
      return false;
    }
    // The unpaired entries of m2, in order: the entries from head to
    // tail - 1 that are not null.
    final @Nullable Object[] unpaired = m2.entrySet().toArray();
    int head = 0;
    int tail = unpaired.length;
    // Number of entries that the scans may still pass over.
    long budget = (long) MAP_SCAN_LIMIT * unpaired.length;
    // Positions in unpaired, grouped by the hash code of the key of the
    // entry there; null unless that index has been built.
    Map<Integer, List<Integer>> positions = null;
    for (Map.Entry<?, ?> e1 : m1.entrySet()) {
      if (budget < 0) {
        // The scans have passed over many entries, as they do if the maps
        // are in a very different order; going on like that could take
        // quadratic time. Decide once whether to hash the keys of the
        // entries that are left or to go on scanning.
        budget = Long.MAX_VALUE;
        positions = scalarKeyPositions(unpaired, head, tail);
      }
      final int i = indexOfDeepEqualEntry(unpaired, head, tail, positions, e1);
      if (i < 0) {
        return false;
      }
      if (positions != null) {
        // Clear the entry rather than move the others: their positions must
        // not change.
        unpaired[i] = null;
        continue;
      }
      budget -= i - head;
      // Remove on match, so that keys that are deep-equal but distinct to
      // Java, as two Object[] with the same contents are, pair up one to
      // one. If the partner is not at an end, move the entries on the
      // shorter side of it.
      if (i == head) {
        head++;
      } else if (i == tail - 1) {
        tail--;
      } else if (i - head < tail - i) {
        System.arraycopy(unpaired, head, unpaired, head + 1, i - head);
        head++;
      } else {
        tail--;
        System.arraycopy(unpaired, i + 1, unpaired, i, tail - i);
      }
    }
    return true;
  }

  /** Returns the position of the first entry, from {@code start} to
   * {@code end} - 1 and not cleared, whose key and value are deep-equal to
   * those of {@code e}, or -1 if there is no such entry. */
  private static int indexOfDeepEqualEntry(@Nullable Object[] entries,
      int start, int end, Map.Entry<?, ?> e) {
    for (int i = start; i < end; i++) {
      final Map.Entry<?, ?> e2 = (Map.Entry<?, ?>) entries[i];
      if (e2 != null
          && deepEquals(e.getKey(), e2.getKey())
          && deepEquals(e.getValue(), e2.getValue())) {
        return i;
      }
    }
    return -1;
  }

  /** Returns the position of the first entry, from {@code start} to
   * {@code end} - 1 and not cleared, whose key and value are deep-equal to
   * those of {@code e}, or -1 if there is no such entry.
   *
   * <p>If {@code positions} is not null, it must be the result of
   * {@link #scalarKeyPositions} for the same entries. Then, if the key of
   * {@code e} is a scalar, only the entries whose key has the same hash
   * code are looked at. */
  private static int indexOfDeepEqualEntry(@Nullable Object[] entries,
      int start, int end, @Nullable Map<Integer, List<Integer>> positions,
      Map.Entry<?, ?> e) {
    if (positions == null || !isScalar(e.getKey())) {
      return indexOfDeepEqualEntry(entries, start, end, e);
    }
    final List<Integer> candidates = positions.get(deepHashCode(e.getKey()));
    if (candidates != null) {
      for (int i : candidates) {
        final Map.Entry<?, ?> e2 = (Map.Entry<?, ?>) entries[i];
        if (e2 != null
            && deepEquals(e.getKey(), e2.getKey())
            && deepEquals(e.getValue(), e2.getValue())) {
          return i;
        }
      }
    }
    return -1;
  }

  /** Returns the positions of the entries from {@code start} to
   * {@code end} - 1, in order, grouped by the hash code of the key.
   *
   * <p>Returns null if there are at most {@link #MAP_SCAN_LIMIT} entries,
   * if the key of some entry is not a scalar, or if more than
   * {@link #MAP_SCAN_LIMIT} keys have the same hash code. */
  private static @Nullable Map<Integer, List<Integer>> scalarKeyPositions(
      @Nullable Object[] entries, int start, int end) {
    if (end - start <= MAP_SCAN_LIMIT) {
      return null;
    }
    final Map<Integer, List<Integer>> positions = new HashMap<>();
    for (int i = start; i < end; i++) {
      final Object key =
          ((Map.Entry<?, ?>) requireNonNull(entries[i])).getKey();
      if (!isScalar(key)) {
        return null;
      }
      final List<Integer> sameHash =
          positions.computeIfAbsent(deepHashCode(key),
              hash -> new ArrayList<>(1));
      if (sameHash.size() == MAP_SCAN_LIMIT) {
        return null;
      }
      sameHash.add(i);
    }
    return positions;
  }

  /** Returns whether a map key is null, a string, a boolean, or a number of
   * one of the boxed primitive types. Such a key is deep-equal only to a key
   * of its own class, and its hash code is consistent with that.
   *
   * <p>No other key is hashed. Hashing a list, an array or a map visits all
   * of it, whereas comparing two of them stops at their first difference;
   * and a class that is not known might not have a hash code that is
   * consistent with its {@code equals}. */
  private static boolean isScalar(@Nullable Object key) {
    return key == null || key instanceof String || key instanceof Boolean
        || key instanceof Byte || key instanceof Short
        || key instanceof Integer || key instanceof Long
        || key instanceof Float || key instanceof Double;
  }

  /** Computes a hash code that is equal for values that
   * {@link #deepEquals} considers equal; in particular, an
   * {@code Object[]} and a {@link List} with equal elements hash alike. */
  public static int deepHashCode(@Nullable Object o) {
    if (o == null) {
      return 0x789d;
    }
    final List<?> list = asListOrNull(o);
    if (list != null) {
      int h = 1;
      for (Object element : list) {
        h = 31 * h + deepHashCode(element);
      }
      return h;
    }
    if (o instanceof Map) {
      // Sum of per-entry hashes, as Map.hashCode does, so that the hash
      // ignores entry order just as mapDeepEquals does.
      int h = 0;
      for (Map.Entry<?, ?> e : ((Map<?, ?>) o).entrySet()) {
        h += deepHashCode(e.getKey()) ^ deepHashCode(e.getValue());
      }
      return h;
    }
    if (o.getClass().isArray()) {
      return Arrays.deepHashCode(new Object[] {o});
    }
    if (o instanceof BigDecimal) {
      final BigDecimal decimal = (BigDecimal) o;
      try {
        return decimal.stripTrailingZeros().hashCode();
      } catch (ArithmeticException e) {
        // The fully stripped scale is below the minimum representable scale.
        return decimal.setScale(Integer.MIN_VALUE).hashCode();
      }
    }
    return o.hashCode();
  }

  /** Views {@code o} as a list if it is a {@code List} or an
   * {@code Object[]}; returns null otherwise. */
  private static @Nullable List<?> asListOrNull(Object o) {
    if (o instanceof List) {
      return (List<?>) o;
    }
    if (o instanceof Object[]) {
      return Arrays.asList((Object[]) o);
    }
    return null;
  }

  /** Identity equality comparer. */
  private static class IdentityEqualityComparer
      implements EqualityComparer<Object> {
    @Override public boolean equal(Object v1, Object v2) {
      return Objects.equals(v1, v2);
    }

    @Override public int hashCode(Object t) {
      return t == null ? 0x789d : t.hashCode();
    }
  }

  /** Selector equality comparer.
   *
   * @param <T> element type
   * @param <T2> target type */
  private static final class SelectorEqualityComparer<T, T2>
      implements EqualityComparer<T> {
    private final Function1<T, T2> selector;

    SelectorEqualityComparer(Function1<T, T2> selector) {
      this.selector = selector;
    }

    @Override public boolean equal(T v1, T v2) {
      return v1 == v2
          || v1 != null
          && v2 != null
          && Objects.equals(selector.apply(v1), selector.apply(v2));
    }

    @Override public int hashCode(T t) {
      return t == null ? 0x789d : Objects.hashCode(selector.apply(t));
    }
  }

  /** Nulls first comparator. */
  private static class NullsFirstComparator
      implements Comparator<Object>, Serializable {
    @Override public int compare(@Nullable Object o1, @Nullable Object o2) {
      if (o1 == o2) {
        return 0;
      }
      if (o1 == null) {
        return -1;
      }
      if (o2 == null) {
        return 1;
      }
      return compareListItems(o1, o2);
    }
  }

  /** Nulls last comparator. */
  private static class NullsLastComparator
      implements Comparator<Object>, Serializable {
    @Override public int compare(@Nullable Object o1, @Nullable Object o2) {
      return compareListItems(o1, o2);
    }
  }

  /** Nulls first reverse comparator. */
  private static class NullsFirstReverseComparator
      implements Comparator<Object>, Serializable  {
    @Override public int compare(@Nullable Object o1, @Nullable Object o2) {
      if (o1 == o2) {
        return 0;
      }
      if (o1 == null) {
        return -1;
      }
      if (o2 == null) {
        return 1;
      }
      return -compareListItems(o1, o2);
    }
  }

  public static int compareLists(List<? extends @Nullable Object> b0,
      List<? extends @Nullable Object> b1) {
    if (b0 == b1) {
      return 0;
    }
    if (b0.isEmpty() && b1.isEmpty()) {
      return 0;
    }
    for (int i = 0; i < b0.size() && i < b1.size(); i++) {
      final int comparison = compareListItems(b0.get(i), b1.get(i));
      if (comparison != 0) {
        return comparison;
      }
    }
    return Integer.compare(b0.size(), b1.size());
  }

  /**
   * Compares two maps.
   *
   * <p>Entries are compared in a canonical order, sorted by key and then by value.
   */
  public static int compareMaps(Map<? extends @Nullable Object, ? extends @Nullable Object> b0,
      Map<? extends @Nullable Object, ? extends @Nullable Object> b1) {
    if (b0 == b1) {
      return 0;
    }
    final Iterator<? extends Map.Entry<?, ?>> i0 = sortedEntries(b0).iterator();
    final Iterator<? extends Map.Entry<?, ?>> i1 = sortedEntries(b1).iterator();
    while (i0.hasNext() && i1.hasNext()) {
      Map.Entry<?, ?> e0 = i0.next();
      Map.Entry<?, ?> e1 = i1.next();
      int c = compareListItems(e0.getKey(), e1.getKey());
      if (c != 0) {
        return c;
      }
      c = compareListItems(e0.getValue(), e1.getValue());
      if (c != 0) {
        return c;
      }
    }
    if (i0.hasNext()) {
      return 1;
    }
    if (i1.hasNext()) {
      return -1;
    }
    return 0;
  }

  /** Returns the entries of a map in a canonical order that does not depend
   * on the map's iteration order: sorted by key, ties broken by value. */
  private static List<Map.Entry<?, ?>> sortedEntries(Map<?, ?> map) {
    final List<Map.Entry<?, ?>> entries = new ArrayList<>(map.entrySet());
    entries.sort((e0, e1) -> {
      final int c = compareListItems(e0.getKey(), e1.getKey());
      return c != 0 ? c : compareListItems(e0.getValue(), e1.getValue());
    });
    return entries;
  }

  private static BigDecimal toBigDecimal(Number number) {
    return number instanceof BigDecimal ? (BigDecimal) number
        : number instanceof BigInteger ? new BigDecimal((BigInteger) number)
        : number instanceof Long ? new BigDecimal(number.longValue())
        : new BigDecimal(number.doubleValue());
  }

  /** Compares two values as elements of a list, array or row: nested
   * collections and arrays are compared element-wise, numbers are compared by
   * value regardless of their Java type, and nulls sort last. Floating-point
   * values of the same Java type use their natural order, with signed zeros
   * comparing equal. */
  public static int compareListItems(@Nullable Object item0, @Nullable Object item1) {
    if (item0 == item1) {
      return 0;
    }
    if (item0 == null) {
      return 1;
    } else if (item1 == null) {
      return -1;
    }
    if (item0 instanceof List && item1 instanceof List) {
      final List<?> b0ItemList = (List<?>) item0;
      final List<?> b1ItemList = (List<?>) item1;
      return compareLists(b0ItemList, b1ItemList);
    } else if (item0 instanceof Map && item1 instanceof Map) {
      return compareMaps((Map) item0, (Map) item1);
    } else if (item0 instanceof Object[] && item1 instanceof Object[]) {
      return compareObjectArrays((Object[]) item0, (Object[]) item1);
    } else if (item0 instanceof Number && item1 instanceof Number) {
      if (item0 instanceof Double && item1 instanceof Double) {
        final double d0 = (Double) item0;
        final double d1 = (Double) item1;
        return d0 == d1 ? 0 : Double.compare(d0, d1);
      }
      if (item0 instanceof Float && item1 instanceof Float) {
        final float f0 = (Float) item0;
        final float f1 = (Float) item1;
        return f0 == f1 ? 0 : Float.compare(f0, f1);
      }
      final BigDecimal d0 = toBigDecimal((Number) item0);
      final BigDecimal d1 = toBigDecimal((Number) item1);
      return d0.compareTo(d1);
    } else if (item0.getClass().equals(item1.getClass())) {
      if (item0 instanceof Comparable<?>) {
        final Comparable b0Comparable = (Comparable) item0;
        final Comparable b1Comparable = (Comparable) item1;
        //noinspection unchecked
        return b0Comparable.compareTo(b1Comparable);
      }
      return Objects.equals(item0, item1)
          ? 0
          : Integer.compare(System.identityHashCode(item0), System.identityHashCode(item1));
    } else {
      // comparison between objects with different types are possible,
      // and they always return false
      return item0.getClass().getName().compareTo(item1.getClass().getName());
    }
  }

  public static int compareObjectArrays(@Nullable Object @Nullable [] b0,
      @Nullable Object @Nullable [] b1) {
    if (b0 == b1) {
      return 0;
    }
    if (b0 == null) {
      return 1;
    }
    if (b1 == null) {
      return -1;
    }
    return compareLists(Arrays.asList(b0), Arrays.asList(b1));
  }

  /** Nulls last reverse comparator. */
  private static class NullsLastReverseComparator
      implements Comparator<Object>, Serializable  {
    @Override public int compare(@Nullable Object o1, @Nullable Object o2) {
      if (o1 == o2) {
        return 0;
      }
      if (o1 == null) {
        return 1;
      }
      if (o2 == null) {
        return -1;
      }
      return -compareListItems(o1, o2);
    }
  }

  /** Ignore.
   *
   * @param <R> result type
   * @param <T0> first argument type
   * @param <T1> second argument type */
  @SuppressWarnings("NullAway") // only meaningful when R is instantiated nullable
  private static final class Ignore<R extends @Nullable Object, T0, T1>
      implements Function0<R>, Function1<T0, R>, Function2<T0, T1, R> {
    @Override public R apply() {
      return null;
    }

    @Override public R apply(T0 p0) {
      return null;
    }

    @Override public R apply(T0 p0, T1 p1) {
      return null;
    }

    static final Ignore INSTANCE = new Ignore<>();
  }

  /** List that generates each element using a function.
   *
   * @param <E> element type */
  private static class GeneratingList<E> extends AbstractList<E>
      implements RandomAccess {
    private final int size;
    private final IntFunction<E> fn;

    GeneratingList(int size, IntFunction<E>  fn) {
      this.size = size;
      this.fn = fn;
    }

    @Override public int size() {
      return size;
    }

    @Override public E get(int index) {
      return fn.apply(index);
    }
  }
}
