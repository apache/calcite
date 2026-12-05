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
package org.apache.calcite.rel.type;

import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlNameMatcher;
import org.apache.calcite.sql.validate.SqlNameMatchers;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Tests declared field matching and single-field resolution. */
class RelDataTypeFieldLookupTest {
  private final RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
  private final RelDataType integer = factory.createSqlType(SqlTypeName.INTEGER);

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testDeclaredMatches(boolean caseSensitive) {
    for (int width : new int[] {20, 21}) {
      final List<RelDataTypeField> fields = new ArrayList<>();
      for (String name : Arrays.asList("A", "a", "a")) {
        fields.add(new RelDataTypeFieldImpl(name, fields.size(), integer));
      }
      padFields(fields, width);
      final RelDataType row = new RelRecordType(fields);
      final List<RelDataTypeField> expected = fields.subList(caseSensitive ? 1 : 0, 3);
      assertEquals(expected, row.getFields("a", caseSensitive));
      assertSame(expected.get(0), row.getField("a", caseSensitive, false));
      assertTrue(row.getFields("missing", caseSensitive).isEmpty());
      assertNull(row.getField("missing", caseSensitive, false));
      assertThrows(UnsupportedOperationException.class,
          () -> row.getFields("a", caseSensitive).clear());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testIndexedLookups(boolean caseSensitive) {
    for (int width : new int[] {21, 128}) {
      final AtomicInteger nameReads = new AtomicInteger();
      final List<RelDataTypeField> fields = countingFields(width, nameReads);
      final RelDataType row = new RelRecordType(fields);
      final SqlNameMatcher matcher = SqlNameMatchers.withCaseSensitive(caseSensitive);
      final String prefix = caseSensitive ? "c" : "C";
      nameReads.set(0);
      assertSame(fields.get(0), row.getField(prefix + "0", caseSensitive, false));
      assertEquals(width, nameReads.get(), "Only the requested index should be built");
      for (int i = 0; i < width; i++) {
        assertSame(fields.get(i), row.getField(prefix + i, caseSensitive, false));
        assertEquals(fields.subList(i, i + 1), matcher.fields(row, prefix + i));
        assertEquals(1, matcher.fields(row, prefix + i).size());
        assertTrue(row.getFields("missing" + i, caseSensitive).isEmpty());
        assertEquals(0, matcher.fields(row, "missing" + i).size());
      }
      assertEquals(width, nameReads.get(), "Lookups should reuse the index");
      assertNull(row.getField("missing", caseSensitive, false));
      // A missing single-field lookup inspects the last field for _extra.
      assertEquals(width + 1, nameReads.get());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testConcurrentIndexInitialization(boolean caseSensitive) throws Exception {
    final AtomicInteger nameReads = new AtomicInteger();
    final List<RelDataTypeField> fields = countingFields(64, nameReads);
    final RelDataType row = new RelRecordType(fields);
    final CountDownLatch start = new CountDownLatch(1);
    final ExecutorService executor = Executors.newFixedThreadPool(4);
    nameReads.set(0);
    try {
      final List<Future<List<RelDataTypeField>>> results = new ArrayList<>();
      final Callable<List<RelDataTypeField>> lookup = () -> {
        start.await();
        return row.getFields(caseSensitive ? "c0" : "C0", caseSensitive);
      };
      for (int i = 0; i < 4; i++) {
        results.add(executor.submit(lookup));
      }
      start.countDown();
      for (Future<List<RelDataTypeField>> result : results) {
        assertEquals(fields.subList(0, 1), result.get());
      }
      assertEquals(fields.size(), nameReads.get(), "Concurrent lookups should build one index");
    } finally {
      executor.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testNestedExtraAndDynamicFields(boolean caseSensitive) {
    for (int width : new int[] {20, 21}) {
      final List<RelDataTypeField> fields = new ArrayList<>();
      final RelDataType nested = factory.builder().add("inside", integer).build();
      fields.add(new RelDataTypeFieldImpl("nested", 0, nested));
      final RelDataTypeField star =
          new RelDataTypeFieldImpl("**", 1, factory.createSqlType(SqlTypeName.DYNAMIC_STAR));
      fields.add(star);
      padFields(fields, width);
      final RelDataType row = new RelRecordType(fields);
      final String inside = caseSensitive ? "inside" : "INSIDE";
      assertSame(nested.getFieldList().get(0), row.getField(inside, caseSensitive, true));
      assertTrue(row.getFields(inside, caseSensitive).isEmpty());
      assertSame(star, row.getField("missing", caseSensitive, false));
      assertSame(star, row.getField("", caseSensitive, false));
      assertTrue(row.getFields("missing", caseSensitive).isEmpty());
      assertTrue(row.getFields("", caseSensitive).isEmpty());
      fields.add(new RelDataTypeFieldImpl("_extra", fields.size(), integer));
      final RelDataType extra = new RelRecordType(fields);
      assertSame(nested.getFieldList().get(0), extra.getField(inside, caseSensitive, true));
      final RelDataTypeField resolved = extra.getField("missing", caseSensitive, false);
      assertNotNull(resolved);
      assertEquals("missing", resolved.getName());
      assertEquals(-1, resolved.getIndex());
      assertSame(integer, resolved.getType());
      assertTrue(extra.getFields("missing", caseSensitive).isEmpty());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testDynamicStarAndEmptyNames(boolean caseSensitive) {
    for (int width : new int[] {20, 21}) {
      final List<RelDataTypeField> fields = new ArrayList<>();
      final RelDataTypeField star =
          new RelDataTypeFieldImpl("**", 0, factory.createSqlType(SqlTypeName.DYNAMIC_STAR));
      final RelDataTypeField empty = new RelDataTypeFieldImpl("", 1, integer);
      fields.add(star);
      fields.add(empty);
      padFields(fields, width);
      final RelDataType row = new RelRecordType(fields);
      assertSame(empty, row.getField("", caseSensitive, false));
      assertEquals(Arrays.asList(empty), row.getFields("", caseSensitive));
      assertSame(star, row.getField("missing", caseSensitive, false));
      final List<RelDataTypeField> withoutStar = new ArrayList<>();
      withoutStar.add(new RelDataTypeFieldImpl("", 0, integer));
      padFields(withoutStar, width);
      assertNull(new RelRecordType(withoutStar).getField("missing", caseSensitive, false));
    }
  }

  @Test void testMutableFields() {
    final DynamicRecordTypeImpl row = new DynamicRecordTypeImpl(factory);
    final SqlNameMatcher matcher = SqlNameMatchers.withCaseSensitive(false);
    for (int i = 0; i < 32; i++) {
      row.getField("c" + i, false, false);
    }
    assertTrue(matcher.fields(row, "new_column").isEmpty());
    final RelDataTypeField added = row.getField("new_column", false, false);
    assertEquals(Arrays.asList(added), matcher.fields(row, "NEW_COLUMN"));
  }

  @Test void testInterfaceDefault() {
    final RelDataType original = factory.builder().add("c", integer).build();
    final RelDataType alias = factory.builder().add("alias", integer).build();
    final AtomicInteger calls = new AtomicInteger();
    final RelDataType row = new SingleColumnAliasRelDataType(original, alias) {
      @Override public List<RelDataTypeField> getFields(String name, boolean caseSensitive) {
        calls.incrementAndGet();
        return super.getFields(name, caseSensitive);
      }
    };
    assertEquals(original.getFieldList(),
        SqlNameMatchers.withCaseSensitive(false).fields(row, "C"));
    assertEquals(1, calls.get(), "Matchers should dispatch through the RelDataType interface");
    assertTrue(row.getFields("alias", false).isEmpty());
    assertSame(alias.getFieldList().get(0), row.getField("alias", false, false));
  }

  private void padFields(List<RelDataTypeField> fields, int width) {
    while (fields.size() < width) {
      fields.add(new RelDataTypeFieldImpl("c" + fields.size(), fields.size(), integer));
    }
  }

  private List<RelDataTypeField> countingFields(int width, AtomicInteger nameReads) {
    final List<RelDataTypeField> fields = new ArrayList<>();
    for (int i = 0; i < width; i++) {
      fields.add(new RelDataTypeFieldImpl("c" + i, i, integer) {
        @Override public String getName() {
          nameReads.incrementAndGet();
          return super.getName();
        }
      });
    }
    return fields;
  }
}
