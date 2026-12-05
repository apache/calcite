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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** Tests Unicode field-name matching against the running JDK. */
class RelRecordTypeCaseInsensitiveLookupTest {
  private final RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
  private final RelDataType integer = factory.createSqlType(SqlTypeName.INTEGER);

  @Test void testUnicodeCaseMatching() {
    final String[] specialNames = {"I", "i", "İ", "ı", "Σ", "σ", "ς", "ß", "ẞ", "SS",
        "K", "K", "𐐀", "𐐨", "𐐀x", "𐐨X", "", "\uD800", "\uDC00",
        "\uD800A", "\uD800a", "\uDC00I", "\uDC00i", "an", "c0"};
    final List<String> names = new ArrayList<>(Arrays.asList(specialNames));
    for (int variant = 0; variant < 256; variant++) {
      final StringBuilder name = new StringBuilder();
      for (int bit = 0; bit < 8; bit++) {
        name.appendCodePoint((variant & (1 << bit)) == 0 ? 0x10400 : 0x10428);
      }
      names.add(name.toString());
    }
    final List<RelDataTypeField> fields = new ArrayList<>();
    for (String name : names) {
      fields.add(new RelDataTypeFieldImpl(name, fields.size(), integer));
    }
    final RelDataType row = new RelRecordType(fields);
    for (boolean caseSensitive : new boolean[] {true, false}) {
      for (String query : names) {
        final List<RelDataTypeField> expected = scan(fields, query, caseSensitive);
        assertEquals(expected, row.getFields(query, caseSensitive), query);
        assertSame(expected.get(0), row.getField(query, caseSensitive, false), query);
      }
    }
  }

  @Test void testAllUnicodeCaseMappings() {
    for (int codePoint = 0; codePoint <= Character.MAX_CODE_POINT; codePoint++) {
      final int lower = Character.toLowerCase(codePoint);
      final int upper = Character.toUpperCase(codePoint);
      if (lower == codePoint && upper == codePoint) {
        continue;
      }
      final String original = String.valueOf(Character.toChars(codePoint));
      final String lowerName = String.valueOf(Character.toChars(lower));
      final String upperName = String.valueOf(Character.toChars(upper));
      final List<String> names = Arrays.asList(original, lowerName, upperName);
      final List<RelDataTypeField> fields = new ArrayList<>();
      for (String name : names) {
        fields.add(new RelDataTypeFieldImpl(name, fields.size(), integer));
      }
      while (fields.size() < 21) {
        fields.add(new RelDataTypeFieldImpl("padding" + fields.size(), fields.size(), integer));
      }
      final RelDataType row = new RelRecordType(fields);
      for (String query : names) {
        assertEquals(scan(fields, query, false), row.getFields(query, false),
            () -> "Unicode field matching differs for " + original);
      }
    }
  }

  private static List<RelDataTypeField> scan(List<RelDataTypeField> fields,
      String query, boolean caseSensitive) {
    final List<RelDataTypeField> matches = new ArrayList<>();
    for (RelDataTypeField field : fields) {
      if (caseSensitive ? field.getName().equals(query)
          : field.getName().equalsIgnoreCase(query)) {
        matches.add(field);
      }
    }
    return matches;
  }
}
