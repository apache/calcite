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
package org.apache.calcite.adapter.jdbc;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.materialize.Lattice;
import org.apache.calcite.schema.Schema.TableType;
import org.apache.calcite.schema.impl.StarTable;
import org.apache.calcite.sql.dialect.AnsiSqlDialect;

import org.hsqldb.jdbc.JDBCDataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.Statement;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/** Tests JDBC table equality and its use in star-table column offsets. */
class JdbcTableTest {
  private final JDBCDataSource dataSource = new JDBCDataSource();
  private final JdbcSchema schema = newSchema();

  @ParameterizedTest
  @CsvSource({"CAT, PUBLIC", "CAT,", ", PUBLIC", ","})
  void testMatchingTableMetadataComparesEqual(@Nullable String catalog,
      @Nullable String databaseSchema) {
    JdbcTable table = new JdbcTable(schema, catalog, databaseSchema, "T", TableType.TABLE);
    JdbcTable fresh = new JdbcTable(schema, catalog, databaseSchema, "T", TableType.TABLE);

    assertAll(
        () -> assertThat(table, is(fresh)),
        () -> assertThat(fresh, is(table)),
        () -> assertThat(fresh.hashCode(), is(table.hashCode())));
  }

  @ParameterizedTest
  @CsvSource(useHeadersInDisplayName = true, value = {
      "CATALOG, SCHEMA, NAME, TYPE",
      "OTHER_CAT, PUBLIC, T, TABLE",
      ", PUBLIC, T, TABLE",
      "CAT, OTHER_SCHEMA, T, TABLE",
      "CAT, , T, TABLE",
      "CAT, PUBLIC, OTHER_T, TABLE",
      "CAT, PUBLIC, T, VIEW"})
  void testDifferentTableMetadataComparesUnequal(@Nullable String catalog,
      @Nullable String databaseSchema, String name, TableType type) {
    JdbcTable table = new JdbcTable(schema, "CAT", "PUBLIC", "T", TableType.TABLE);
    JdbcTable other = new JdbcTable(schema, catalog, databaseSchema, name, type);

    assertThat(other, is(not(table)));
  }

  @Test void testSameTableInDifferentJdbcSchemasComparesUnequal() {
    JdbcTable table = new JdbcTable(schema, "CAT", "PUBLIC", "T", TableType.TABLE);
    JdbcTable other = new JdbcTable(newSchema(), "CAT", "PUBLIC", "T", TableType.TABLE);

    assertThat(other, is(not(table)));
  }

  @Test void testTableEqualsItself() {
    JdbcTable table = new JdbcTable(schema, "CAT", "PUBLIC", "T", TableType.TABLE);

    assertThat(table.equals(table), is(true));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = "T")
  void testTableDoesNotEqualNullOrAnotherType(@Nullable Object other) {
    JdbcTable table = new JdbcTable(schema, "CAT", "PUBLIC", "T", TableType.TABLE);

    assertThat(table.equals(other), is(false));
  }

  @Test void testStarTableFindsDimensionColumnOffsetForEqualTable() throws Exception {
    dataSource.setUrl("jdbc:hsqldb:mem:jdbc_table_star_test;shutdown=true");
    dataSource.setUser("SA");
    try (Connection connection = dataSource.getConnection();
         Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE FACT (ID INTEGER, AMOUNT INTEGER)");
      statement.execute("CREATE TABLE DIMENSION (ID INTEGER, LABEL VARCHAR(20))");

      CalciteSchema root = CalciteSchema.createRootSchema(false);
      JdbcSchema jdbcSchema = JdbcSchema.create(root.plus(), "JDBC", dataSource, null, "PUBLIC");
      root.add("JDBC", jdbcSchema);
      String sql = "SELECT 1 FROM \"JDBC\".\"FACT\" JOIN \"JDBC\".\"DIMENSION\" USING (\"ID\")";
      StarTable star = Lattice.create(root, sql, false).createStarTable();
      star.getRowType(new JavaTypeFactoryImpl());
      String catalog = ((JdbcTable) star.tables.get(1)).jdbcCatalogName;
      JdbcTable fresh =
          new JdbcTable(jdbcSchema, catalog, "PUBLIC", "DIMENSION", TableType.TABLE);

      assertThat(star.columnOffset(fresh), is(2));
    }
  }

  private JdbcSchema newSchema() {
    return new JdbcSchema(dataSource, AnsiSqlDialect.DEFAULT,
        JdbcConvention.of(AnsiSqlDialect.DEFAULT, Expressions.constant(null), "JDBC"),
        null, null);
  }
}
