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

import org.apache.calcite.config.CalciteSystemProperty;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSpatialTypeOperatorTable;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.CoreMatchers.hasItems;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Spatial operator table and {@code fun=spatial} connections work with the
 * default empty {@code calcite.model.classes.allowed} allowlist.
 *
 * <p>Kept out of {@link JdbcTest} because {@code integTest*} tasks run
 * {@link JdbcTest} with a non-empty allowlist for JDBC drivers.
 */
class SpatialFunctionsDefaultAllowlistTest {

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8101">[CALCITE-8101]
   * Every query fails with SecurityException when the connect string contains
   * fun=spatial</a>. */
  @Test void testFunSpatialWithDefaultAllowlist() throws SQLException {
    assertThat(CalciteSystemProperty.MODEL_CLASSES_ALLOWED.value(), is(""));
    final String sql = "SELECT NVL(\n"
        + "  ST_Is3D(ST_PointFromText('POINT(-71.064544 42.28787)')), TRUE)";
    try (Connection connection =
             DriverManager.getConnection("jdbc:calcite:fun=spatial,oracle");
         Statement statement = connection.createStatement();
         ResultSet result = statement.executeQuery(sql)) {
      assertTrue(result.next());
      assertThat(result.getBoolean(1), is(false));
    }
  }

  /** Verifies that {@code SqlSpatialTypeFunctions} table functions execute
   * through {@code fun=spatial} under the default empty model allowlist. */
  @Test void testFunSpatialTableFunctionsWithDefaultAllowlist() throws SQLException {
    assertThat(CalciteSystemProperty.MODEL_CLASSES_ALLOWED.value(), is(""));
    try (Connection connection =
             DriverManager.getConnection("jdbc:calcite:fun=spatial");
         Statement statement = connection.createStatement()) {
      try (ResultSet result =
               statement.executeQuery(
                   "SELECT COUNT(*) FROM TABLE("
                       + "ST_MakeGrid(ST_GeomFromText('POINT(13 22)'), 10.0, 5.0))")) {
        assertTrue(result.next());
        assertThat(result.getInt(1), is(1));
      }
      try (ResultSet result =
               statement.executeQuery(
                   "SELECT COUNT(*) FROM TABLE("
                       + "ST_Explode(ST_GeomFromText('MULTIPOINT((1 1), (2 2))')))")) {
        assertTrue(result.next());
        assertThat(result.getInt(1), is(2));
      }
    }
  }

  @Test void testSpatialTypeOperatorTableRegistersSpatialFunctions() {
    assertThat(CalciteSystemProperty.MODEL_CLASSES_ALLOWED.value(), is(""));
    final Set<String> names =
        new SqlSpatialTypeOperatorTable().getOperatorList().stream()
            .map(SqlOperator::getName)
            .collect(Collectors.toSet());
    assertThat(names, hasItems("ST_POINTFROMTEXT", "ST_IS3D", "ST_MAKEGRID", "ST_EXPLODE"));
  }
}
