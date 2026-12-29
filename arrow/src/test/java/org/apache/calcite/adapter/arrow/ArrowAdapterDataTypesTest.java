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
package org.apache.calcite.adapter.arrow;

import org.apache.calcite.test.CalciteAssert;
import org.apache.calcite.util.Sources;

import com.google.common.collect.ImmutableMap;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Test cases for Arrow adapter data types.
 */
@Tag("modelClassLoading")
public class ArrowAdapterDataTypesTest {

  private static Map<String, String> arrow;
  private static File arrowDataDirectory;

  @BeforeAll
  static void initializeArrowState(@TempDir Path sharedTempDir)
      throws IOException, SQLException {
    URL modelUrl =
        requireNonNull(
            ArrowAdapterTest.class.getResource("/arrow-model.json"), "url");
    Path sourceModelFilePath = Sources.of(modelUrl).file().toPath();
    Path modelFileTarget = sharedTempDir.resolve("arrow-model.json");
    Files.copy(sourceModelFilePath, modelFileTarget);

    Path arrowFilesDirectory = sharedTempDir.resolve("arrow");
    Files.createDirectory(arrowFilesDirectory);
    arrowDataDirectory = arrowFilesDirectory.toFile();

    File dataLocationFile = arrowFilesDirectory.resolve("arrowdatatype.arrow").toFile();
    ArrowDataTest arrowDataGenerator = new ArrowDataTest();
    arrowDataGenerator.writeArrowDataType(dataLocationFile);

    File listDataLocationFile = arrowFilesDirectory.resolve("arrowlist.arrow").toFile();
    ArrowDataTest arrowListDataGenerator = new ArrowDataTest();
    arrowListDataGenerator.writeArrowListData(listDataLocationFile);

    File binaryDataLocationFile = arrowFilesDirectory.resolve("arrowbinary.arrow").toFile();
    ArrowDataTest arrowBinaryDataGenerator = new ArrowDataTest();
    arrowBinaryDataGenerator.writeArrowBinaryData(binaryDataLocationFile);

    arrow = ImmutableMap.of("model", modelFileTarget.toAbsolutePath().toString());
  }

  @Test void testListProject() {
    String sql = "select \"intListField\" from arrowlist";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowTableScan(table=[[ARROW, ARROWLIST]], fields=[[0]])\n\n";
    String result = "intListField=[0, 1]\n"
        + "intListField=null\n"
        + "intListField=[2, null]\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .returns(result)
        .explainContains(plan);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7541">[CALCITE-7541]
   * Support Binary Arrow types in Arrow adapter</a>. */
  @Test void testBinaryProject() {
    String sql = "select \"binaryField\", \"largeBinaryField\", \"fixedSizeBinaryField\" "
        + "from arrowbinary";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowTableScan(table=[[ARROW, ARROWBINARY]], fields=[[0, 1, 2]])\n\n";
    String result = "binaryField=0001; largeBinaryField=0a0b; fixedSizeBinaryField=141516\n"
        + "binaryField=null; largeBinaryField=null; fixedSizeBinaryField=null\n"
        + "binaryField=020304; largeBinaryField=0c0d0e; fixedSizeBinaryField=171819\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testTinyIntProject() {
    String sql = "select \"tinyIntField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(tinyIntField=[$0])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "tinyIntField=0\ntinyIntField=1\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testSmallIntProject() {
    String sql = "select \"smallIntField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(smallIntField=[$1])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "smallIntField=0\nsmallIntField=1\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testIntProject() {
    String sql = "select \"intField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(intField=[$2])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "intField=0\nintField=1\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testLongProject() {
    String sql = "select \"longField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(longField=[$5])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "longField=0\nlongField=1\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testFloatProject() {
    String sql = "select \"floatField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(floatField=[$4])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "floatField=0.0\nfloatField=1.0\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testDoubleProject() {
    String sql = "select \"doubleField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(doubleField=[$6])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "doubleField=0.0\ndoubleField=1.0\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testDecimalProject() {
    String sql = "select \"decimalField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(decimalField=[$8])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "decimalField=0.00\ndecimalField=1.00\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testDateProject() {
    String sql = "select \"dateField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(dateField=[$9])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "dateField=1970-01-01\n"
        + "dateField=1970-01-02\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testBooleanProject() {
    String sql = "select \"booleanField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(booleanField=[$7])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "booleanField=null\nbooleanField=true\nbooleanField=false\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(3)
        .returns(result)
        .explainContains(plan);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6690">[CALCITE-6690]
   * Arrow adapter support DECIMAL with precision and scale</a>. */
  @Test void testDecimalProject2() {
    String sql = "select \"decimalField2\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(decimalField2=[$10])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "decimalField2=20.000\ndecimalField2=21.000\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testTimeProject() {
    String sql = "select \"timeField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(timeField=[$11])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "timeField=00:00:00\n"
        + "timeField=00:00:01\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testTimestampSecProject() {
    String sql = "select \"timestampSecField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(timestampSecField=[$12])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "timestampSecField=2024-01-01 00:00:00\n"
        + "timestampSecField=2024-01-02 00:00:00\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  @Test void testTimestampMilliProject() {
    String sql = "select \"timestampMilliField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(timestampMilliField=[$13])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "timestampMilliField=2024-01-01 00:00:00.000\n"
        + "timestampMilliField=2024-01-02 00:00:00.000\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6646">[CALCITE-6646]
   * Support timestamp data type in Arrow adapter</a>.
   *
   * <p>The source data is {@code 2024-01-01 00:00:00.123456} in microseconds.
   * The Enumerable runtime only supports millisecond precision, so the result
   * is truncated to {@code 2024-01-01 00:00:00.123}. */
  @Test void testTimestampMicroProject() {
    String sql = "select \"timestampMicroField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(timestampMicroField=[$14])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "timestampMicroField=2024-01-01 00:00:00.123\n"
        + "timestampMicroField=2024-01-02 00:00:00.123\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6646">[CALCITE-6646]
   * Arrow adapter should support Timestamp data type</a>.
   *
   * <p>The source data is {@code 2024-01-01 00:00:00.123456789} in nanoseconds.
   * The Enumerable runtime only supports millisecond precision, so the result
   * is truncated to {@code 2024-01-01 00:00:00.123}. */
  @Test void testTimestampNanoProject() {
    String sql = "select \"timestampNanoField\" from arrowdatatype";
    String plan = "PLAN=ArrowToEnumerableConverter\n"
        + "  ArrowProject(timestampNanoField=[$15])\n"
        + "    ArrowTableScan(table=[[ARROW, ARROWDATATYPE]], fields=[[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]])\n\n";
    String result = "timestampNanoField=2024-01-01 00:00:00.123\n"
        + "timestampNanoField=2024-01-02 00:00:00.123\n";
    CalciteAssert.that()
        .with(arrow)
        .query(sql)
        .limit(2)
        .returns(result)
        .explainContains(plan);
  }
}
