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
package org.apache.calcite.rel.externalize;

import org.apache.calcite.adapter.java.ReflectiveSchema;
import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.jdbc.JavaCollation;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.hint.HintPredicates;
import org.apache.calcite.rel.hint.HintStrategyTable;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCollation;
import org.apache.calcite.sql.SqlExplainFormat;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.fun.SqlLibrary;
import org.apache.calcite.sql.fun.SqlLibraryOperatorTableFactory;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.test.DiffRepository;
import org.apache.calcite.test.schemata.hr.HrSchema;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelConversionException;
import org.apache.calcite.tools.ValidationException;
import org.apache.calcite.util.JsonBuilder;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.text.Collator;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests for @{@link RelJson}.
 */
public class RelJsonTest {

  private static final DiffRepository REPO =  DiffRepository.lookup(RelJsonTest.class);

  @Test void testToJsonWithStructRelDatatypeField() {
    RelDataTypeFactory typeFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    RelDataType type = typeFactory.builder()
        .add("street", SqlTypeName.VARCHAR, 50)
        .add("number", SqlTypeName.INTEGER)
        .add("building", SqlTypeName.VARCHAR, 20).nullable(true)
        .build();
    RelDataTypeField address =
        new RelDataTypeFieldImpl("address", 0, type);

    JsonBuilder builder = new JsonBuilder();
    Object jsonObj = RelJson.create().withJsonBuilder(builder).toJson(address);
    REPO.assertEquals("content", "${content}", builder.toJsonString(jsonObj));
  }

  @Test void testGeographyTypeMetadataRoundTrip() throws IOException {
    final RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    final RelDataType geography = factory.createSqlType(SqlTypeName.GEOGRAPHY);
    final RelDataType nullable = factory.createTypeWithNullability(geography, true);
    final RelDataType map =
        factory.createMapType(factory.createSqlType(SqlTypeName.INTEGER), nullable);
    final RelDataType row = factory.enforceTypeWithNullability(factory.builder()
        .add("g", geography)
        .add("a", factory.createArrayType(geography, -1))
        .add("m", map)
        .add("s", factory.createMultisetType(nullable, -1))
        .build(), true);
    final JsonBuilder builder = new JsonBuilder();
    final RelJson relJson = RelJson.create().withJsonBuilder(builder);
    final ObjectMapper mapper = new ObjectMapper();
    final RelDataTypeFactory readFactory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    for (RelDataType type : Arrays.asList(geography, nullable, row)) {
      final String json = builder.toJsonString(relJson.toJson((Object) type));
      assertThat(json, containsString("\"GEOGRAPHY\""));
      assertThat(relJson.toType(readFactory, mapper.readValue(json, Object.class)), is(type));
    }
  }

  @Test void testNullableOrdinaryRowMetadataRoundTrip() throws IOException {
    final RelDataTypeFactory factory = new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT);
    final RelDataType fields = factory.builder().add("I", SqlTypeName.INTEGER)
        .add("S", SqlTypeName.VARCHAR, 20).nullable(true).build();
    final RelDataType row = factory.enforceTypeWithNullability(fields, true);
    final JsonBuilder builder = new JsonBuilder();
    final RelJson json = RelJson.create().withJsonBuilder(builder);
    final String text = builder.toJsonString(json.toJson((Object) row));
    final RelDataType copy = RelJsonReader.readType(factory, text);
    assertThat(copy, is(row));
    assertThat(copy.isNullable(), is(true));
    assertThat(copy.getFieldList().get(0).getType().isNullable(), is(false));
    assertThat(copy.getFieldList().get(1).getType().isNullable(), is(true));
  }

  @Test void testGeographyPlanRoundTrip() {
    Frameworks.withPlanner((cluster, relOptSchema, rootSchema) -> {
      final SchemaPlus schema = rootSchema.add("geo", new AbstractSchema());
      schema.add("places", new AbstractTable() {
        @Override public RelDataType getRowType(RelDataTypeFactory factory) {
          final RelDataType geography = factory.createSqlType(SqlTypeName.GEOGRAPHY);
          return factory.builder().add("N", geography).add("G", geography).nullable(true)
              .add("A", factory.createArrayType(geography, -1)).nullable(true).build();
        }
      });
      final RelBuilder builder =
          RelBuilder.create(Frameworks.newConfigBuilder().defaultSchema(schema).build());
      builder.scan("places");
      final RelDataType geography =
          builder.getTypeFactory().createSqlType(SqlTypeName.GEOGRAPHY);
      final RexNode typedNull = builder.getRexBuilder().makeNullLiteral(geography);
      final Project original =
          (Project) builder.project(builder.field("N"), builder.field("G"), builder.field("A"),
              typedNull).build();
      final RelJsonWriter writer = new RelJsonWriter();
      original.explain(writer);
      try {
        final RelJsonReader reader =
            new RelJsonReader(original.getCluster(),
                ((TableScan) original.getInput()).getTable().getRelOptSchema(), schema);
        final Project restored = (Project) reader.read(writer.asString());
        assertTrue(restored.getInput() instanceof TableScan);
        assertThat(restored.getRowType(), is(original.getRowType()));
        assertThat(restored.getInput().getRowType(), is(original.getInput().getRowType()));
        for (int i = 0; i < original.getProjects().size(); i++) {
          assertThat(restored.getProjects().get(i).getType(),
              is(original.getProjects().get(i).getType()));
        }
        assertTrue(((RexLiteral) restored.getProjects().get(3)).isNull());
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
      return null;
    });
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7113">[CALCITE-7113]
   * RelJson cannot serialize RexLambda</a>. */
  @Test void testLambda() throws SqlParseException, ValidationException, RelConversionException {
    final String query = "SELECT \"EXISTS\"(ARRAY[1], x -> x > 2)";
    SqlOperatorTable opTab = SqlLibraryOperatorTableFactory.INSTANCE
        .getOperatorTable(EnumSet.of(SqlLibrary.STANDARD, SqlLibrary.SPARK));
    final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
    final FrameworkConfig config = Frameworks.newConfigBuilder()
        .parserConfig(SqlParser.Config.DEFAULT)
        .operatorTable(opTab)
        .defaultSchema(rootSchema)
        .build();
    Planner planner = Frameworks.getPlanner(config);
    SqlNode n = planner.parse(query);
    n = planner.validate(n);
    RelNode root = planner.rel(n).project();
    String plan =
        RelOptUtil.dumpPlan("-- Plan", root,
            SqlExplainFormat.JSON, SqlExplainLevel.DIGEST_ATTRIBUTES);
    assertThat(
        plan, containsString("{\n"
        + "              \"op\": \"lambda\",\n"
        + "              \"parameters\": [\n"
        + "                {\n"
        + "                  \"index\": 0,\n"
        + "                  \"name\": \"X\",\n"
        + "                  \"type\": {\n"
        + "                    \"type\": \"INTEGER\",\n"
        + "                    \"nullable\": false\n"
        + "                  }\n"
        + "                }\n"
        + "              ],\n"
        + "              \"expression\": {\n"
        + "                \"pos\": {\n"
        + "                  \"line\": 1,\n"
        + "                  \"column\": 32,\n"
        + "                  \"end_line\": 1,\n"
        + "                  \"end_column\": 36\n"
        + "                },\n"
        + "                \"op\": {\n"
        + "                  \"name\": \">\",\n"
        + "                  \"kind\": \"GREATER_THAN\",\n"
        + "                  \"syntax\": \"BINARY\"\n"
        + "                },\n"
        + "                \"operands\": [\n"
        + "                  {\n"
        + "                    \"index\": 0,\n"
        + "                    \"name\": \"X\",\n"
        + "                    \"type\": {\n"
        + "                      \"type\": \"INTEGER\",\n"
        + "                      \"nullable\": false\n"
        + "                    }\n"
        + "                  },\n"
        + "                  {\n"
        + "                    \"literal\": 2,\n"
        + "                    \"type\": {\n"
        + "                      \"type\": \"INTEGER\",\n"
        + "                      \"nullable\": false\n"
        + "                    }\n"
        + "                  }\n"
        + "                ]\n"
        + "              }\n"
        + "            }"));
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7251">[CALCITE-7251]
   * SEARCH and WINDOW operations should carry source position information</a>. */
  @Test void testSearchPosition()
      throws SqlParseException, ValidationException, RelConversionException {
    final String query = "SELECT val IN (1, 2, 3, 4)\n"
        + "FROM (\n"
        + "  VALUES (10), (30), (20), (40)\n"
        + ") AS t(val)";
    SqlOperatorTable opTab = SqlLibraryOperatorTableFactory.INSTANCE
        .getOperatorTable(EnumSet.of(SqlLibrary.STANDARD, SqlLibrary.SPARK));
    final SchemaPlus rootSchema = Frameworks.createRootSchema(true);
    final FrameworkConfig config = Frameworks.newConfigBuilder()
        .parserConfig(SqlParser.Config.DEFAULT)
        .operatorTable(opTab)
        .defaultSchema(rootSchema)
        .build();
    Planner planner = Frameworks.getPlanner(config);
    SqlNode n = planner.parse(query);
    n = planner.validate(n);
    RelNode root = planner.rel(n).project();
    String plan =
        RelOptUtil.dumpPlan("-- Plan", root,
            SqlExplainFormat.JSON, SqlExplainLevel.DIGEST_ATTRIBUTES);
    assertThat(
        plan, containsString("\"exprs\": [\n"
            + "        {\n"
            + "          \"pos\": {\n"
            + "            \"line\": 1,\n"
            + "            \"column\": 8,\n"
            + "            \"end_line\": 1,\n"
            + "            \"end_column\": 25\n"
            + "          },\n"
            + "          \"op\": {\n"
            + "            \"name\": \"SEARCH\",\n"
            + "            \"kind\": \"SEARCH\",\n"
            + "            \"syntax\": \"INTERNAL\"\n"
            + "          },"));
  }

  /** Test case for <a href="https://issues.apache.org/jira/browse/CALCITE-7743">[CALCITE-7743]
   * RelJson cannot emit hints</a>. */
  @Test void testHint() {
    final String sql = "select *\n"
        + "from \"emps\" /*+ index(name) */";
    final String plan =
        Frameworks.withPlanner((cluster, relOptSchema, rootSchema) -> {
          final SchemaPlus schema =
              rootSchema.add("hr", new ReflectiveSchema(new HrSchema()));
          final FrameworkConfig config = Frameworks.newConfigBuilder()
              .parserConfig(SqlParser.Config.DEFAULT)
              .defaultSchema(schema)
              .sqlToRelConverterConfig(SqlToRelConverter.config()
                  .withHintStrategyTable(HintStrategyTable.builder()
                      .hintStrategy("index", HintPredicates.TABLE_SCAN)
                      .build()))
              .build();
          try {
            final Planner planner = Frameworks.getPlanner(config);
            final SqlNode n = planner.validate(planner.parse(sql));
            final RelNode root = planner.rel(n).project();
            final String json =
                RelOptUtil.dumpPlan("", root,
                    SqlExplainFormat.JSON, SqlExplainLevel.DIGEST_ATTRIBUTES);

            // Reads the plan back and verifies that the hints survive.
            final RelJsonReader reader =
                new RelJsonReader(cluster, relOptSchema, schema);
            final RelNode root2 = reader.read(json);
            final List<RelHint> expectedHints = tableScan(root).getHints();
            assertThat(tableScan(root2).getHints(), is(expectedHints));
            return json;
          } catch (SqlParseException | ValidationException
              | RelConversionException | IOException e) {
            throw new RuntimeException(e);
          }
        });
    assertThat(plan, containsString("\"name\": \"INDEX\""));
    assertThat(plan, containsString("\"options\": ["));
    assertThat(plan, containsString("\"NAME\""));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8079">[CALCITE-8079]
   * RexBuilder.makeLiteral throws for an empty ARRAY, MAP or MULTISET</a>.
   * The type cannot always be derived from the operands when the collection is
   * read back: there may be none, or the derived type may be different. */
  @Test void testCollectionType() {
    Frameworks.withPlanner((cluster, relOptSchema, rootSchema) -> {
      final RexBuilder rexBuilder = cluster.getRexBuilder();
      final RelDataTypeFactory typeFactory = cluster.getTypeFactory();
      final RelDataType intType =
          typeFactory.createSqlType(SqlTypeName.INTEGER);
      final RelDataType varcharType =
          typeFactory.createTypeWithNullability(
              typeFactory.createSqlType(SqlTypeName.VARCHAR, 20), true);
      final RelDataType arrayType =
          typeFactory.createArrayType(varcharType, -1);
      final RelDataType nullableIntType =
          typeFactory.createTypeWithNullability(intType, true);
      final RexNode one = rexBuilder.makeExactLiteral(BigDecimal.ONE);
      for (RexNode node
          : ImmutableList.of(
              rexBuilder.makeLiteral(ImmutableList.of(), arrayType, true),
              rexBuilder.makeLiteral(ImmutableMap.of(),
                  typeFactory.createMapType(intType, arrayType), true),
              rexBuilder.makeLiteral(ImmutableList.of(),
                  typeFactory.createMultisetType(arrayType, -1), true),
              // The derived types have NOT NULL elements
              rexBuilder.makeCall(
                  typeFactory.createArrayType(nullableIntType, -1),
                  SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
                  ImmutableList.of(one)),
              rexBuilder.makeCall(
                  typeFactory.createMapType(intType, nullableIntType),
                  SqlStdOperatorTable.MAP_VALUE_CONSTRUCTOR,
                  ImmutableList.of(one, one)),
              rexBuilder.makeCall(
                  typeFactory.createMultisetType(nullableIntType, -1),
                  SqlStdOperatorTable.MULTISET_VALUE,
                  ImmutableList.of(one)))) {
        final JsonBuilder jsonBuilder = new JsonBuilder();
        final RelJson relJson = RelJson.create().withJsonBuilder(jsonBuilder);
        final String json = jsonBuilder.toJsonString(relJson.toJson(node));
        try {
          assertThat(json, RelJsonReader.readRex(cluster, json), is(node));
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return null;
    });
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8079">[CALCITE-8079]
   * RexBuilder.makeLiteral throws for an empty ARRAY, MAP or MULTISET</a>.
   * Previous versions did not write the type of a collection. If it is missing,
   * it is derived from the operands. */
  @Test void testCollectionWithoutType() {
    final String operand = "{\n"
        + "      \"literal\": 1,\n"
        + "      \"type\": {\n"
        + "        \"type\": \"INTEGER\",\n"
        + "        \"nullable\": false\n"
        + "      }\n"
        + "    }";
    Frameworks.withPlanner((cluster, relOptSchema, rootSchema) -> {
      final RexBuilder rexBuilder = cluster.getRexBuilder();
      final RexNode one = rexBuilder.makeExactLiteral(BigDecimal.ONE);
      for (SqlOperator op
          : ImmutableList.of(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR,
              SqlStdOperatorTable.MAP_VALUE_CONSTRUCTOR,
              SqlStdOperatorTable.MULTISET_VALUE)) {
        final String json = "{\n"
            + "  \"op\": {\n"
            + "    \"name\": \"" + op.getName() + "\",\n"
            + "    \"kind\": \"" + op.getKind() + "\",\n"
            + "    \"syntax\": \"SPECIAL\"\n"
            + "  },\n"
            + "  \"operands\": [\n"
            + "    " + operand + ",\n"
            + "    " + operand + "\n"
            + "  ]\n"
            + "}";
        try {
          assertThat(json, RelJsonReader.readRex(cluster, json),
              is(rexBuilder.makeCall(op, one, one)));
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return null;
    });
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8099">[CALCITE-8099]
   * RelJson does not serialize interval precision, charset and collation of
   * types</a>. */
  @Test void testIntervalType() throws IOException {
    final RelDataTypeFactory typeFactory = new UncachedTypeFactory();
    final int unspecified = RelDataType.PRECISION_NOT_SPECIFIED;
    final TimeUnit[][] units = {
        {TimeUnit.YEAR, null}, {TimeUnit.YEAR, TimeUnit.MONTH},
        {TimeUnit.MONTH, null}, {TimeUnit.QUARTER, null},
        {TimeUnit.WEEK, null}, {TimeUnit.DAY, null},
        {TimeUnit.DAY, TimeUnit.HOUR}, {TimeUnit.DAY, TimeUnit.MINUTE},
        {TimeUnit.DAY, TimeUnit.SECOND}, {TimeUnit.HOUR, null},
        {TimeUnit.HOUR, TimeUnit.MINUTE}, {TimeUnit.HOUR, TimeUnit.SECOND},
        {TimeUnit.MINUTE, null}, {TimeUnit.MINUTE, TimeUnit.SECOND},
        {TimeUnit.SECOND, null}};
    // 10 and 6 are the defaults of the type system. INTERVAL DAY(10) is not the
    // same type as INTERVAL DAY.
    final int[][] precisions = {
        {unspecified, unspecified}, {3, unspecified}, {10, unspecified},
        {unspecified, 2}, {unspecified, 6}, {3, 2}, {10, 6}};
    for (TimeUnit[] unit : units) {
      for (int[] precision : precisions) {
        final RelDataType type =
            typeFactory.createSqlIntervalType(
                new SqlIntervalQualifier(unit[0], precision[0], unit[1],
                    precision[1], SqlParserPos.ZERO));
        for (boolean nullable : new boolean[] {false, true}) {
          final RelDataType type2 =
              typeFactory.createTypeWithNullability(type, nullable);
          final RelDataType type3 = roundTrip(typeFactory, type2);
          assertThat(type3, is(type2));
          assertThat(type3.getPrecision(), is(type2.getPrecision()));
          assertThat(type3.getScale(), is(type2.getScale()));
        }
      }
    }
  }

  /** Tests the JSON of interval types. If the qualifier has no precision, the
   * JSON is the same as in previous versions, where "precision" and "scale" are
   * the defaults of the type system. */
  @Test void testIntervalTypeJson() throws IOException {
    final RelDataTypeFactory typeFactory = new UncachedTypeFactory();
    final RelDataType day =
        typeFactory.createSqlIntervalType(
            new SqlIntervalQualifier(TimeUnit.DAY, null, SqlParserPos.ZERO));
    final String dayJson = "{\n"
        + "  \"type\": \"INTERVAL_DAY\",\n"
        + "  \"nullable\": false,\n"
        + "  \"precision\": 10,\n"
        + "  \"scale\": 6\n"
        + "}";
    assertThat(toJson(day), is(dayJson));
    assertThat(RelJsonReader.readType(typeFactory, dayJson), is(day));
    // The default was 2 before 1.37
    assertThat(
        RelJsonReader.readType(typeFactory, dayJson.replace("10", "2")),
        is(day));

    final RelDataType day3 =
        typeFactory.createSqlIntervalType(
            new SqlIntervalQualifier(TimeUnit.DAY, 3, null,
                RelDataType.PRECISION_NOT_SPECIFIED, SqlParserPos.ZERO));
    assertThat(toJson(day3),
        is("{\n"
            + "  \"type\": \"INTERVAL_DAY\",\n"
            + "  \"nullable\": false,\n"
            + "  \"precision\": 3,\n"
            + "  \"scale\": 6,\n"
            + "  \"intervalQualifier\": {\n"
            + "    \"startUnit\": \"DAY\",\n"
            + "    \"startPrecision\": 3\n"
            + "  }\n"
            + "}"));

    final RelDataType year =
        typeFactory.createSqlIntervalType(
            new SqlIntervalQualifier(TimeUnit.YEAR, null, SqlParserPos.ZERO));
    assertThat(toJson(year),
        is("{\n"
            + "  \"type\": \"INTERVAL_YEAR\",\n"
            + "  \"nullable\": false\n"
            + "}"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-8099">[CALCITE-8099]
   * RelJson does not serialize interval precision, charset and collation of
   * types</a>. */
  @Test void testCharsetAndCollation() throws IOException {
    final RelDataTypeFactory typeFactory = new UncachedTypeFactory();
    final RelDataType varchar =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.VARCHAR, 20), true);

    // Nothing is written for the defaults, and JSON without charset and
    // collation, such as that of previous versions, gets the defaults
    final String json = "{\n"
        + "  \"type\": \"VARCHAR\",\n"
        + "  \"nullable\": true,\n"
        + "  \"precision\": 20\n"
        + "}";
    assertThat(toJson(varchar), is(json));
    assertThat(
        toJson(
            typeFactory.createTypeWithCharsetAndCollation(varchar,
                StandardCharsets.ISO_8859_1, SqlCollation.COERCIBLE)),
        is(json));
    final RelDataType varchar2 = RelJsonReader.readType(typeFactory, json);
    assertThat(varchar2, is(varchar));
    assertThat(varchar2.getCollation(), sameInstance(SqlCollation.IMPLICIT));

    for (Charset charset
        : ImmutableList.of(StandardCharsets.ISO_8859_1, StandardCharsets.UTF_8,
            StandardCharsets.UTF_16LE)) {
      final ImmutableList.Builder<SqlCollation> collations =
          ImmutableList.builder();
      collations.add(SqlCollation.IMPLICIT);
      for (SqlCollation.Coercibility coercibility
          : SqlCollation.Coercibility.values()) {
        collations.add(new SqlCollation("UTF-8$sv$3", coercibility));
        for (int strength
            : new int[] {Collator.PRIMARY, Collator.SECONDARY,
                Collator.TERTIARY, Collator.IDENTICAL}) {
          collations.add(
              new JavaCollation(coercibility, Locale.GERMANY, charset,
                  strength));
        }
      }
      for (SqlCollation collation : collations.build()) {
        final RelDataType type =
            typeFactory.createTypeWithCharsetAndCollation(varchar, charset,
                collation);
        final RelDataType type2 = roundTrip(typeFactory, type);
        assertThat(type2, is(type));
        assertThat(type2.getCharset(), is(charset));
        final SqlCollation collation2 = type2.getCollation();
        assertThat(collation2, is(collation));
        assertThat(collation2.getClass(), is((Object) collation.getClass()));
        assertThat(collation2.getCoercibility(),
            is(collation.getCoercibility()));
        assertThat(collation2.getCollator(), is(collation.getCollator()));
      }
    }

    final RelDataType type =
        typeFactory.createTypeWithCharsetAndCollation(varchar,
            StandardCharsets.UTF_8,
            new SqlCollation("UTF-8$sv$3",
                SqlCollation.Coercibility.EXPLICIT));
    assertThat(toJson(type),
        is("{\n"
            + "  \"type\": \"VARCHAR\",\n"
            + "  \"nullable\": true,\n"
            + "  \"precision\": 20,\n"
            + "  \"charset\": \"UTF-8\",\n"
            + "  \"collation\": {\n"
            + "    \"collationName\": \"UTF-8$sv$3\",\n"
            + "    \"coercibility\": \"EXPLICIT\"\n"
            + "  }\n"
            + "}"));
  }

  /** Tests a collation that cannot be created from its name. It is not written,
   * so that the type can still be read, with the default collation. */
  @Test void testCollationThatCannotBeRestored() throws IOException {
    final RelDataTypeFactory typeFactory = new UncachedTypeFactory();
    final RelDataType varchar = typeFactory.createSqlType(SqlTypeName.VARCHAR);
    final SqlCollation.Coercibility implicit =
        SqlCollation.Coercibility.IMPLICIT;
    for (SqlCollation collation
        : ImmutableList.of(
            new SqlCollation(implicit, Locale.ROOT, StandardCharsets.UTF_8,
                "primary"),
            new SqlCollation(implicit, Locale.forLanguageTag("zh-Hant-TW"),
                StandardCharsets.UTF_8, "primary"),
            new SqlCollation("UTF-8$sv$3", implicit) {
              @Override protected String generateCollationName(Charset charset) {
                return "custom";
              }
            })) {
      final RelDataType type =
          roundTrip(typeFactory,
              typeFactory.createTypeWithCharsetAndCollation(varchar,
                  StandardCharsets.UTF_8, collation));
      assertThat(type.getCharset(), is(StandardCharsets.UTF_8));
      assertThat(type.getCollation(), sameInstance(SqlCollation.IMPLICIT));
    }
  }

  /** Tests type factories that do not have the same default charset. */
  @Test void testDefaultCharset() throws IOException {
    final RelDataTypeFactory latin1Factory = new UncachedTypeFactory();
    final RelDataTypeFactory utf8Factory = new UncachedTypeFactory() {
      @Override public Charset getDefaultCharset() {
        return StandardCharsets.UTF_8;
      }
    };
    final RelDataType type = utf8Factory.createSqlType(SqlTypeName.VARCHAR);
    assertThat(type.getCharset(), is(StandardCharsets.UTF_8));
    assertThat(roundTrip(utf8Factory, type), is(type));
    assertThat(roundTrip(latin1Factory, type), is(type));

    // Without a charset, the type has the default of the factory that reads it
    final String json =
        "{\"type\": \"VARCHAR\", \"nullable\": false, \"precision\": -1}";
    assertThat(RelJsonReader.readType(utf8Factory, json), is(type));
    final SqlCollation collation =
        new SqlCollation("UTF-8$sv$3", SqlCollation.Coercibility.IMPLICIT);
    final RelDataType type2 =
        latin1Factory.createTypeWithCharsetAndCollation(type,
            latin1Factory.getDefaultCharset(), collation);
    assertThat(roundTrip(latin1Factory, type2), is(type2));
    assertThat(roundTrip(utf8Factory, type2),
        is(
            utf8Factory.createTypeWithCharsetAndCollation(type,
                StandardCharsets.UTF_8, collation)));
  }

  /** Tests that the attributes of a type survive inside other types. */
  @Test void testNestedType() throws IOException {
    final RelDataTypeFactory typeFactory = new UncachedTypeFactory();
    final RelDataType varchar =
        typeFactory.createTypeWithCharsetAndCollation(
            typeFactory.createSqlType(SqlTypeName.VARCHAR, 20),
            StandardCharsets.UTF_8,
            new SqlCollation("UTF-8$sv$3",
                SqlCollation.Coercibility.IMPLICIT));
    final RelDataType interval =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlIntervalType(
                new SqlIntervalQualifier(TimeUnit.YEAR, 3, TimeUnit.MONTH,
                    RelDataType.PRECISION_NOT_SPECIFIED, SqlParserPos.ZERO)),
            true);
    final RelDataType map = typeFactory.createMapType(varchar, interval);
    final RelDataType row =
        typeFactory.builder()
            .add("v", varchar)
            .add("i", interval)
            .add("m", map)
            .build();
    for (RelDataType type
        : ImmutableList.of(map, row, typeFactory.createArrayType(row, -1),
            typeFactory.createMultisetType(
                typeFactory.createArrayType(interval, -1), -1))) {
      assertThat(roundTrip(typeFactory, type), is(type));
    }
  }

  /** Tests the expressions that are written with their type. */
  @Test void testRexWithTypeAttributes() {
    Frameworks.withPlanner((cluster, relOptSchema, rootSchema) -> {
      final RexBuilder rexBuilder = cluster.getRexBuilder();
      final RelDataTypeFactory typeFactory = cluster.getTypeFactory();
      final SqlIntervalQualifier qualifier =
          new SqlIntervalQualifier(TimeUnit.DAY, 3, TimeUnit.SECOND, 2,
              SqlParserPos.ZERO);
      final RelDataType interval = typeFactory.createSqlIntervalType(qualifier);
      final RelDataType character =
          typeFactory.createTypeWithCharsetAndCollation(
              typeFactory.createSqlType(SqlTypeName.CHAR, 1),
              StandardCharsets.UTF_8,
              new SqlCollation("UTF-8$sv$3",
                  SqlCollation.Coercibility.IMPLICIT));
      final RexNode intervalLiteral =
          rexBuilder.makeIntervalLiteral(BigDecimal.TEN, qualifier);
      // Not a character of ISO-8859-1, the default charset
      final RexNode charLiteral = rexBuilder.makeLiteral("\u0416", character);
      final RelDataType rowType =
          typeFactory.builder().add("i", interval).add("c", character).build();
      final ImmutableList.Builder<RexNode> nodes = ImmutableList.builder();
      nodes.add(intervalLiteral, charLiteral,
          rexBuilder.makeCorrel(rowType, new CorrelationId("$cor0")),
          rexBuilder.makeCall(
              typeFactory.createMapType(character, interval),
              SqlStdOperatorTable.MAP_VALUE_CONSTRUCTOR,
              ImmutableList.of(charLiteral, intervalLiteral)),
          rexBuilder.makeIn(charLiteral,
              ImmutableList.of(rexBuilder.makeLiteral("a", character),
                  rexBuilder.makeLiteral("b", character))));
      for (RelDataType type : ImmutableList.of(interval, character)) {
        nodes.add(rexBuilder.makeNullLiteral(type),
            rexBuilder.makeDynamicParam(type, 0),
            rexBuilder.makeAbstractCast(type,
                rexBuilder.makeDynamicParam(type, 0), false));
      }
      for (RexNode node : nodes.build()) {
        final JsonBuilder jsonBuilder = new JsonBuilder();
        final RelJson relJson = RelJson.create().withJsonBuilder(jsonBuilder);
        final String json = jsonBuilder.toJsonString(relJson.toJson(node));
        try {
          final RexNode node2 = RelJsonReader.readRex(cluster, json);
          assertThat(json, node2, is(node));
          assertThat(json, node2.getType(), is(node.getType()));
        } catch (IOException e) {
          throw new RuntimeException(e);
        }
      }
      return null;
    });
  }

  /** Tests that plans are the same after they are written and read, if their
   * types have an interval precision, a charset or a collation. */
  @Test void testPlanWithTypeAttributes() {
    checkPlanRoundTrip("select array[u][1] || u, array[s][1] || s from t");
    checkPlanRoundTrip("select map['a', u]['a'] || u from t");
    checkPlanRoundTrip("select cast(u as varchar(5) character set utf8) || u,\n"
        + " cast(d as interval day(3)), cast(y as interval year(4)),\n"
        + " cast(d as interval day to second(6))\n"
        + "from t");
    checkPlanRoundTrip("select interval '100' day(3), interval '7' week,\n"
        + " interval '5' second(3, 2), interval '1-2' year(3) to month\n"
        + "from t");
    checkPlanRoundTrip("select _UTF16'\u0416' from t");
    // The type of an aggregate call has to match the type of its input
    checkPlanRoundTrip("select max(u), min(s), max(d), max(y) from t");
    checkPlanRoundTrip("select max(u) over (partition by d order by s nulls first)\n"
        + "from t");
    checkPlanRoundTrip("select row(u, d), array[row(s, y)] from t");
  }

  private static void checkPlanRoundTrip(String sql) {
    Frameworks.withPlanner((cluster, relOptSchema, rootSchema) -> {
      final SchemaPlus schema = rootSchema.add("S", new AbstractSchema());
      schema.add("T", new AbstractTable() {
        @Override public RelDataType getRowType(RelDataTypeFactory factory) {
          final RelDataType varchar =
              factory.createSqlType(SqlTypeName.VARCHAR, 20);
          return factory.builder()
              .add("U",
                  factory.createTypeWithCharsetAndCollation(varchar,
                      StandardCharsets.UTF_8, SqlCollation.IMPLICIT))
              .add("S",
                  factory.createTypeWithCharsetAndCollation(varchar,
                      StandardCharsets.UTF_8,
                      new SqlCollation("UTF-8$sv$3",
                          SqlCollation.Coercibility.IMPLICIT)))
              .add("D",
                  factory.createSqlIntervalType(
                      new SqlIntervalQualifier(TimeUnit.DAY, 10, null,
                          RelDataType.PRECISION_NOT_SPECIFIED,
                          SqlParserPos.ZERO)))
              .add("Y",
                  factory.createSqlIntervalType(
                      new SqlIntervalQualifier(TimeUnit.YEAR, 3, null,
                          RelDataType.PRECISION_NOT_SPECIFIED,
                          SqlParserPos.ZERO)))
              .build();
        }
      });
      final FrameworkConfig config = Frameworks.newConfigBuilder()
          .parserConfig(SqlParser.Config.DEFAULT)
          .defaultSchema(schema)
          .build();
      try {
        final Planner planner = Frameworks.getPlanner(config);
        final RelNode root =
            planner.rel(planner.validate(planner.parse(sql))).project();
        final String json =
            RelOptUtil.dumpPlan("", root, SqlExplainFormat.JSON,
                SqlExplainLevel.DIGEST_ATTRIBUTES);
        final RelNode root2 =
            new RelJsonReader(root.getCluster(), relOptSchema, schema)
                .read(json);
        assertThat(RelOptUtil.toString(root2), is(RelOptUtil.toString(root)));
        assertThat(root2.getRowType(), is(root.getRowType()));
      } catch (SqlParseException | ValidationException
          | RelConversionException | IOException e) {
        throw new RuntimeException(e);
      }
      return null;
    });
  }

  /** Returns the {@link TableScan} of this plan. */
  private static TableScan tableScan(RelNode rel) {
    if (rel instanceof TableScan) {
      return (TableScan) rel;
    }
    return (TableScan) rel.getInput(0);
  }

  /** Converts a type to JSON. */
  private static String toJson(RelDataType type) {
    final JsonBuilder jsonBuilder = new JsonBuilder();
    return jsonBuilder.toJsonString(
        RelJson.create().withJsonBuilder(jsonBuilder).toJson((Object) type));
  }

  /** Converts a type to JSON and back. */
  private static RelDataType roundTrip(RelDataTypeFactory typeFactory,
      RelDataType type) throws IOException {
    return RelJsonReader.readType(typeFactory, toJson(type));
  }

  /** Type factory that does not cache types.
   *
   * <p>Types are cached by their digest, which has only the name of a collation.
   * With the cache, reading a type would return the type that the test wrote,
   * even if RelJson lost the coercibility. */
  private static class UncachedTypeFactory extends SqlTypeFactoryImpl {
    UncachedTypeFactory() {
      super(RelDataTypeSystem.DEFAULT);
    }

    @Override protected RelDataType canonize(RelDataType type) {
      return type;
    }
  }
}
