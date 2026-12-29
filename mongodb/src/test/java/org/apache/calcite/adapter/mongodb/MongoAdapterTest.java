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
package org.apache.calcite.adapter.mongodb;

import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.SchemaFactory;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.test.CalciteAssert;
import org.apache.calcite.test.MongoAssertions;
import org.apache.calcite.util.Bug;
import org.apache.calcite.util.TestUtil;
import org.apache.calcite.util.Util;

import com.google.common.io.LineProcessor;
import com.google.common.io.Resources;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;

import net.hydromatic.foodmart.data.json.FoodmartJson;

import org.bson.BsonArray;
import org.bson.BsonBinary;
import org.bson.BsonDateTime;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.json.JsonWriterSettings;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.fail;

import static java.util.Objects.requireNonNull;

/**
 * Testing mongo adapter functionality. By default, runs with
 * Mongo Java Server unless {@code IT} maven profile is enabled
 * (via {@code $ mvn -Pit install}).
 *
 * @see MongoDatabasePolicy
 */
@Tag("modelClassLoading")
public class MongoAdapterTest implements SchemaFactory {

  /** Connection factory based on the "mongo-zips" model. */
  protected static final URL MODEL =
      requireNonNull(MongoAdapterTest.class.getResource("/mongo-model.json"),
          "url");

  /** Number of records in local file. */
  protected static final int ZIPS_SIZE = 149;

  /** Field of the "datatypes" collection whose name contains a single quote
   * and characters that would be pipeline syntax if it were not escaped. */
  private static final String QUOTED_FIELD = "x', injected: {$literal: 1}, y: 'z";

  /** Field of the "datatypes" collection whose name ends with a backslash. */
  private static final String BACKSLASH_FIELD = "a\\";

  @RegisterExtension
  public static final MongoDatabasePolicy POLICY = MongoDatabasePolicy.create();

  private static MongoSchema schema;

  @BeforeAll
  public static void setUp() throws Exception {
    MongoDatabase database = POLICY.database();

    populate(database.getCollection("zips"),
        requireNonNull(MongoAdapterTest.class.getResource("/zips-mini.json"),
            "url"));
    populate(database.getCollection("store"),
        requireNonNull(FoodmartJson.class.getResource("/store.json"),
            "url"));
    populate(database.getCollection("warehouse"),
        requireNonNull(FoodmartJson.class.getResource("/warehouse.json"),
            "url"));

    // Manually insert data for data-time test.
    MongoCollection<BsonDocument> datatypes = database.getCollection("datatypes")
        .withDocumentClass(BsonDocument.class);
    if (datatypes.countDocuments() > 0) {
      datatypes.deleteMany(new BsonDocument());
    }

    BsonDocument doc = new BsonDocument();
    Instant instant = LocalDate.of(2012, 9, 5).atStartOfDay(ZoneOffset.UTC).toInstant();
    doc.put("date", new BsonDateTime(instant.toEpochMilli()));
    doc.put("value", new BsonInt32(1231));
    doc.put("ownerId", new BsonString("531e7789e4b0853ddb861313"));
    doc.put("arr", new BsonArray(Arrays.asList(new BsonString("a"), new BsonString("b"))));
    doc.put("binaryData", new BsonBinary("binaryData".getBytes(StandardCharsets.UTF_8)));
    doc.put(QUOTED_FIELD, new BsonString("quoted"));
    doc.put(BACKSLASH_FIELD, new BsonString("backslash"));
    datatypes.insertOne(doc);

    schema = new MongoSchema(database);
  }

  private static void populate(MongoCollection<Document> collection, URL resource)
      throws IOException {
    requireNonNull(collection, "collection");

    if (collection.countDocuments() > 0) {
      // delete any existing documents (run from a clean set)
      collection.deleteMany(new BsonDocument());
    }

    MongoCollection<BsonDocument> bsonCollection = collection.withDocumentClass(BsonDocument.class);
    Resources.readLines(resource, StandardCharsets.UTF_8, new LineProcessor<Void>() {
      @Override public boolean processLine(String line) {
        bsonCollection.insertOne(BsonDocument.parse(line));
        return true;
      }

      @Override public Void getResult() {
        return null;
      }
    });
  }

  /** Returns always the same schema to avoid initialization costs. */
  @Override public Schema create(SchemaPlus parentSchema, String name,
      Map<String, Object> operand) {
    return schema;
  }

  private CalciteAssert.AssertThat assertModel(String model) {
    // ensure that Schema from this instance is being used
    model = model.replace(MongoSchemaFactory.class.getName(), MongoAdapterTest.class.getName());

    return CalciteAssert.that()
        .withModel(model);
  }

  private CalciteAssert.AssertThat assertModel(URL url) {
    requireNonNull(url, "url");
    try {
      return assertModel(Resources.toString(url, StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test void testSort() {
    assertModel(MODEL)
        .query("select * from zips order by state")
        .returnsCount(ZIPS_SIZE)
        .explainContains("PLAN=MongoToEnumerableConverter\n"
            + "  MongoSort(sort0=[$4], dir0=[ASC])\n"
            + "    MongoProject(CITY=[CAST(ITEM($0, 'city')):VARCHAR(20)], LONGITUDE=[CAST(ITEM(ITEM($0, 'loc'), 0)):FLOAT], LATITUDE=[CAST(ITEM(ITEM($0, 'loc'), 1)):FLOAT], POP=[CAST(ITEM($0, 'pop')):INTEGER], STATE=[CAST(ITEM($0, 'state')):VARCHAR(2)], ID=[CAST(ITEM($0, '_id')):VARCHAR(5)])\n"
            + "      MongoTableScan(table=[[mongo_raw, zips]])");
  }

  @Test void testSortLimit() {
    assertModel(MODEL)
        .query("select state, id from zips\n"
            + "order by state, id offset 2 rows fetch next 3 rows only")
        .returnsOrdered("STATE=AK; ID=99801",
            "STATE=AL; ID=35215",
            "STATE=AL; ID=35401")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state', ID: '$_id'}}",
                "{$sort: {STATE: 1, ID: 1}}",
                "{$skip: 2}",
                "{$limit: 3}"));
  }

  @Test void testOffsetLimit() {
    assertModel(MODEL)
        .query("select state, id from zips\n"
            + "offset 2 fetch next 3 rows only")
        .runs()
        .queryContains(
            mongoChecker(
                "{$skip: 2}",
                "{$limit: 3}",
                "{$project: {STATE: '$state', ID: '$_id'}}"));
  }

  @Test void testLimit() {
    assertModel(MODEL)
        .query("select state, id from zips\n"
            + "fetch next 3 rows only")
        .runs()
        .queryContains(
            mongoChecker(
                "{$limit: 3}",
                "{$project: {STATE: '$state', ID: '$_id'}}"));
  }

  @Test void testJoin() {
    assertModel(MODEL)
        .query("select b.state, a.id from zips as a join zips as b on a.id=b.id where a.id='02401' "
            + "fetch next 3 rows only")
        .returnsOrdered("STATE=MA; ID=02401")
        .queryContains(
            mongoChecker("{$match: {_id: \"02401\"}}",
                "{$project: {ID: '$_id'}}",
                "{$sort: {ID: 1}}"));

    assertModel(MODEL)
        .query("select b.state, a.id from zips as a join zips as b on a.id=b.id "
            + "fetch next 3 rows only")
        .returnsOrdered("STATE=MA; ID=01701",
            "STATE=MA; ID=02154",
            "STATE=MA; ID=02401")
        .queryContains(
            mongoChecker("{$project: {ID: '$_id'}}",
                "{$sort: {ID: 1}}"));
  }

  @Disabled
  @Test void testFilterSort() {
    // LONGITUDE and LATITUDE are null because of CALCITE-194.
    Util.discard(Bug.CALCITE_194_FIXED);
    assertModel(MODEL)
        .query("select * from zips\n"
            + "where city = 'SPRINGFIELD' and id >= '70000'\n"
            + "order by state, id")
        .returns(""
            + "CITY=SPRINGFIELD; LONGITUDE=null; LATITUDE=null; POP=752; STATE=AR; ID=72157\n"
            + "CITY=SPRINGFIELD; LONGITUDE=null; LATITUDE=null; POP=1992; STATE=CO; ID=81073\n"
            + "CITY=SPRINGFIELD; LONGITUDE=null; LATITUDE=null; POP=5597; STATE=LA; ID=70462\n"
            + "CITY=SPRINGFIELD; LONGITUDE=null; LATITUDE=null; POP=32384; STATE=OR; ID=97477\n"
            + "CITY=SPRINGFIELD; LONGITUDE=null; LATITUDE=null; POP=27521; STATE=OR; ID=97478\n")
        .queryContains(
            mongoChecker(
                "{\n"
                    + "  $match: {\n"
                    + "    city: \"SPRINGFIELD\",\n"
                    + "    _id: {\n"
                    + "      $gte: \"70000\"\n"
                    + "    }\n"
                    + "  }\n"
                    + "}",
                "{$project: {CITY: '$city', LONGITUDE: '$loc[0]', LATITUDE: '$loc[1]', POP: '$pop', STATE: '$state', ID: '$_id'}}",
                "{$sort: {STATE: 1, ID: 1}}"))
        .explainContains("PLAN=MongoToEnumerableConverter\n"
            + "  MongoSort(sort0=[$4], sort1=[$5], dir0=[ASC], dir1=[ASC])\n"
            + "    MongoProject(CITY=[CAST(ITEM($0, 'city')):VARCHAR(20)], LONGITUDE=[CAST(ITEM(ITEM($0, 'loc'), 0)):FLOAT], LATITUDE=[CAST(ITEM(ITEM($0, 'loc'), 1)):FLOAT], POP=[CAST(ITEM($0, 'pop')):INTEGER], STATE=[CAST(ITEM($0, 'state')):VARCHAR(2)], ID=[CAST(ITEM($0, '_id')):VARCHAR(5)])\n"
            + "      MongoFilter(condition=[AND(=(CAST(ITEM($0, 'city')):VARCHAR(20), 'SPRINGFIELD'), >=(CAST(ITEM($0, '_id')):VARCHAR(5), '70000'))])\n"
            + "        MongoTableScan(table=[[mongo_raw, zips]])");
  }

  @Test void testFilterSortDesc() {
    assertModel(MODEL)
        .query("select * from zips\n"
            + "where pop BETWEEN 45000 AND 46000\n"
            + "order by state desc, pop")
        .limit(4)
        .returnsOrdered(
            "CITY=BECKLEY; LONGITUDE=null; LATITUDE=null; POP=45196; STATE=WV; ID=25801",
            "CITY=ROCKERVILLE; LONGITUDE=null; LATITUDE=null; POP=45328; STATE=SD; ID=57701",
            "CITY=PAWTUCKET; LONGITUDE=null; LATITUDE=null; POP=45442; STATE=RI; ID=02860",
            "CITY=LAWTON; LONGITUDE=null; LATITUDE=null; POP=45542; STATE=OK; ID=73505");
  }

  @Disabled("broken; [CALCITE-2115] is logged to fix it")
  @Test void testUnionPlan() {
    assertModel(MODEL)
        .query("select * from \"sales_fact_1997\"\n"
            + "union all\n"
            + "select * from \"sales_fact_1998\"")
        .explainContains("PLAN=EnumerableUnion(all=[true])\n"
            + "  MongoToEnumerableConverter\n"
            + "    MongoProject(product_id=[CAST(ITEM($0, 'product_id')):DOUBLE])\n"
            + "      MongoTableScan(table=[[_foodmart, sales_fact_1997]])\n"
            + "  MongoToEnumerableConverter\n"
            + "    MongoProject(product_id=[CAST(ITEM($0, 'product_id')):DOUBLE])\n"
            + "      MongoTableScan(table=[[_foodmart, sales_fact_1998]])")
        .limit(2)
        .returns(
            MongoAssertions.checkResultUnordered(
                "product_id=337", "product_id=1512"));
  }

  @Disabled(
      "java.lang.ClassCastException: java.lang.Integer cannot be cast to java.lang.Double")
  @Test void testFilterUnionPlan() {
    assertModel(MODEL)
        .query("select * from (\n"
            + "  select * from \"sales_fact_1997\"\n"
            + "  union all\n"
            + "  select * from \"sales_fact_1998\")\n"
            + "where \"product_id\" = 1")
        .runs();
  }

  /**
   * Tests that mongo query is empty when filter simplified to false.
   */
  @Test void testFilterRedundant() {
    assertModel(MODEL)
        .query(
            "select * from zips where state > 'CA' and state < 'AZ' and state = 'OK'")
        .runs()
        .queryContains(mongoChecker());
  }

  @Test void testSelectWhere() {
    assertModel(MODEL)
        .query(
            "select * from \"warehouse\" where \"warehouse_state_province\" = 'CA'")
        .explainContains("PLAN=MongoToEnumerableConverter\n"
            + "  MongoProject(warehouse_id=[CAST(ITEM($0, 'warehouse_id')):DOUBLE], warehouse_state_province=[CAST(ITEM($0, 'warehouse_state_province')):VARCHAR(20)])\n"
            + "    MongoFilter(condition=[=(CAST(ITEM($0, 'warehouse_state_province')):VARCHAR(20), 'CA')])\n"
            + "      MongoTableScan(table=[[mongo_raw, warehouse]])")
        .returns(
            MongoAssertions.checkResultUnordered(
                "warehouse_id=6; warehouse_state_province=CA",
                "warehouse_id=7; warehouse_state_province=CA",
                "warehouse_id=14; warehouse_state_province=CA",
                "warehouse_id=24; warehouse_state_province=CA"))
        .queryContains(
            // Per https://issues.apache.org/jira/browse/CALCITE-164,
            // $match must occur before $project for good performance.
            mongoChecker(
                "{\n"
                    + "  \"$match\": {\n"
                    + "    \"warehouse_state_province\": \"CA\"\n"
                    + "  }\n"
                    + "}",
                "{$project: {warehouse_id: 1, warehouse_state_province: 1}}"));
  }

  @Test void testInPlan() {
    assertModel(MODEL)
        .query("select \"store_id\", \"store_name\" from \"store\"\n"
            + "where \"store_name\" in ('Store 1', 'Store 10', 'Store 11', 'Store 15', 'Store 16', 'Store 24', 'Store 3', 'Store 7')")
        .returns(
            MongoAssertions.checkResultUnordered(
                "store_id=1; store_name=Store 1",
                "store_id=3; store_name=Store 3",
                "store_id=7; store_name=Store 7",
                "store_id=10; store_name=Store 10",
                "store_id=11; store_name=Store 11",
                "store_id=15; store_name=Store 15",
                "store_id=16; store_name=Store 16",
                "store_id=24; store_name=Store 24"))
        .queryContains(
            mongoChecker(
                "{\n"
                    + "  \"$match\": {\n"
                    + "    \"$or\": [\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 1\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 10\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 11\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 15\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 16\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 24\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 3\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"store_name\": \"Store 7\"\n"
                    + "      }\n"
                    + "    ]\n"
                    + "  }\n"
                    + "}",
                "{$project: {store_id: 1, store_name: 1}}"));
  }

  /** Simple query based on the "mongo-zips" model. */
  @Test void testZips() {
    assertModel(MODEL)
        .query("select state, city from zips")
        .returnsCount(ZIPS_SIZE);
  }

  @Test void testCountGroupByEmpty() {
    assertModel(MODEL)
        .query("select count(*) from zips")
        .returns(String.format(Locale.ROOT, "EXPR$0=%d\n", ZIPS_SIZE))
        .explainContains("PLAN=MongoToEnumerableConverter\n"
            + "  MongoAggregate(group=[{}], EXPR$0=[COUNT()])\n"
            + "    MongoTableScan(table=[[mongo_raw, zips]])")
        .queryContains(
            mongoChecker(
                "{$group: {_id: {}, 'EXPR$0': {$sum: 1}}}"));
  }

  @Test void testCountGroupByEmptyMultiplyBy2() {
    assertModel(MODEL)
        .query("select count(*)*2 from zips")
        .returns(String.format(Locale.ROOT, "EXPR$0=%d\n", ZIPS_SIZE * 2))
        .queryContains(
            mongoChecker(
                "{$group: {_id: {}, _0: {$sum: 1}}}",
                "{$project: {'EXPR$0': {$multiply: ['$_0', {$literal: 2}]}}}"));
  }

  @Test void testGroupByOneColumnNotProjected() {
    assertModel(MODEL)
        .query("select count(*) from zips group by state order by 1")
        .limit(2)
        .returnsUnordered("EXPR$0=2",
            "EXPR$0=2")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state'}}",
                "{$group: {_id: '$STATE', 'EXPR$0': {$sum: 1}}}",
                "{$project: {STATE: '$_id', 'EXPR$0': '$EXPR$0'}}",
                "{$project: {'EXPR$0': 1}}",
                "{$sort: {EXPR$0: 1}}"));
  }

  @Test void testGroupByOneColumn() {
    assertModel(MODEL)
        .query(
            "select state, count(*) as c from zips group by state order by state")
        .limit(3)
        .returns("STATE=AK; C=3\nSTATE=AL; C=3\nSTATE=AR; C=3\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state'}}",
                "{$group: {_id: '$STATE', C: {$sum: 1}}}",
                "{$project: {STATE: '$_id', C: '$C'}}",
                "{$sort: {STATE: 1}}"));
  }

  @Test void testGroupByOneColumnReversed() {
    // Note extra $project compared to testGroupByOneColumn.
    assertModel(MODEL)
        .query(
            "select count(*) as c, state from zips group by state order by state")
        .limit(2)
        .returns("C=3; STATE=AK\nC=3; STATE=AL\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state'}}",
                "{$group: {_id: '$STATE', C: {$sum: 1}}}",
                "{$project: {STATE: '$_id', C: '$C'}}",
                "{$project: {C: 1, STATE: 1}}",
                "{$sort: {STATE: 1}}"));
  }

  @Test void testGroupByAvg() {
    assertModel(MODEL)
        .query(
            "select state, avg(pop) as a from zips group by state order by state")
        .limit(2)
        .returns("STATE=AK; A=26856\nSTATE=AL; A=43383\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state', POP: '$pop'}}",
                "{$group: {_id: '$STATE', A: {$avg: '$POP'}}}",
                "{$project: {STATE: '$_id', A: '$A'}}",
                "{$sort: {STATE: 1}}"));
  }

  @Test void testGroupByAvgSumCount() {
    assertModel(MODEL)
        .query(
            "select state, avg(pop) as a, sum(pop) as s, count(pop) as c from zips group by state order by state")
        .limit(2)
        .returns("STATE=AK; A=26856; S=80568; C=3\n"
            + "STATE=AL; A=43383; S=130151; C=3\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state', POP: '$pop'}}",
                "{$group: {_id: '$STATE', _1: {$sum: '$POP'}, _2: {$sum: {$cond: [ {$eq: ['POP', null]}, 0, 1]}}}}",
                "{$project: {STATE: '$_id', _1: '$_1', _2: '$_2'}}",
                "{$project: {STATE: 1, A: {$divide: [{$cond:[{$eq: ['$_2', {$literal: 0}]},null,'$_1']}, '$_2']}, S: {$cond:[{$eq: ['$_2', {$literal: 0}]},null,'$_1']}, C: '$_2'}}",
                "{$sort: {STATE: 1}}"));
  }

  @Test void testGroupByHaving() {
    assertModel(MODEL)
        .query("select state, count(*) as c from zips\n"
            + "group by state having count(*) > 2 order by state")
        .returnsCount(47)
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state'}}",
                "{$group: {_id: '$STATE', C: {$sum: 1}}}",
                "{$project: {STATE: '$_id', C: '$C'}}",
                "{\n"
                    + "  \"$match\": {\n"
                    + "    \"C\": {\n"
                    + "      \"$gt\": 2\n"
                    + "    }\n"
                    + "  }\n"
                    + "}",
                "{$sort: {STATE: 1}}"));
  }

  @Disabled("https://issues.apache.org/jira/browse/CALCITE-270")
  @Test void testGroupByHaving2() {
    assertModel(MODEL)
        .query("select state, count(*) as c from zips\n"
            + "group by state having sum(pop) > 12000000")
        .returns("STATE=NY; C=1596\n"
            + "STATE=TX; C=1676\n"
            + "STATE=FL; C=826\n"
            + "STATE=CA; C=1523\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state', POP: '$pop'}}",
                "{$group: {_id: '$STATE', C: {$sum: 1}, _2: {$sum: '$POP'}}}",
                "{$project: {STATE: '$_id', C: '$C', _2: '$_2'}}",
                "{\n"
                    + "  $match: {\n"
                    + "    _2: {\n"
                    + "      $gt: 12000000\n"
                    + "    }\n"
                    + "  }\n"
                    + "}",
                "{$project: {STATE: 1, C: 1}}"));
  }

  @Test void testGroupByMinMaxSum() {
    assertModel(MODEL)
        .query("select count(*) as c, state,\n"
            + " min(pop) as min_pop, max(pop) as max_pop, sum(pop) as sum_pop\n"
            + "from zips group by state order by state")
        .limit(2)
        .returns("C=3; STATE=AK; MIN_POP=23238; MAX_POP=32383; SUM_POP=80568\n"
            + "C=3; STATE=AL; MIN_POP=42124; MAX_POP=44165; SUM_POP=130151\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state', POP: '$pop'}}",
                "{$group: {_id: '$STATE', C: {$sum: 1}, MIN_POP: {$min: '$POP'}, MAX_POP: {$max: '$POP'}, SUM_POP: {$sum: '$POP'}}}",
                "{$project: {STATE: '$_id', C: '$C', MIN_POP: '$MIN_POP', MAX_POP: '$MAX_POP', SUM_POP: '$SUM_POP'}}",
                "{$project: {C: 1, STATE: 1, MIN_POP: 1, MAX_POP: 1, SUM_POP: 1}}",
                "{$sort: {STATE: 1}}"));
  }

  @Test void testGroupComposite() {
    assertModel(MODEL)
        .query("select count(*) as c, state, city from zips\n"
            + "group by state, city\n"
            + "order by c desc, city\n"
            + "limit 2")
        .returns("C=1; STATE=SD; CITY=ABERDEEN\n"
            + "C=1; STATE=SC; CITY=AIKEN\n")
        .queryContains(
            mongoChecker(
                "{$project: {STATE: '$state', CITY: '$city'}}",
                "{$group: {_id: {STATE: '$STATE', CITY: '$CITY'}, C: {$sum: 1}}}",
                "{$project: {_id: 0, STATE: '$_id.STATE', CITY: '$_id.CITY', C: '$C'}}",
                "{$sort: {C: -1, CITY: 1}}",
                "{$limit: 2}",
                "{$project: {C: 1, STATE: 1, CITY: 1}}"));
  }

  @Disabled("broken; [CALCITE-2115] is logged to fix it")
  @Test void testDistinctCount() {
    assertModel(MODEL)
        .query("select state, count(distinct city) as cdc from zips\n"
            + "where state in ('CA', 'TX') group by state order by state")
        .returns("STATE=CA; CDC=1072\n"
            + "STATE=TX; CDC=1233\n")
        .queryContains(
            mongoChecker(
                "{\n"
                    + "  \"$match\": {\n"
                    + "    \"$or\": [\n"
                    + "      {\n"
                    + "        \"state\": \"CA\"\n"
                    + "      },\n"
                    + "      {\n"
                    + "        \"state\": \"TX\"\n"
                    + "      }\n"
                    + "    ]\n"
                    + "  }\n"
                    + "}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$group: {_id: {CITY: '$CITY', STATE: '$STATE'}}}",
                "{$project: {_id: 0, CITY: '$_id.CITY', STATE: '$_id.STATE'}}",
                "{$group: {_id: '$STATE', CDC: {$sum: {$cond: [ {$eq: ['CITY', null]}, 0, 1]}}}}",
                "{$project: {STATE: '$_id', CDC: '$CDC'}}",
                "{$sort: {STATE: 1}}"));
  }

  @Test void testDistinctCountOrderBy() {
    assertModel(MODEL)
        .query("select state, count(distinct city) as cdc\n"
            + "from zips\n"
            + "group by state\n"
            + "order by cdc desc, state\n"
            + "limit 5")
        .returns("STATE=AK; CDC=3\n"
            + "STATE=AL; CDC=3\n"
            + "STATE=AR; CDC=3\n"
            + "STATE=AZ; CDC=3\n"
            + "STATE=CA; CDC=3\n")
        .queryContains(
            mongoChecker(
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$group: {_id: {CITY: '$CITY', STATE: '$STATE'}}}",
                "{$project: {_id: 0, CITY: '$_id.CITY', STATE: '$_id.STATE'}}",
                "{$group: {_id: '$STATE', CDC: {$sum: {$cond: [ {$eq: ['CITY', null]}, 0, 1]}}}}",
                "{$project: {STATE: '$_id', CDC: '$CDC'}}",
                "{$sort: {CDC: -1, STATE: 1}}",
                "{$limit: 5}"));
  }

  @Disabled("broken; [CALCITE-2115] is logged to fix it")
  @Test void testProject() {
    assertModel(MODEL)
        .query("select state, city, 0 as zero from zips order by state, city")
        .limit(2)
        .returns("STATE=AK; CITY=AKHIOK; ZERO=0\n"
            + "STATE=AK; CITY=AKIACHAK; ZERO=0\n")
        .queryContains(
            mongoChecker(
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {STATE: 1, CITY: 1}}",
                "{$project: {STATE: 1, CITY: 1, ZERO: {$literal: 0}}}"));
  }

  @Test void testFilter() {
    assertModel(MODEL)
        .query("select state, city from zips where state = 'CA'")
        .limit(3)
        .returnsUnordered("STATE=CA; CITY=LOS ANGELES",
            "STATE=CA; CITY=BELL GARDENS",
            "STATE=CA; CITY=NORWALK")
        .explainContains("PLAN=MongoToEnumerableConverter\n"
            + "  MongoProject(STATE=[CAST(ITEM($0, 'state')):VARCHAR(2)], CITY=[CAST(ITEM($0, 'city')):VARCHAR(20)])\n"
            + "    MongoFilter(condition=[=(CAST(ITEM($0, 'state')):VARCHAR(2), 'CA')])\n"
            + "      MongoTableScan(table=[[mongo_raw, zips]])");
  }

  /** MongoDB's predicates are handed (they can only accept literals on the
   * right-hand size) so it's worth testing that we handle them right both
   * ways around. */
  @Test void testFilterReversed() {
    assertModel(MODEL)
        .query("select state, city from zips where 'WI' < state order by state, city")
        .limit(3)
        .returnsOrdered("STATE=WV; CITY=BECKLEY",
            "STATE=WV; CITY=ELM GROVE",
            "STATE=WV; CITY=STAR CITY");

    assertModel(MODEL)
        .query("select state, city from zips where state > 'WI' order by state, city")
        .limit(3)
        .returnsOrdered("STATE=WV; CITY=BECKLEY",
            "STATE=WV; CITY=ELM GROVE",
            "STATE=WV; CITY=STAR CITY");
  }

  /** MongoDB's predicates are handed (they can only accept literals on the
   * right-hand size) so it's worth testing that we handle them right both
   * ways around.
   *
   * <p>Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-740">[CALCITE-740]
   * Redundant WHERE clause causes wrong result in MongoDB adapter</a>. */
  @Test void testFilterPair() {
    final int gt9k = 148;
    final int lt9k = 1;
    final int gt8k = 148;
    final int lt8k = 1;
    checkPredicate(gt9k, "where pop > 8000 and pop > 9000");
    checkPredicate(gt9k, "where pop > 9000");
    checkPredicate(lt9k, "where pop < 9000");
    checkPredicate(gt8k, "where pop > 8000");
    checkPredicate(lt8k, "where pop < 8000");
    checkPredicate(gt9k, "where pop > 9000 and pop > 8000");
    checkPredicate(gt8k, "where pop > 9000 or pop > 8000");
    checkPredicate(gt8k, "where pop > 8000 or pop > 9000");
    checkPredicate(lt8k, "where pop < 8000 and pop < 9000");
  }

  private void checkPredicate(int expected, String q) {
    assertModel(MODEL)
        .query("select count(*) as c from zips\n"
            + q)
        .returns("C=" + expected + "\n");
    assertModel(MODEL)
        .query("select * from zips\n"
            + q)
        .returnsCount(expected);
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-286">[CALCITE-286]
   * Error casting MongoDB date</a>. */
  @Test void testDate() {
    assertModel(MODEL)
        .query("select cast(_MAP['date'] as DATE) from \"mongo_raw\".\"datatypes\"")
        .returnsUnordered("EXPR$0=2012-09-05");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5405">[CALCITE-5405]
   * Error casting MongoDB dates to TIMESTAMP</a>. */
  @Test void testDateConversion() {
    assertModel(MODEL)
        .query("select cast(_MAP['date'] as TIMESTAMP) from \"mongo_raw\".\"datatypes\"")
        .returnsUnordered("EXPR$0=2012-09-05 00:00:00");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-5407">[CALCITE-5407]
   * Error casting MongoDB array to VARCHAR ARRAY</a>. */
  @Test void testArrayConversion() {
    assertModel(MODEL)
        .query("select cast(_MAP['arr'] as VARCHAR ARRAY) from \"mongo_raw\".\"datatypes\"")
        .returnsUnordered("EXPR$0=[a, b]");
  }

  /** A field name that contains a single quote or a backslash must not be able
   * to break out of the quoted token in the generated pipeline and add stage
   * fields of its own.
   *
   * <p>The expected values were validated against a real MongoDB instance:
   * without the escaping the first query parses as
   * {@code {$project: {C: '$x', injected: {$literal: 1}, y: 'z'}}} and the
   * injected field breaks the pipeline, so the query fails. */
  @Test void testItemKeyWithEmbeddedQuote() {
    assertModel(MODEL)
        .query("select cast(_MAP['x'', injected: {$literal: 1}, y: ''z'] as varchar) as c\n"
            + "from \"mongo_raw\".\"datatypes\"")
        .returnsUnordered("C=quoted")
        .queryContains(
            mongoChecker("{$project: {C: '$x\\', injected: {$literal: 1}, y: \\'z'}}"));

    assertModel(MODEL)
        .query("select cast(_MAP['a\\'] as varchar) as c\n"
            + "from \"mongo_raw\".\"datatypes\"")
        .returnsUnordered("C=backslash")
        .queryContains(
            mongoChecker("{$project: {C: '$a\\\\'}}"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-665">[CALCITE-665]
   * ClassCastException in MongoDB adapter</a>. */
  @Test void testCountViaInt() {
    assertModel(MODEL)
        .query("select count(*) from zips")
        .returns(input -> {
          try {
            assertThat(input.next(), is(true));
            assertThat(input.getInt(1), is(ZIPS_SIZE));
          } catch (SQLException e) {
            throw TestUtil.rethrow(e);
          }
        });
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-6623">[CALCITE-6623]
   * MongoDB adapter throws a java.lang.ClassCastException when Decimal128 or Binary types are
   * used, or when a primitive value is cast to a string</a>. */
  @Test void testRuntimeTypes() {
    assertModel(MODEL)
        .query("select cast(_MAP['loc'] AS varchar) "
            + "from \"mongo_raw\".\"zips\" where _MAP['_id']='99801'")
        .returnsCount(1)
        .returnsValue("[-134.529429, 58.362767]");

    assertModel(MODEL)
        .query("select cast(_MAP['warehouse_postal_code'] AS bigint) AS postal_code_as_bigint"
            + " from \"mongo_raw\".\"warehouse\" where _MAP['warehouse_id']=1")
        .returnsCount(1)
        .returnsValue("55555")
        .typeIs("[POSTAL_CODE_AS_BIGINT BIGINT]");

    assertModel(MODEL)
        .query("select cast(_MAP['warehouse_postal_code'] AS varchar) AS postal_code_as_varchar"
            + " from \"mongo_raw\".\"warehouse\" where _MAP['warehouse_id']=1")
        .returnsCount(1)
        .returnsValue("55555")
        .typeIs("[POSTAL_CODE_AS_VARCHAR VARCHAR]");

    assertModel(MODEL)
        .query("select cast(_MAP['binaryData'] AS binary) from \"mongo_raw\".\"datatypes\"")
        .returnsCount(1)
        .returns(resultSet -> {
          try {
            resultSet.next();
            //CHECKSTYLE: IGNORE 1
            assertThat(new String(resultSet.getBytes(1), StandardCharsets.UTF_8), is("binaryData"));
          } catch (SQLException e) {
            throw TestUtil.rethrow(e);
          }
        });

    assertModel(MODEL)
        .query("select cast(_MAP['loc'] AS bigint) "
            + "from \"mongo_raw\".\"zips\" where _MAP['_id']='99801'")
        .throws_("Invalid field:");
  }

  /**
   * Returns a function that checks that a particular MongoDB query
   * has been called.
   *
   * @param expected Expected query (as array)
   * @return validation function
   */
  private static Consumer<List> mongoChecker(final String... expected) {
    return actual -> {
      if (expected == null) {
        assertThat("null mongo Query", actual, nullValue());
        return;
      }

      if (expected.length == 0) {
        CalciteAssert.assertArrayEqual("empty Mongo query", expected,
            actual.toArray(new Object[0]));
        return;
      }

      // comparing list of Bsons (expected and actual)
      final List<BsonDocument> expectedBsons = Arrays.stream(expected).map(BsonDocument::parse)
          .collect(Collectors.toList());

      final List<BsonDocument> actualBsons =  ((List<?>) actual.get(0))
          .stream()
          .map(Objects::toString)
          .map(BsonDocument::parse)
          .collect(Collectors.toList());

      // compare Bson (not string) representation
      if (!expectedBsons.equals(actualBsons)) {
        final JsonWriterSettings settings = JsonWriterSettings.builder().indent(true).build();
        // outputs Bson in pretty Json format (with new lines)
        // so output is human friendly in IDE diff tool
        final Function<List<BsonDocument>, String> prettyFn = bsons -> bsons.stream()
            .map(b -> b.toJson(settings)).collect(Collectors.joining("\n"));

        // used to pretty print Assertion error
        assertThat("expected and actual Mongo queries (pipelines) do not match",
            prettyFn.apply(actualBsons), is(prettyFn.apply(expectedBsons)));

        fail("Should have failed previously because expected != actual is known to be true");
      }
    };
  }

  @Test void testColumnQuoting() {
    assertModel(MODEL)
        .query("select state as \"STATE\", avg(pop) as \"AVG(pop)\" "
            + "from zips "
            + "group by \"STATE\" "
            + "order by \"AVG(pop)\"")
        .limit(2)
        .returns("STATE=VT; AVG(pop)=26408\nSTATE=AK; AVG(pop)=26856\n");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2109">[CALCITE-2109]
   * Mongo adapter: unable to translate (A AND B) conditional case</a>. */
  @Test void testTranslateAndInCondition() {
    assertModel(MODEL)
        .query("select state, city from zips "
            + "where city='LEWISTON' and state in ('ME', 'VT') "
            + "order by state")
        .queryContains(
            mongoChecker(
            "{$match: {$and: [{$or: [{state: \"ME\"}, {state: \"VT\"}]}, {city: \"LEWISTON\"}]}}",
            "{$project: {STATE: '$state', CITY: '$city'}}",
            "{$sort: {STATE: 1}}"))
        .returns("STATE=ME; CITY=LEWISTON\n");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2109">[CALCITE-2109]
   * Mongo adapter: unable to translate (A AND B) conditional case</a>. */
  @Test void testTranslateOrAndCondition() {
    assertModel(MODEL)
        .query("select state, city from zips "
            + "where (state = 'MI' or state = 'VT') and city='TAYLOR' "
            + "order by state")
        .queryContains(
            mongoChecker(
                "{$match: {$and: [{$or: [{state: \"MI\"}, {state: \"VT\"}]}, {city: \"TAYLOR\"}]}}",
                "{$project: {STATE: '$state', CITY: '$city'}}",
                "{$sort: {STATE: 1}}"))
        .returns("STATE=MI; CITY=TAYLOR\n");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2109">[CALCITE-2109]
   * Mongo adapter: unable to translate (A AND B) conditional case</a>. */
  @Test void testAndAlwaysFalseCondition() {
    assertModel(MODEL)
        .query("select state, city from zips "
            + "where city='LEWISTON' and 1=0 "
            + "order by state")
        .explainContains("PLAN=EnumerableValues(tuples=[[]])")
        .returns("");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-2109">[CALCITE-2109]
   * Mongo adapter: unable to translate (A AND B) conditional case</a>. */
  @Test void testCNFCondition() {
    assertModel(MODEL)
        .query("select state, city from zips "
            + "where (state='ME' OR state='VT') AND (city='LEWISTON' OR city='BRATTLEBORO') "
            + "order by state")
        .queryContains(
            mongoChecker(
                "{$match: {$and: [{$or: [{state: \"ME\"}, {state: \"VT\"}]}, {$or: [{city: \"BRATTLEBORO\"}, {city: \"LEWISTON\"}]}]}}",
                "{$project: {STATE: '$state', CITY: '$city'}}",
                "{$sort: {STATE: 1}}"))
        .returns("STATE=ME; CITY=LEWISTON\nSTATE=VT; CITY=BRATTLEBORO\n");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7079">[CALCITE-7079]
   * Mongo adapter: MongoDB Adapter unable to translate multiple NOT EQUALS expressions
   * combined with AND  </a>. */
  @Test void testMultiNeFilterContition() {
    assertModel(MODEL)
        .query("select city, state from zips where city <> 'ABERDEEN' and city <> 'AIKEN'  "
            + "order by city")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$match: {city: {$nin: [\"ABERDEEN\", \"AIKEN\"]}}}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {CITY: 1}}"))
        .returnsOrdered("CITY=ALTON; STATE=TX",
            "CITY=AMES; STATE=IA",
            "CITY=ANCHORAGE; STATE=AK");

    assertModel(MODEL)
        .query("select city, state from zips where city <> 'ABERDEEN' and city <> 'AIKEN'  "
            + "or (state <> 'IA' and state <> 'TX') order by city")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$match: {$or: [{city: {$nin: [\"ABERDEEN\", \"AIKEN\"]}}, {state: {$nin: [\"IA\", \"TX\"]}}]}}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {CITY: 1}}"))
        .returnsOrdered("CITY=ABERDEEN; STATE=SD",
            "CITY=AIKEN; STATE=SC",
            "CITY=ALTON; STATE=TX");

    assertModel(MODEL)
        .query("select city, state from zips where city <> 'ABERDEEN' and city <> 'AIKEN'  "
            + "and state <> 'IA' order by city")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$match: {city: {$nin: [\"ABERDEEN\", \"AIKEN\"]}, state: {$ne: \"IA\"}}}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {CITY: 1}}"))
        .returnsOrdered("CITY=ALTON; STATE=TX",
            "CITY=ANCHORAGE; STATE=AK",
            "CITY=BALTIMORE; STATE=MD");

    assertModel(MODEL)
        .query("select city, state from zips where city <> 'ABERDEEN' and city <> 'AIKEN'  "
            + "and (state <> 'IA' or state <> 'TX') order by city")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$match: {city: {$nin: [\"ABERDEEN\", \"AIKEN\"]}, state: {$ne: null}}}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {CITY: 1}}"))
        .returnsOrdered("CITY=ALTON; STATE=TX",
            "CITY=AMES; STATE=IA",
            "CITY=ANCHORAGE; STATE=AK");

    assertModel(MODEL)
        .query("select city, state from zips where city <> 'ABERDEEN' and city <> 'AIKEN'  "
            + "and state IS NOT NULL order by city")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$match: {city: {$nin: [\"ABERDEEN\", \"AIKEN\"]}, state: {$ne: null}}}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {CITY: 1}}"))
        .returnsOrdered("CITY=ALTON; STATE=TX",
            "CITY=AMES; STATE=IA",
            "CITY=ANCHORAGE; STATE=AK");

    assertModel(MODEL)
        .query("select city, state from zips where city <> 'ABERDEEN' and city <> 'AIKEN'  "
            + "and state IS NULL order by city")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$match: {city: {$nin: [\"ABERDEEN\", \"AIKEN\"]}, state: {$eq: null}}}",
                "{$project: {CITY: '$city', STATE: '$state'}}",
                "{$sort: {CITY: 1}}"))
        .returnsOrdered("");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7406">[CALCITE-7406]
   * Add abs function (enabled in Mongodb library)</a>. */
  @Test void testAbs() {
    assertModel(MODEL)
        .query("select abs(pop) from zips")
        .runs()
        .queryContains(
            mongoChecker(
                "{$project:{EXPR$0:{$abs:['$pop']}}}"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7406">[CALCITE-7406]
   * Add abs function (enabled in Mongodb library)</a>. */
  @Test void testAbsAlias() {
    assertModel(MODEL)
        .query("select abs(pop) as pop_result from zips"
            + " order by pop")
        .limit(3)
        .runs()
        .queryContains(
            mongoChecker(
                "{$project:{POP_RESULT:{$abs:['$pop']},POP:'$pop'}}",
                "{$sort:{POP:1}}"))
        .returnsOrdered(
            "POP_RESULT=21",
            "POP_RESULT=17522",
            "POP_RESULT=22576");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7406">[CALCITE-7406]
   * Add abs function (enabled in Mongodb library)</a>. */
  @Test void testAbsMin() {
    assertModel(MODEL)
        .query("select abs(min(pop)) from zips")
        .returnsOrdered("EXPR$0=21")
        .queryContains(
            mongoChecker(
                "{$project:{POP:'$pop'}}",
                "{$group:{_id:{},_0:{$min:'$POP'}}}",
                "{$project:{EXPR$0:{$abs:['$_0']}}}"));
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7404">[CALCITE-7404]
   * Incorrect Field Alias in MongoDB project Stage</a>. */
  @Test void testAggFunctionMinFilter() {
    assertModel(MODEL)
        .query("select min(pop>5000) as pop_result from zips")
        .queryContains(
            mongoChecker(
                "{$project:{_0:{$gt:['$pop',{$literal:5000}]}}}",
                "{$group:{_id: {},POP_RESULT:{$min:'$_0'}}}"))
        .returns("POP_RESULT=false\n");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7404">[CALCITE-7404]
   * Incorrect Field Alias in MongoDB project Stage</a>. */
  @Test void testAliasNameOrderBy() {
    assertModel(MODEL)
        .query("select pop as pop_a from zips"
            + " order by pop_a")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project:{POP_A:'$pop'}}",
                "{$sort: {POP_A: 1}}"))
        .returnsOrdered("POP_A=21",
            "POP_A=17522",
            "POP_A=22576");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7404">[CALCITE-7404]
   * Incorrect Field Alias in MongoDB project Stage</a>. */
  @Test void testNameOrderBy() {
    assertModel(MODEL)
        .query("select pop as pop_a from zips"
            + " order by pop")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project:{POP_A:'$pop'}}",
                "{$sort: {POP_A: 1}}"))
        .returnsOrdered("POP_A=21",
            "POP_A=17522",
            "POP_A=22576");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7413">[CALCITE-7413]
   * Add Concat and Substring function (enabled in Mongodb library)</a>. */
  @Test void testConcat() {
    assertModel(MODEL)
        .query("SELECT city || ' ' || state  from zips"
            + " order by pop")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project: {EXPR$0:{$concat:[{$concat:['$city',{$literal: ' '}]},'$state']},POP:'$pop'}}",
                "{$sort:{POP:1}}"))
        .returnsOrdered("EXPR$0=PENTAGON DC",
            "EXPR$0=BRATTLEBORO VT",
            "EXPR$0=RUTLAND VT");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7413">[CALCITE-7413]
   * Add Concat and Substring function (enabled in Mongodb library)</a>. */
  @Test void testAliasNameConcat() {
    assertModel(MODEL)
        .query("SELECT city || ' ' || state AS full_name from zips"
            + " order by pop")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project: {FULL_NAME:{$concat:[{$concat:['$city',{$literal: ' '}]},'$state']},POP:'$pop'}}",
                "{$sort:{POP:1}}"))
        .returnsOrdered("FULL_NAME=PENTAGON DC",
            "FULL_NAME=BRATTLEBORO VT",
            "FULL_NAME=RUTLAND VT");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7413">[CALCITE-7413]
   * Add Concat and Substring function (enabled in Mongodb library)</a>. */
  @Test void testAliasNameMultipleConcat() {
    assertModel(MODEL)
        .query("SELECT city || ',' || ',' || state AS full_name from zips"
            + " order by pop")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project:{FULL_NAME:{$concat:[{$concat:[{$concat:['$city',{$literal:','}]},{$literal:','}]},'$state']},POP:'$pop'}}",
                "{$sort:{POP:1}}"))
        .returnsOrdered("FULL_NAME=PENTAGON,,DC",
            "FULL_NAME=BRATTLEBORO,,VT",
            "FULL_NAME=RUTLAND,,VT");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7413">[CALCITE-7413]
   * Add Concat and Substring function (enabled in Mongodb library)</a>. */
  @Test void testSubstring() {
    assertModel(MODEL)
        .query("SELECT SUBSTRING(city FROM 1 FOR 2) from zips"
            + " order by pop")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project:{EXPR$0:{$substrCP:['$city',{$literal:1},{$literal:2}]},POP:'$pop'}}",
                "{$sort:{POP:1}}"))
        .returnsOrdered("EXPR$0=EN",
            "EXPR$0=RA",
            "EXPR$0=UT");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7413">[CALCITE-7413]
   * Add Concat and Substring function (enabled in Mongodb library)</a>. */
  @Test void testAliasNameSubstring() {
    assertModel(MODEL)
        .query("SELECT SUBSTRING(city FROM 1 FOR 2) AS city_substring from zips"
            + " order by pop")
        .limit(3)
        .queryContains(
            mongoChecker(
                "{$project:{CITY_SUBSTRING:{$substrCP:['$city',{$literal:1},{$literal:2}]},POP:'$pop'}}",
                "{$sort:{POP:1}}"))
        .returnsOrdered("CITY_SUBSTRING=EN",
            "CITY_SUBSTRING=RA",
            "CITY_SUBSTRING=UT");
  }

  /** Test case for
   * <a href="https://issues.apache.org/jira/browse/CALCITE-7673">[CALCITE-7673]
   * MongoDB Adapter can not support LIKE operator</a>. */
  @Test void testLikePrefix() {
    // Test LIKE on state field - matches states starting with 'A'
    assertModel(MODEL)
        .query("select state, city from zips where state like 'A%' order by state")
        .returnsUnordered(
            "STATE=AK; CITY=ANCHORAGE",
            "STATE=AK; CITY=FAIRBANKS",
            "STATE=AK; CITY=JUNEAU",
            "STATE=AL; CITY=CENTER POINT",
            "STATE=AL; CITY=TUSCALOOSA",
            "STATE=AL; CITY=SOUTHSIDE",
            "STATE=AR; CITY=CONWAY",
            "STATE=AR; CITY=GRAVEL RIDGE",
            "STATE=AR; CITY=JONESBORO",
            "STATE=AZ; CITY=MESA",
            "STATE=AZ; CITY=PHOENIX",
            "STATE=AZ; CITY=YUMA");
  }

  /** Test case for LIKE operator with suffix pattern (ends with). */
  @Test void testLikeSuffix() {
    assertModel(MODEL)
        .query("select state, city from zips where city like '%TON' order by state, city")
        .limit(5)
        .returnsOrdered(
            "STATE=DC; CITY=WASHINGTON",
            "STATE=KY; CITY=HATTON",
            "STATE=MA; CITY=BROCKTON",
            "STATE=ME; CITY=LEWISTON",
            "STATE=MN; CITY=NEW BRIGHTON");
  }

  /** Test case for LIKE operator with contains pattern. */
  @Test void testLikeContains() {
    assertModel(MODEL)
        .query("select state, city from zips where city like '%ING%' order by state")
        .limit(5)
        .returnsOrdered(
            "STATE=DC; CITY=WASHINGTON",
            "STATE=MA; CITY=FRAMINGHAM",
            "STATE=MO; CITY=JENNINGS",
            "STATE=MT; CITY=BILLINGS",
            "STATE=NC; CITY=LEXINGTON");
  }

  /** Test case for LIKE operator with single character wildcard. */
  @Test void testLikeSingleChar() {
    // Pattern 'NEW ______' matches cities starting with 'NEW ' followed by exactly 6 characters
    // NEW IBERIA: "NEW " + "IBERIA" (6 chars) = matches
    // NEW ORLEANS: "NEW " + "ORLEANS" (7 chars) = does not match
    // NEW YORK: "NEW " + "YORK" (4 chars) = does not match
    assertModel(MODEL)
        .query("select city, state from zips where city like 'NEW ______' order by city")
        .returnsOrdered(
            "CITY=NEW IBERIA; STATE=LA");
  }

  /** Test case for LIKE operator combined with other filters. */
  @Test void testLikeCombinedWithOtherFilters() {
    assertModel(MODEL)
        .query("select city, state from zips where city like 'L%' and state = 'CA' order by city")
        .returnsOrdered(
            "CITY=LOS ANGELES; STATE=CA");
  }

  /** Test case for LIKE operator verifying the generated MongoDB regex. */
  @Test void testLikeGeneratedRegex() {
    assertModel(MODEL)
        .query("select state from zips where city like 'A%'")
        .queryContains(
            mongoChecker(
                "{$match: {city: {$regex: '^A.*$'}}}",
                "{$project: {STATE: '$state'}}"))
        .returnsUnordered(
            "STATE=AK",
            "STATE=IA",
            "STATE=SC",
            "STATE=SD",
            "STATE=TX");
  }

  /** Test case for LIKE operator with escape character on underscore. */
  @Test void testLikeEscapeUnderscore() {
    // Without escape, '_' matches a single character.
    assertModel(MODEL)
        .query("select city from zips where city like 'BROOKLY_'")
        .returnsUnordered("CITY=BROOKLYN");
    // With escape, '_' is a literal character and does not match BROOKLYN.
    assertModel(MODEL)
        .query("select city from zips where city like 'BROOKLY\\_' ESCAPE '\\'")
        .returnsUnordered();
  }

  /** Test case for LIKE operator with escape character on percent. */
  @Test void testLikeEscapePercent() {
    // Without escape, '%' matches zero or more characters.
    assertModel(MODEL)
        .query("select city from zips where city like 'BROOKLYN%'")
        .returnsUnordered("CITY=BROOKLYN");
    // With escape, '%' is a literal character and does not match BROOKLYN.
    assertModel(MODEL)
        .query("select city from zips where city like 'BROOKLYN\\%' ESCAPE '\\'")
        .returnsUnordered();
  }

  /** Test case for LIKE operator without a default escape character. */
  @Test void testLikeNoDefaultEscape() {
    // Without ESCAPE, '\' is an ordinary character; 'A\%' matches cities
    // starting with 'A%' and should return nothing.
    assertModel(MODEL)
        .query("select city from zips where city like 'A\\%'")
        .returnsUnordered();
  }

  /** Test case for LIKE operator escaping regex special characters. */
  @Test void testLikeRegexSpecialChar() {
    // '.' is an ordinary SQL LIKE character and must be escaped in the
    // generated MongoDB regex; otherwise it would match arbitrary characters.
    assertModel(MODEL)
        .query("select city from zips where city like 'A.B%'")
        .returnsUnordered();
  }

  /** Test case for LIKE operator with a custom escape character. */
  @Test void testLikeCustomEscapeChar() {
    // Use '!' as the escape character. Here '%' is a wildcard.
    assertModel(MODEL)
        .query("select city from zips where city like 'BROOKLYN%' ESCAPE '!'")
        .returnsUnordered("CITY=BROOKLYN");
    // '!%' makes '%' a literal character, so it does not match BROOKLYN.
    assertModel(MODEL)
        .query("select city from zips where city like 'BROOKLYN!%' ESCAPE '!'")
        .returnsUnordered();
  }

  /** Test case for LIKE operator verifying the generated regex with escapes. */
  @Test void testLikeGeneratedRegexWithEscape() {
    assertModel(MODEL)
        .query("select state from zips where city like 'A\\_B\\%C%' ESCAPE '\\'")
        .queryContains(
            mongoChecker(
                "{$match: {city: {$regex: '^A_B%C.*$'}}}",
                "{$project: {STATE: '$state'}}"))
        .returnsUnordered();
  }

  /** Test case for NOT LIKE operator. */
  @Test void testNotLike() {
    assertModel(MODEL)
        .query("select city from zips where city not like 'A%'")
        .returnsCount(144);
  }

  /** Test case for LIKE operator on ITEM (_MAP) access. */
  @Test void testLikeItem() {
    assertModel(MODEL)
        .query("select cast(_MAP['city'] as varchar) from \"mongo_raw\".\"zips\" "
            + "where _MAP['city'] like 'A%'")
        .returnsCount(5);
  }
}
