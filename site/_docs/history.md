---
layout: docs
title: History
permalink: "/docs/history.html"
---

<!--
{% comment %}
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to you under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
{% endcomment %}
-->

For a full list of releases, see
<a href="https://github.com/apache/calcite/tags">github</a>.
Downloads are available on the
[downloads page]({{ site.baseurl }}/downloads/).

<!--

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.44.0">1.44.0</a> / YYYY-MM-DD
{: #v1-44-0}

This release comes x months after [1.43.0](#v1-43-0),
contains contributions from x contributors, and resolves x issues.

Contributors to this release:
x,
y (release manager),
z.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 24;
Guava versions 21.0 to 33.4.8-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-44-0}

#### New features
{: #new-features-1-44-0}

Below some rough guidelines on what to put into this section.

1. Changes that introduce new:
rules, SQL functions, data types, SQL syntax extensions, simplifications,
metadata APIs (BuiltInMetadata), SQL dialects.

2. Big performance improvements.

#### Dependency version upgrade
{: #dependency-1-44-0}

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-44-0}

#### Build and test suite
{: #build-1-44-0}

#### Web site and documentation
{: #site-1-44-0}
-->

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.43.0">1.43.0</a> / 2026-12-30
{: #v1-43-0}

Since [1.42.0](#v1-42-0), 88 contributors have worked on this release.
The [521 commits](https://github.com/apache/calcite/compare/calcite-1.42.0...6a7ca7e516d4873695aa960165ca27fe5f890e9a)
address 459 issues.

Contributors to this release:
1fanwang,
Akash Kumar,
Akshay Kumar Sharma,
Alan Jin,
Aleksandr Efimov,
Alessandro Solimando,
Alexis Cubilla,
Alhuda Khan,
amalsaidov,
Anas Khan,
Andrey Minogin,
Atharv Rastogi,
bibi samina,
Bruno Volpato,
Cancai Cai,
Chris Dennis,
Clay Johnson,
Darpan Lunagariya,
darpan-14,
David Kensche,
Diveyam Mishra,
Dmitry Sysolyatin,
Dongsheng He,
dylanhz,
Francis Chuang,
Frank Chen,
Garik Kalashyan,
Georgii Zemlianyi,
Gian Merlino,
Goncalo Santos,
Greg Knox,
Guanyu Chen,
Guillaume Massé,
Ian Bertolacci,
Ilia Korol,
Iurii Gerzhedovich,
Jarek Potiuk,
Jasmin Trada,
Jeremy Schoemaker,
Jerome Haltom,
Jialiang Liang,
Julian Hyde,
karma,
Keshav Katkar,
Kirill Tkalenko,
Krisztian Kasa,
krooswu,
leishp,
Letian Jiang,
linzch3,
liuzhengri,
Lorand Bendig,
Matthew Bayer,
Michael Braun,
microbluey,
Mihai Budiu,
Niels Pardon,
npaincomplet,
OldTruckDriver,
Rodrigo Setti,
Ruben Quesada Lopez,
Ruikai Shi,
Sai Harsha Vinay Kudikala,
Sean Broeder,
Sergey Nuyanzin,
SeungTaek Lim,
siddiqueirshad,
Silun Dong,
Stamatis Zampetakis,
Steven Phillips,
Suraj Rajan,
Takaaki Nakama,
Terran,
Thomas Rebele,
Tisya Bhatia,
Vadim Lazuk,
Venkata krishnan Sowrirajan,
Vladimir Sitnikov,
Vladislav Pyatkov,
Weihua Zhang,
Weiqing Zhou,
xgbtxy,
Xiaojun Wu,
Yash Limbad,
Yu Xu,
Zhe Hu,
Zhen Chen (Release Manager),
雷书鹏.

Compatibility: The CI test matrix covers Linux (Ubuntu), macOS 15 and Microsoft Windows,
JDK/OpenJDK versions 8, 11, 17, 21 and 24, and
Guava versions 21.0, 27.1-jre, 31.1-jre and 33.4.8-jre.
The build uses JDK 25 to compile for Java 8.
See `gradle.properties` for other software versions.

#### Breaking Changes
{: #breaking-1-43-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5261">CALCITE-5261</a>]
The first parameter of `SqlValidator.declareCursor` has changed from
`SqlSelect` to `SqlNode` to support queries such as `UNION` and `UNION ALL`.
Update overrides to `declareCursor(SqlNode query, SqlValidatorScope scope)`
and recompile callers.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5406">CALCITE-5406</a>]
`SqlSelect.setHints(SqlNodeList)` has been removed. Pass hints to the
`SqlSelect` constructor or use `select.setOperand(11, hints)` to update
an existing `SqlSelect`.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7988">CALCITE-7988</a>]
`AsofJoin` has a new abstract method
`copy(RelTraitSet traitSet, RexNode condition, RexNode matchCondition, RelNode left, RelNode right)`,
which subclasses of `AsofJoin` must implement. `AsofJoin.accept(RexShuttle)` uses it,
and now rewrites the match condition as well as the join condition.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7907">CALCITE-7907</a>]
  Extend `UnionToDistinctRule` to match `Union` instead of `LogicalUnion`.
  The default configuration of `UnionToDistinctRule` (`CoreRules.UNION_TO_DISTINCT`)
  has changed: the rule's matching scope has increased. Projects that need the
  previous behavior can use
  `UnionToDistinctRule.Config.DEFAULT.withOperandFor(LogicalUnion.class)`.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7580">CALCITE-7580</a>]
  Remove Gandiva dependency from Arrow adapter. Arrow adapter projection and
  filter evaluation now run in Java, and the `arrow-gandiva` dependency is no
  longer included in the Arrow module or BOM.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7712">CALCITE-7712</a>]
`ReflectiveSchema.Factory` requires the class operand to explicitly use the new
`ReflectiveSchema.Input` annotation. If the annotation is not present the
creation will fail with `IllegalArgumentException: class X is not annotated @Input`.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7770">CALCITE-7770</a>]
`KafkaTableFactory` row converter operand now requires the presence of a `public`
constructor for instantiating the class.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7773">CALCITE-7773</a>]
`KafkaTableFactory` now validates the `consumer.params` operand at table
creation. Keys whose values name a class the Kafka client would load and
initialize (deserializers, interceptors, metric reporters, partition
assignment strategies, callback handlers, JAAS/security providers, and any
key ending in `.class` or `.classes`) are rejected with `SecurityException`.
`key.deserializer` and `value.deserializer` remain accepted after an
interface check. Set `-Dcalcite.kafka.consumer.params.trusted=true` to
restore the previous forwarding behavior when models are entirely
operator-supplied.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7713">CALCITE-7713</a>]
Class loading from models is disabled by default. Calcite throws a
`SecurityException` unless the class name matches a pattern in the
`calcite.model.classes.allowed` system property. For a JDBC schema in a
model, this check includes the driver that `DriverManager` selects for
`jdbcUrl` when the model omits `jdbcDriver`.
Calcite also builds an inline model for connections that specify `schemaType`
or `schemaFactory` without a model. Allow the specified factory class for
`schemaFactory`, `org.apache.calcite.adapter.jdbc.JdbcSchema$Factory` for
`schemaType=JDBC`, or `org.apache.calcite.schema.impl.AbstractSchema$Factory`
for `schemaType=MAP`.
`CalciteCatalogReader.operatorTable(String...)` checks each class name
against the same allowlist.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7716">CALCITE-7716</a>]
`UUID` values are now ordered as unsigned 128-bit values, as SQL requires.
Previously ordering used `java.util.UUID.compareTo`, which compares each 64-bit
half as a signed value, so `ffffffff-ffff-ffff-ffff-ffffffffffff` sorted below
`00000000-0000-0000-0000-000000000000`. `ORDER BY`, `BETWEEN`, `<`, `<=`, `>`,
`>=`, `MIN` and `MAX` on a `UUID` may therefore give different results. Set
`calcite.uuid.unsigned.comparison` to `false` to restore the previous ordering.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7716">CALCITE-7716</a>]
The runtime and `RexLiteral` representation of a `UUID` is now
`org.apache.calcite.util.UuidValue` rather than `java.util.UUID`.
`JavaTypeFactoryImpl` maps `SqlTypeName.UUID` to `UuidValue`, so generated code
and adapters see a `UuidValue`, and `RexLiteral.getValue` returns one, although
`getValueAs(UUID.class)` still returns a `java.util.UUID`. The `SqlFunctions`
methods `uuidToString` and `uuidToBinary` now take a `UuidValue`, and
`binaryToUuid` returns one.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7727">CALCITE-7727</a>]
Comparing a `UUID` with a character or binary value now converts that value to a
`UUID`, the same direction as comparing a string with a number or a datetime.
Previously the `UUID` was converted to the other operand's type. A value that does not
denote a `UUID` is now an error rather than a comparison that silently fails.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7727">CALCITE-7727</a>]
Converting a string to a `UUID` now follows PostgreSQL: 32 hexadecimal digits of
either case, optionally enclosed in braces, optionally separated by a hyphen
after any complete group of four digits. Forms such as
`123e4567e89b12d3a456426655440000` and `{123e4567-e89b-12d3-a456-426655440000}`
are now accepted. Malformed strings are now rejected instead of being converted
to a different `UUID`; `java.util.UUID.fromString`, used previously, does not
check the width of each group, and turned `1-2-3-4-5` into
`00000001-0002-0003-0004-000000000005`. Converting a binary to a `UUID` now
requires exactly 16 bytes; a longer value used to be truncated. Blanks are not
trimmed.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7860">CALCITE-7860</a>]
The file adapter now dereferences only local `file:` sources by default. Table
`url` operands naming remote URLs (`http`, `https`, `ftp`, ...; including `file://localhost/`,
and `jar:` even when it wraps a local file) are rejected with `IllegalArgumentException`
unless they match the new `calcite.file.urls.allowed` system property. See
[Enabling remote fetches]({{ site.baseurl }}/docs/file_adapter.html#enabling-remote-fetches).

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7760">CALCITE-7760</a>]
The Spark engine now requires the operator-level opt-in system property
`-Dcalcite.enable.spark=true`. The `spark` connection property alone no longer
activates it; a connection using `spark=true` without the opt-in will fail.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7781">CALCITE-7781</a>]
The fallback `SqlDialect` for an unrecognized JDBC product name now doubles
backslashes when quoting string literals, so a value cannot terminate the
literal early on a backend that treats `\` as an in-string escape character
(the MySQL family, among others). Deployments whose unrecognized backend
follows SQL-standard literal lexing may restore the legacy behavior with
`-Dcalcite.sql.dialect.unknown.escapes.backslash=false`; the robust fix is
to add a `SqlDialect` implementation for the product.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7787">CALCITE-7787</a>]
The Geode schema operand `pdxSerializablePackagePath` (honored by `GeodeSchemaFactory`
and `GeodeSimpleSchemaFactory`) now requires the operator-level opt-in system property
`-Dcalcite.geode.pdxSerializablePackagePath.allowed=true`. A model that sets the operand
without the opt-in will fail. Java callers of `GeodeUtils.createClientCache` are unaffected.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7791">CALCITE-7791</a>]
Under the default conformance, `select *` over an aliased UNNEST of single-field
ROW values (plain, `WITH ORDINALITY`, sub-query operand, or MULTISET) now returns
the declared field name instead of the alias: `select * from unnest(cast(array[row(1)]
as row(a integer) array)) as d` returns column `A`, not `D`. `NATURAL JOIN` matches
the field name, and `USING` accepts either the field name or the alias; the alias
still qualifies the field (`d.a`). When the field name is generated (for example
`ROW(1)`), the alias still names the column, as before. Conformances where
`allowAliasUnnestItems` is true, such as `PRESTO` and `BIG_QUERY`, are unaffected.
To keep the alias as the output column name, write `AS d (d)`; a `USING (d)`
join can still refer to the column by the alias, but its output keeps the field name.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7906">CALCITE-7906</a>]
`LikePattern`, which handles the patterns passed to JDBC `DatabaseMetaData` methods such as
`getTables` and `getColumns` and to `Lookup.getNames`, now supports the `_` wildcard (any single
character) as well as `%`, as the JDBC specification requires. Previously `_` matched only itself.
For example, the pattern `EMP_DEPT` now also matches `EMPXDEPT`. To match a literal `_`, escape it
as `\_`. The public method `LikePattern.likeToRegex` has been removed as part of this improvement.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7736">CALCITE-7736</a>]
Calcite annotates nullness with [JSpecify](https://jspecify.dev/) instead of the Checker Framework.
Published modules no longer depend on `org.checkerframework:checker-qual`; they depend on
`org.jspecify:jspecify`, and `calcite-core` and `calcite-linq4j` also depend on the new
`calcite-annotations` artifact. Code that imports `org.checkerframework` annotations and got
`checker-qual` only through Calcite must declare that dependency itself.
Kotlin 2.1 and later read JSpecify annotations strictly by default, so Kotlin code that passes `null` to a
parameter Calcite does not declare `@Nullable`, or assigns a result Calcite declares `@Nullable` to a
non-null type, no longer compiles; `-Xjspecify-annotations=warn` turns these errors into warnings.
A class that overrides `ExtendedEnumerable.correlateJoin` must declare the parameter as
`Function2<TSource, ? super @Nullable TInner, TResult>`.
Erased method descriptors are unchanged, so code compiled against 1.42.0 still links.

#### New features
{: #new-features-1-43-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-739">CALCITE-739</a>] Recognize more common factors in `RexUtil.pullFactors`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4597">CALCITE-4597</a>] Allow relational expressions with zero output fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5168">CALCITE-5168</a>] Allow `AS` after a parenthesized `JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5345">CALCITE-5345</a>] Pull up constants that require a cast in `UnionPullUpConstantsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5406">CALCITE-5406</a>] Support PostgreSQL's `SELECT DISTINCT ON`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5696">CALCITE-5696</a>] Allow a trailing comma in the `SELECT` list in the Babel parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6036">CALCITE-6036</a>] Support `WITHIN GROUP (ORDER BY x) OVER (PARTITION BY y)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6242">CALCITE-6242</a>] Extend support for capturing variables in lambda expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6512">CALCITE-6512</a>] Support the `List` type in the Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6537">CALCITE-6537</a>] Allow `GROUPING SETS` to include unaggregated rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6767">CALCITE-6767</a>] Implement `PERCENTILE_CONT` and `PERCENTILE_DISC` in the enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6787">CALCITE-6787</a>] Remove redundant `IS NOT NULL` predicates during simplification
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7028">CALCITE-7028</a>] Implement SQL pipe syntax
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7124">CALCITE-7124</a>] Push aggregate `FILTER` clauses down to the underlying database in the JDBC adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7242">CALCITE-7242</a>] Add a rule to eliminate `LITERAL_AGG` for databases that do not support it
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7304">CALCITE-7304</a>] Simplify `FLOOR` and `CEIL` with the `WEEK` time unit
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7341">CALCITE-7341</a>] Trim fields in scalar sub-queries in `RelFieldTrimmer`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7364">CALCITE-7364</a>] Support `ROW(T.* EXCLUDE cols)` for nested `ROW` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7493">CALCITE-7493</a>] Simplify aggregates such as `STDDEV_POP` and `STDDEV` over grouping keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7510">CALCITE-7510</a>] Extend support for `UPDATE`, `DELETE` and `INSERT` in `EnumerableTableModify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7541">CALCITE-7541</a>] Support binary types in the Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7592">CALCITE-7592</a>] Allow expressions in `FETCH`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7594">CALCITE-7594</a>] Support `GROUP BY ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7595">CALCITE-7595</a>] Support `FILTER` with window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7597">CALCITE-7597</a>] Support `ORDER BY ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7599">CALCITE-7599</a>] Allow numeric literals as values in key-value hints
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7603">CALCITE-7603</a>] Allow `ROW` constructors to name fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7604">CALCITE-7604</a>] Add a rule to pull `GROUP BY` above a `JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7608">CALCITE-7608</a>] Support pass-through fields in `Uncollect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7618">CALCITE-7618</a>] Push filters down to CSV tables in the file adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7623">CALCITE-7623</a>] Support anti joins in `SemiJoinProjectTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7631">CALCITE-7631</a>] Introduce a composable `RexImplementorTable` SPI for operator code generation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7639">CALCITE-7639</a>] Add the bitwise right shift operator `>>` and the `RIGHTSHIFT` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7647">CALCITE-7647</a>] Support `SELECT *` with `GROUP BY ALL` and `ORDER BY ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7657">CALCITE-7657</a>] Apply the absorption law to simplify boolean expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7662">CALCITE-7662</a>] Allow expressions in `OFFSET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7669">CALCITE-7669</a>] Support Trino's `UNNEST` semantics in `Uncollect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7670">CALCITE-7670</a>] Support `LEFT JOIN UNNEST` in `Uncollect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7672">CALCITE-7672</a>] Extend `PruneEmptyRules` to prune an empty `Calc`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7673">CALCITE-7673</a>] Support `LIKE` in the MongoDB adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7688">CALCITE-7688</a>] Allow scalar sub-queries in table function arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7697">CALCITE-7697</a>] Simplify window `PARTITION BY` and `ORDER BY` keys in `RelBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7701">CALCITE-7701</a>] Support `IGNORE NULLS` for `FIRST_VALUE` and `LAST_VALUE` in the enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7711">CALCITE-7711</a>] Add a rule to convert a left or right outer join with `IS NULL` to an anti join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7722">CALCITE-7722</a>] Simplify `IS [NOT] NULL` on safe operators with unsafe operands in `RexSimplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7732">CALCITE-7732</a>] Make `TABLE` optional for `LATERAL` table function calls
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7747">CALCITE-7747</a>] Simplify `SEARCH` on literals with multiple search points in `RexSimplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7755">CALCITE-7755</a>] Implement IEJoin for inequality joins in the enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7758">CALCITE-7758</a>] Remove redundant `IS NOT NULL` checks on expressions in conjunctions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7782">CALCITE-7782</a>] Avoid quadratic validation time for large arrays of strings
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7783">CALCITE-7783</a>] Speed up `deepEquals` and `deepHashCode` for `LogicalUnion`, `LogicalIntersect` and `LogicalMinus`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7794">CALCITE-7794</a>] Reduce the work `HepPlanner` performs on each rule application attempt
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7814">CALCITE-7814</a>] Support the SQL-standard `CYCLE` clause in recursive common table expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7815">CALCITE-7815</a>] Support the SQL-standard `SEARCH` clause in recursive common table expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7835">CALCITE-7835</a>] Simplify `LEAD` and `LAG` with a zero offset
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7843">CALCITE-7843</a>] Support `Window` in `RelMdExpressionLineage`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7867">CALCITE-7867</a>] Avoid cubic simplification time for long `IN` and `NOT IN` lists in `RexSimplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7912">CALCITE-7912</a>] Prune `UNION ALL` branches that cannot affect an enclosing aggregate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7916">CALCITE-7916</a>] Preserve input predicates through `Window`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7946">CALCITE-7946</a>] Add the `GEOGRAPHY` type and structural accessors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7953">CALCITE-7953</a>] Speed up `RelBuilder.fields` when resolving many fields by name
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8022">CALCITE-8022</a>] Add `WindowToAggregateJoinRule` to rewrite window aggregates over whole partitions as aggregates and joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8066">CALCITE-8066</a>] Avoid quadratic growth when simplifying a boolean `CASE` with many equality tests on a nullable operand
* Allow top-level explicit table references such as `TABLE emp`

#### Dependency version upgrade
{: #dependency-1-43-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4949">CALCITE-4949</a>] Remove the test-only Elasticsearch Painless dependency from the BOM
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7539">CALCITE-7539</a>] Upgrade the Arrow adapter dependencies to 16.0.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7577">CALCITE-7577</a>] Upgrade Log4j from 2.17.1 to 2.25.4
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7580">CALCITE-7580</a>] Remove the Gandiva dependency from the Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7738">CALCITE-7738</a>] Upgrade Jackson from 2.18.6 to 2.22.2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7804">CALCITE-7804</a>] Upgrade Avatica to 1.29.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8025">CALCITE-8025</a>] Upgrade Avatica to 1.30.0

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-43-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2136">CALCITE-2136</a>] Fix incorrect plans generated by `SubQueryRemoveRule.Project`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2659">CALCITE-2659</a>] Improve plans for natural left and right joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3767">CALCITE-3767</a>] Prevent `AssertionError` for `SqlBinaryStringLiteral` in `TABLESAMPLE SUBSTITUTE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4353">CALCITE-4353</a>] Expand `ORDER BY` expressions that use the dot operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4498">CALCITE-4498</a>] Infer the correct field types for `CASE` with a `NULL` branch and `ROW` branches
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4542">CALCITE-4542</a>] Improve plan selection with `TopDownRuleDriver` enabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4543">CALCITE-4543</a>] Preserve fractional seconds in interval literals with scale greater than 3
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4581">CALCITE-4581</a>] Include table hints in the digest of `TableScan`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4592">CALCITE-4592</a>] Populate the correlation context in `RelToSqlConverter.visit(Join)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4596">CALCITE-4596</a>] Handle empty record types in `RelFieldTrimmer.trimFields`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4611">CALCITE-4611</a>] Resolve ambiguous columns when a table function has the same column name in its input and output
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4693">CALCITE-4693</a>] Preserve rows when decorrelating an inner `LATERAL` join over an aggregate without `GROUP BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4922">CALCITE-4922</a>] Resolve unqualified common columns in `ORDER BY` after `JOIN ... USING` or `NATURAL JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4985">CALCITE-4985</a>] Support prepared statements with bind variables in the Elasticsearch adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5101">CALCITE-5101</a>] Fix `LISTAGG` with `DISTINCT` and `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5121">CALCITE-5121</a>] Rethrow `RuntimeException` as `SQLException` in `Driver.onConnectionInit`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5261">CALCITE-5261</a>] Validate `UNION` and `UNION ALL` inside `CURSOR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5285">CALCITE-5285</a>] Avoid redundant transformations in `CalcReduceExpressionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5589">CALCITE-5589</a>] Allow `ElasticsearchFilterRule` to filter aggregate queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5845">CALCITE-5845</a>] Avoid stack overflow when converting very large predicates to relational expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5847">CALCITE-5847</a>] Decorrelate `CROSS JOIN UNNEST` in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5907">CALCITE-5907</a>] Preserve the boolean result type when simplifying comparisons with boolean literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5929">CALCITE-5929</a>] Include constant values in `LogicalWindow` plans
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5973">CALCITE-5973</a>] Improve DDL parser error messages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5987">CALCITE-5987</a>] Preserve literal type information in `SqlImplementor`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5998">CALCITE-5998</a>] Prevent out-of-bounds access in `SAFE_OFFSET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6002">CALCITE-6002</a>] Fix unparsing of `CONTAINS_SUBSTR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6059">CALCITE-6059</a>] Handle negative zero correctly in the optimizer
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6068">CALCITE-6068</a>] Preserve whitespace in filter values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6087">CALCITE-6087</a>] Fix `EnumerableSortedAggregate` results for empty inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6089">CALCITE-6089</a>] Prevent `ClassCastException` when `EnumerableSortedAggregate` casts keys to `FlatLists.ComparableList`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6091">CALCITE-6091</a>] Avoid truncating `CHAR` values in arrays or maps when `CASE` contains `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6104">CALCITE-6104</a>] Evaluate aggregate functions that reference outer columns in the outer query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6126">CALCITE-6126</a>] Fix return type validation for `OVER`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6245">CALCITE-6245</a>] Support named arguments for scalar and aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6284">CALCITE-6284</a>] Prevent `ClassCastException` during invalid conversions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6344">CALCITE-6344</a>] Correct quoting for arrays and the item operator in the ANSI SQL dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6393">CALCITE-6393</a>] Fix invalid bytecode in `SqlFunctions`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6451">CALCITE-6451</a>] Improve nullability inference for `Intersect` and `Minus`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6648">CALCITE-6648</a>] Fix type validation for `IGNORE NULLS` and `RESPECT NULLS` in window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6743">CALCITE-6743</a>] Make type inference for `ARRAY_INSERT` consistent
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6753">CALCITE-6753</a>] Keep method calls inside `try` blocks in `DeterministicCodeOptimizer`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6792">CALCITE-6792</a>] Read `NaN` and infinity values written by `RelJsonWriter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6823">CALCITE-6823</a>] Fix `CHAR` to integer conversion in `SubstitutionVisitor`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7063">CALCITE-7063</a>] Infer the correct type for `CONCAT_FUNCTION` with `BINARY` arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7084">CALCITE-7084</a>] Validate `JOIN ... USING` when identifier expansion is disabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7206">CALCITE-7206</a>] Avoid duplicate `compare(Object, Object)` bridge methods in the enumerable merge join comparator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7263">CALCITE-7263</a>] Combine `RexSimplify.simplifyIsNull` and `simplifyIsNotNull`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7269">CALCITE-7269</a>] Validate lambda parameters with struct types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7334">CALCITE-7334</a>] Fix Java code generation for scalar sub-queries in the `SELECT` list
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7340">CALCITE-7340</a>] Check correlation ID invariants in relational plans
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7405">CALCITE-7405</a>] Process correlations before building projections in `SqlToRelConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7439">CALCITE-7439</a>] Avoid ambiguous `GROUP BY` clauses after rewriting `LEFT JOIN ... USING` as a semi join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7440">CALCITE-7440</a>] Resolve correlation variables in projections after semi-join rewrites in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7451">CALCITE-7451</a>] Avoid `REINTERPRET` in logical plans
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7487">CALCITE-7487</a>] Handle zero-column join inputs in `ProjectJoinTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7488">CALCITE-7488</a>] Preserve row types when pushing expressions with nullability-narrowing casts through outer joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7505">CALCITE-7505</a>] Alias the outer relation for correlated sub-queries in `Filter` in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7529">CALCITE-7529</a>] Preserve sub-millisecond precision when casting between literals and `TIME` or `TIMESTAMP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7540">CALCITE-7540</a>] Resolve correlated outer references in `HAVING` in grouped sub-queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7542">CALCITE-7542</a>] Fix `RexCall.isAlwaysTrue` and `isAlwaysFalse` for casts from boolean to non-boolean types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7543">CALCITE-7543</a>] Preserve `variablesSet` for right and full joins in `RelBuilder.join`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7546">CALCITE-7546</a>] Avoid `NullPointerException` on aliased `UNNEST` when `allowAliasUnnestItems` is enabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7547">CALCITE-7547</a>] Allow field access through an `UNNEST` alias in `BIG_QUERY` conformance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7548">CALCITE-7548</a>] Make `ConditionalExpression.expressionList` public
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7550">CALCITE-7550</a>] Parenthesize `EXISTS` sub-queries when unparsing `UPDATE` and `DELETE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7554">CALCITE-7554</a>] Make `NlsString.compareTo` consistent with `equals` and `hashCode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7555">CALCITE-7555</a>] Distinguish search arguments with different `nullAs` values in `Sarg.compareTo`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7556">CALCITE-7556</a>] Remove empty key buckets in `NameMultimap.remove`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7557">CALCITE-7557</a>] Handle negative counts consistently in `ListEnumerable.take` and `skip`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7558">CALCITE-7558</a>] Distinguish aggregates with the same name in `Lattice.Measure.compareTo`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7559">CALCITE-7559</a>] Reject unknown time zones in `SqlParserUtil.parseTimeTzLiteral`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7560">CALCITE-7560</a>] Reject unknown time zones in `SqlFunctions.DateParseFunction.parseTimestamp`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7562">CALCITE-7562</a>] Preserve `CAST` in `IN` expressions when type coercion is disabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7563">CALCITE-7563</a>] Fix casts to `VARCHAR` without a precision in the Oracle dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7565">CALCITE-7565</a>] Parse `TRIM` without `FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7567">CALCITE-7567</a>] Preserve precision when inferring a common type for `TIMESTAMP` and `TIMESTAMP_LTZ`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7574">CALCITE-7574</a>] Avoid invalid field indexes when decorrelating scalar sub-queries with aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7575">CALCITE-7575</a>] Parse unparsed polymorphic table functions with multiple table arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7578">CALCITE-7578</a>] Handle an empty `ESCAPE` string in `LIKE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7581">CALCITE-7581</a>] Allow subclasses to override `RelDataTypeFactoryImpl.createStructType(List)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7582">CALCITE-7582</a>] Use SQL type names in validation errors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7583">CALCITE-7583</a>] Correct `UNNEST` results for multiple array arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7584">CALCITE-7584</a>] Fix decorrelation of `LATERAL` sub-queries with window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7585">CALCITE-7585</a>] Parenthesize `EXISTS` predicates in the `ON` clause when unparsing `MERGE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7587">CALCITE-7587</a>] Preserve `RexOver` nullability when decorrelating scalar sub-queries with `ROW_NUMBER`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7588">CALCITE-7588</a>] Handle wildcard characters in `LIKE` escape strings
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7589">CALCITE-7589</a>] Fix `JOIN ... USING` with type coercion disabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7590">CALCITE-7590</a>] Include the window function name in errors for missing `OVER` clauses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7596">CALCITE-7596</a>] Rewrite window `ORDER BY` clauses in correlated sub-queries in `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7598">CALCITE-7598</a>] Handle `HAVING empno BETWEEN NULL AND NULL` without a compiler crash
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7600">CALCITE-7600</a>] Quote the `PARSE_URL` key before building the query pattern
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7601">CALCITE-7601</a>] Prevent external entity expansion in `ST_GeomFromGML`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7602">CALCITE-7602</a>] Preserve column names in `ROW(*)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7606">CALCITE-7606</a>] Infer column names from `ROW` field names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7607">CALCITE-7607</a>] Fix implicit narrowing casts in DML target column assignments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7614">CALCITE-7614</a>] Resolve unqualified array paths rooted in structs in `UNNEST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7615">CALCITE-7615</a>] Accept `NULL` arguments in `MAP_CONCAT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7616">CALCITE-7616</a>] Match only logical projects in `ProjectToLogicalProjectAndWindowRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7617">CALCITE-7617</a>] Improve type safety in `RelJson` using generics
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7619">CALCITE-7619</a>] Fix simplification of `IS FALSE` for nullable operands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7620">CALCITE-7620</a>] Correct the results of `FILTER` in window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7622">CALCITE-7622</a>] Skip anti, semi and left mark joins in `JoinProjectTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7624">CALCITE-7624</a>] Support `BigDecimal` values for `FETCH` and `OFFSET` in the enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7626">CALCITE-7626</a>] Pass user-specified `JAVA_OPTS` to `sqlline` and `sqlsh`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7628">CALCITE-7628</a>] Fix `MINUS` and `INTERSECT` with three or more inputs in the interpreter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7630">CALCITE-7630</a>] Parenthesize nested `BETWEEN` expressions on the left of `BETWEEN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7632">CALCITE-7632</a>] Replace `Stack` with `ArrayDeque` in `Pattern` and `TopDownRuleDriver`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7634">CALCITE-7634</a>] Fix `JoinExpandOrToUnionRule` for non-equi predicates referencing both join inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7635">CALCITE-7635</a>] Make simplification of conjunctions of comparisons independent of term order
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7636">CALCITE-7636</a>] Preserve rows when a materialized view filter accepts nulls during union rewriting
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7638">CALCITE-7638</a>] Preserve rows when a right-side filter in `MINUS` evaluates to `UNKNOWN` in `SetOpToFilterRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7640">CALCITE-7640</a>] Execute aggregate functions from a custom `RexImplementorTable` in the enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7641">CALCITE-7641</a>] Handle `UnionRewritingPullProgram` in materialized view rules with `HepPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7642">CALCITE-7642</a>] Avoid duplicate aliases for derived relations in case-insensitive SQL dialects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7643">CALCITE-7643</a>] Preserve `FILTER` on `MIN` and `MAX` in `AggregateMinMaxToLimitRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7644">CALCITE-7644</a>] Preserve expressions in window `ORDER BY` clauses when unparsing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7645">CALCITE-7645</a>] Preserve `FILTER` on child aggregates in `AggregateUnionTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7646">CALCITE-7646</a>] Handle nested field access in `CorrelateProjectExtractor`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7652">CALCITE-7652</a>] Unparse casts to `TIMESTAMP` as casts to `DATETIME2` in the SQL Server dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7653">CALCITE-7653</a>] Fix Java code generation for `ARRAY[NULL]`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7654">CALCITE-7654</a>] Fix field access in lambda expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7655">CALCITE-7655</a>] Preserve sub-queries when grouping by window function results in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7656">CALCITE-7656</a>] Fix the inferred result type of `VAR_SAMP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7658">CALCITE-7658</a>] Accept `CAST(ARRAY() AS ROW(x INT) ARRAY)` during type checking
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7659">CALCITE-7659</a>] Add `AggregateCall.withFunction`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7660">CALCITE-7660</a>] Fix unparsing of `SqlSetSemanticsTableOperator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7661">CALCITE-7661</a>] Preserve shared correlation constraints across inner join inputs in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7663">CALCITE-7663</a>] Disambiguate columns in `RelToSqlConverter` when expanding `SELECT *` over a join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7665">CALCITE-7665</a>] Convert multi-value `NOT IN` to a conjunction of inequalities in `SqlToRelConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7666">CALCITE-7666</a>] Reuse regular expression caches in `RexInterpreter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7667">CALCITE-7667</a>] Improve string literal encoding in pushdown translators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7668">CALCITE-7668</a>] Escape quotes in MongoDB field references
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7671">CALCITE-7671</a>] Fix type checking of nested lambdas in `EXISTS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7677">CALCITE-7677</a>] Fix runtime casts between `ROW` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7678">CALCITE-7678</a>] Correct runtime equality comparisons for `ROW` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7679">CALCITE-7679</a>] Avoid unsupported `GROUP BY` literals hidden by nested projections in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7681">CALCITE-7681</a>] Preserve parentheses around compound interval expressions in `SqlDatetimeSubtractionOperator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7682">CALCITE-7682</a>] Allow `SESSION` without the optional key descriptor at runtime
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7683">CALCITE-7683</a>] Correct `SESSION` results in `SessionizationEnumerator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7684">CALCITE-7684</a>] Handle null timestamps in hopping and tumbling windows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7686">CALCITE-7686</a>] Keep named arguments distinct from column references
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7687">CALCITE-7687</a>] Correct column references in aggregate selectivity estimates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7689">CALCITE-7689</a>] Make `MAP` equality independent of insertion order
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7690">CALCITE-7690</a>] Fix a cast failure when running `DELETE` on a single-column table
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7691">CALCITE-7691</a>] Handle null timestamps in the `SESSION` table function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7692">CALCITE-7692</a>] Fix `FLOOR` and `CEIL` on intervals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7693">CALCITE-7693</a>] Move MongoDB's `LIKE` pattern conversion into `runtime.Like`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7695">CALCITE-7695</a>] Make `COVAR` and `REGR` results nullable when either argument is nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7696">CALCITE-7696</a>] Derive the `COVAR` result type from both arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7698">CALCITE-7698</a>] Fix decorrelation of correlated sub-queries with outer joins in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7699">CALCITE-7699</a>] Validate `ARRAY_INSERT` when the first argument is not an array constructor
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7702">CALCITE-7702</a>] Fix `JoinAggregateTransposeRule` for an aggregate with empty input and an empty grouping set
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7704">CALCITE-7704</a>] Fix code generation for `ARRAY_INSERT` on nested arrays
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7705">CALCITE-7705</a>] Account for nullable results in `LISTAGG`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7706">CALCITE-7706</a>] Account for the nullability of the second argument of `ARG_MIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7712">CALCITE-7712</a>] Require `@ReflectiveSchema.Input` on classes used by `ReflectiveSchema.Factory`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7713">CALCITE-7713</a>] Add an allowlist for model classes in `ClassNameFilter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7716">CALCITE-7716</a>] Use unsigned ordering for `UUID` comparisons and ranges
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7717">CALCITE-7717</a>] Add `Collect.isValid` to check type invariants
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7718">CALCITE-7718</a>] Fix compilation of lambdas that capture `ROW` fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7719">CALCITE-7719</a>] Support field access on `ROW` array elements produced by a sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7720">CALCITE-7720</a>] Fix code generation for scalar sub-queries returning `ROW ARRAY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7721">CALCITE-7721</a>] Avoid `NullPointerException` when casting an element of a `ROW ARRAY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7723">CALCITE-7723</a>] Fix assertion failures in `Collect` with `ROW` results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7724">CALCITE-7724</a>] Resolve overloaded operators when `getFunctionKind` remaps their kind in `SqlUtil.lookupSubjectRoutines`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7725">CALCITE-7725</a>] Account for exceptions from checked arithmetic when simplifying expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7726">CALCITE-7726</a>] Validate identifiers in `MemberExpression` and `ParameterExpression`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7727">CALCITE-7727</a>] Fix implicit conversions and validation of strings and binary values in `UUID` comparisons
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7728">CALCITE-7728</a>] Account for expression safety in linq4j simplification
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7729">CALCITE-7729</a>] Preserve expressions that can throw in `BlockBuilder.optimize`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7731">CALCITE-7731</a>] Limit expansion of `DECIMAL` literals in plain notation during parsing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7733">CALCITE-7733</a>] Validate identifiers and escape `LOAD` paths in Pig Latin scripts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7734">CALCITE-7734</a>] Resolve unqualified columns in `MATCH_RECOGNIZE` clauses `MEASURES` and `DEFINE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7740">CALCITE-7740</a>] Avoid content-dependent errors in `ModelHandler`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7741">CALCITE-7741</a>] Register the correct types for outer join inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7743">CALCITE-7743</a>] Support hints in `RelJson`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7744">CALCITE-7744</a>] Fix `ORDER BY` on an aggregate when a column alias shadows its argument
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7749">CALCITE-7749</a>] Improve diagnostics for mixed `CHARACTER` and `BINARY` arguments to `CONCAT` and related operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7750">CALCITE-7750</a>] Limit expansion of `DECIMAL` literals in `Primitive.checkOverflow`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7753">CALCITE-7753</a>] Handle nested correlates that reuse a correlation ID in `CorrelateProjectExtractor`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7756">CALCITE-7756</a>] Fix unparsing of `VARCHAR` without a precision in `MssqlSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7760">CALCITE-7760</a>] Require explicit opt-in to enable the Spark engine
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7761">CALCITE-7761</a>] Preserve `OFFSET` and `FETCH` when rewriting outer `ORDER BY` clauses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7762">CALCITE-7762</a>] Correct ranges and bound expansion of sub-day predicates in `DateRangeRules`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7763">CALCITE-7763</a>] Handle `TABLE t ORDER BY c` and outer `ORDER BY` clauses on parenthesized queries with `LIMIT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7766">CALCITE-7766</a>] Preserve nullability for right joins in `JoinPushTransitivePredicatesRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7768">CALCITE-7768</a>] Allow `SqlDialect` to unparse `UUID` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7770">CALCITE-7770</a>] Validate the row converter constructor in `KafkaTableFactory`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7772">CALCITE-7772</a>] Defer UDF class initialization until after validation in `ModelHandler.addFunctions`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7773">CALCITE-7773</a>] Validate class names in Kafka's `consumer.params` operand
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7774">CALCITE-7774</a>] Avoid constant `GROUP BY` keys when generating SQL for SQL Server in the JDBC adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7776">CALCITE-7776</a>] Include the ordinality column in `UNNEST WITH ORDINALITY` on values of type `ANY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7777">CALCITE-7777</a>] Fix SQL Server string concatenation in the JDBC adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7779">CALCITE-7779</a>] Preserve query semantics in `FilterAggregateTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7780">CALCITE-7780</a>] Avoid redundant map lookups
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7781">CALCITE-7781</a>] Improve identifier and literal handling in SQL dialects and adapters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7784">CALCITE-7784</a>] Parse `ROW(CASE ...)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7787">CALCITE-7787</a>] Require explicit opt-in for the Geode `pdxSerializablePackagePath` operand
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7790">CALCITE-7790</a>] Use the shared XML parser and restrict external access in `XMLTRANSFORM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7791">CALCITE-7791</a>] Preserve field names when aliasing `UNNEST` on an array of single-field rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7792">CALCITE-7792</a>] Preserve `SqlAdvisorValidator` hints and prevent stack overflow after namespace validation fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7793">CALCITE-7793</a>] Translate aggregate predicates to input columns in `RelMdDistinctRowCount`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7795">CALCITE-7795</a>] Preserve `SemanticTable` filter requirements across query rewrites
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7811">CALCITE-7811</a>] Correct the implication check for `NOT(x = a)` and `x = a OR x = b` in `RexImplicationChecker`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7817">CALCITE-7817</a>] Preserve left rows with null keys in enumerable merge anti joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7818">CALCITE-7818</a>] Preserve rows when extracting Druid intervals from mixed `OR` predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7819">CALCITE-7819</a>] Track table references in `TableFunctionScan` with relational inputs in `RelMdTableReferences`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7821">CALCITE-7821</a>] Prevent a crash in `SqlToRelConverter` on correlated queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7825">CALCITE-7825</a>] Track tables in `RexSubQuery` and `Correlate` in `RelMdTableReferences`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7826">CALCITE-7826</a>] Compare decimals of different scales correctly with `IS NOT DISTINCT FROM` in the enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7828">CALCITE-7828</a>] Return a row for the empty grouping set on empty input
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7830">CALCITE-7830</a>] Fix `UPDATE` when the type of a `SET` value differs from the target column type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7831">CALCITE-7831</a>] Fix compilation of `CAST(ARRAY[ROW(1)] AS ROW(a INTEGER) ARRAY)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7833">CALCITE-7833</a>] Preserve outer joins in `MULTI_JOIN_OPTIMIZE_BUSHY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7834">CALCITE-7834</a>] Correct nullability inference for `LAG` and `LEAD`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7836">CALCITE-7836</a>] Fix array functions on `ROW` elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7837">CALCITE-7837</a>] Support `ROW` elements in `ARRAY_MIN`, `ARRAY_MAX` and `SORT_ARRAY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7838">CALCITE-7838</a>] Disable nested aggregations in `HsqldbSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7839">CALCITE-7839</a>] Correct the result of `CAST(CAST(0 AS TINYINT) AS BOOLEAN)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7840">CALCITE-7840</a>] Represent `REAL` literals with reduced precision
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7842">CALCITE-7842</a>] Correct multiset operations on `ROW` elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7844">CALCITE-7844</a>] Use integral digits when reducing the scale of decimal division
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7845">CALCITE-7845</a>] Resolve overloaded scalar and table functions with both concrete and `ANY` parameter types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7846">CALCITE-7846</a>] Correct set operations on single-column table functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7847">CALCITE-7847</a>] Preserve `MULTISET` types and `ROW` nullability when coercing comparison operands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7851">CALCITE-7851</a>] Fix column references in `AggregateJoinTransposeRule` when an aggregate argument is a unique input's grouping key
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7852">CALCITE-7852</a>] Allow Geode schemas to omit `pdxSerializablePackagePath`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7853">CALCITE-7853</a>] Handle zero-argument lambdas in `FunctionExpression.getFunction`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7854">CALCITE-7854</a>] Handle missing input distribution traits in `FilterProjectTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7856">CALCITE-7856</a>] Resolve target columns in correlated sub-queries in `MERGE ... UPDATE SET` when source columns share a name
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7858">CALCITE-7858</a>] Reject non-comparable keys in `ARG_MIN`, `ARG_MAX`, `MIN_BY` and `MAX_BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7859">CALCITE-7859</a>] Fix sub-query expansion in `MERGE ... UPDATE SET` in `SqlToRelConverter.convertMerge`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7860">CALCITE-7860</a>] Restrict remote URL access in the file adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7862">CALCITE-7862</a>] Support `ARRAY`, `MAP` and `ROW` keys in `ARG_MIN` and `ARG_MAX`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7864">CALCITE-7864</a>] Handle null `ORDER BY` keys in `RANGE` window frames
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7865">CALCITE-7865</a>] Trim strings consistently in casts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7866">CALCITE-7866</a>] Reject Java-specific syntax when casting strings to SQL types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7870">CALCITE-7870</a>] Preserve casts that change semantics in `RexSimplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7872">CALCITE-7872</a>] Avoid deadlock during concurrent initialization of `RelCollations` and `RelCollationImpl`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7873">CALCITE-7873</a>] Fix compilation of correlated sub-queries in join conditions with `expand=true`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7874">CALCITE-7874</a>] Preserve the `MATCH_CONDITION` of an `ASOF JOIN` in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7877">CALCITE-7877</a>] Fix `EnumerableDefaults.asOrderedQueryable` for inputs that do not implement `OrderedQueryable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7879">CALCITE-7879</a>] Avoid copying unchanged `SqlNodeList` instances in `SqlShuttle`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7880">CALCITE-7880</a>] Use the common column type for unqualified `JOIN ... USING` columns to avoid arithmetic overflow
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7882">CALCITE-7882</a>] Preserve correlations when a `JOIN` condition contains an uncorrelated sub-query followed by a correlated `EXISTS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7883">CALCITE-7883</a>] Preserve outer qualifiers in `RelToSqlConverter.visitAntiOrSemiJoin` for `INTERSECT` and `EXCEPT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7885">CALCITE-7885</a>] Keep distinct correlation fields separate in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7886">CALCITE-7886</a>] Fix expansion of `IN` sub-queries with `ROW` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7887">CALCITE-7887</a>] Handle sub-queries inside window functions in `SubQueryRemoveRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7890">CALCITE-7890</a>] Check simple identifiers in `SqlDescriptorOperator.checkOperandTypes`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7891">CALCITE-7891</a>] Clarify validation errors for qualified names in `DESCRIPTOR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7894">CALCITE-7894</a>] Compare all fields of rows in quantified comparisons with `SOME` and `ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7899">CALCITE-7899</a>] Bind outer correlation variables to the correct input in `SubQueryRemoveRule` for projections with multiple sub-queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7900">CALCITE-7900</a>] Prevent a crash on `DISTINCT ON` queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7901">CALCITE-7901</a>] Keep `EXCEPT ALL` separate from an enclosing `EXCEPT DISTINCT` in `UnionMergeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7902">CALCITE-7902</a>] Fix planning failures in `JoinAssociateRule` with `calcite.enable.join.commute=true`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7904">CALCITE-7904</a>] Fix `SingleValuesOptimizationRules` for as-of, semi and left as-of joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7905">CALCITE-7905</a>] Check hint names and options for block comment delimiters in `AnsiSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7906">CALCITE-7906</a>] Support the `_` wildcard and speed up matching of `%` in `LikePattern`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7907">CALCITE-7907</a>] Extend `UnionToDistinctRule` to match `Union`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7908">CALCITE-7908</a>] Apply the model class name filter to JDBC drivers selected automatically from `jdbcUrl`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7909">CALCITE-7909</a>] Fix `ProjectSetOpTransposeRule` for `EXCEPT ALL` and `INTERSECT ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7910">CALCITE-7910</a>] Preserve the `StructKind` of nested `ROW` types in `Minus` and `Intersect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7911">CALCITE-7911</a>] Correct join precedence when parsing `FROM a, b JOIN c`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7915">CALCITE-7915</a>] Recognize `IS NOT DISTINCT FROM` as a correlation equality in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7917">CALCITE-7917</a>] Avoid negative size estimates for character and binary types with unspecified precision in `RelMdSize`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7919">CALCITE-7919</a>] Fix enumerable comparators for `ROW`, `ARRAY`, `MULTISET` and `MAP` keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7923">CALCITE-7923</a>] Prevent index overflow in `SUBSTRING` on binary values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7926">CALCITE-7926</a>] Fix `SUBSTRING_INDEX` for negative counts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7929">CALCITE-7929</a>] Preserve uncorrelated `EXISTS` when decorrelating a query that also contains a correlated sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7930">CALCITE-7930</a>] Preserve empty grouping sets on empty input in correlated sub-queries with `ROLLUP` or `GROUPING SETS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7931">CALCITE-7931</a>] Fix decorrelation of `GROUPING SETS` with constant keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7932">CALCITE-7932</a>] Prevent a validator crash on `INTERSECT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7933">CALCITE-7933</a>] Fix compilation of correlated sub-queries containing lambdas that capture columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7934">CALCITE-7934</a>] Correct column ordinals in aggregate uniqueness metadata
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7938">CALCITE-7938</a>] Avoid collation mismatches in `AggregateRemoveRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7939">CALCITE-7939</a>] Handle nested conjunctions and disjunctions in `FilterProjectTransposeRule` and `RelBuilder.filter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7940">CALCITE-7940</a>] Resolve common columns across three tables joined with `USING`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7941">CALCITE-7941</a>] Allow column references in lambda expressions in `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7943">CALCITE-7943</a>] Fix `<> SOME` and `= ALL` following another sub-query in `SubQueryRemoveRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7944">CALCITE-7944</a>] Correct `SUM0` column ordinals in `ProjectAggregateMergeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7945">CALCITE-7945</a>] Allow lambdas alongside window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7948">CALCITE-7948</a>] Report undefined relations in Piglet
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7949">CALCITE-7949</a>] Throw `UnsupportedOperationException` when scanning a `PigTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7950">CALCITE-7950</a>] Avoid creating a metadata query in `RelMdUtil.clearCache`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7952">CALCITE-7952</a>] Ignore `BigDecimal` scale in `Functions.deepEquals` and `Functions.deepHashCode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7956">CALCITE-7956</a>] Avoid running out of memory in `LongBitmap.SubsetIterator` for wide DpHyp joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7957">CALCITE-7957</a>] Make `HepPlanner` return the same plan with and without JVM assertions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7958">CALCITE-7958</a>] Match non-nullable view aggregates to nullable query aggregates in `MaterializedViewAggregateRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7960">CALCITE-7960</a>] Implement `ConditionalCorrelate.accept(RexShuttle)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7963">CALCITE-7963</a>] Exclude right-side fields from `RelFieldTrimmer` output mappings for semi and anti correlates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7965">CALCITE-7965</a>] Add `RelNode.getInputCount` to avoid allocating input lists in `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7966">CALCITE-7966</a>] Preserve valid plans when rewriting projections, filters and joins with correlated sub-queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7967">CALCITE-7967</a>] Remove sub-queries before running `RelDecorrelator` in the default planning pipeline
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7968">CALCITE-7968</a>] Recognize that a cast from `DECIMAL(19, 0)` to `BIGINT` can lose information in `RexUtil.isLosslessCast`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7970">CALCITE-7970</a>] Correct `DISTINCT` variance and standard deviation in `AggregateReduceFunctionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7973">CALCITE-7973</a>] Preserve `DISTINCT` when estimating the maximum row count of a full join in `RelBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7974">CALCITE-7974</a>] Preserve `WITHIN GROUP` ordering, `FILTER` and `WITHIN DISTINCT` when rewriting aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7976">CALCITE-7976</a>] Correct `DISTINCT` covariance and regression functions in `AggregateReduceFunctionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7978">CALCITE-7978</a>] Fix uniqueness inference for aggregates in `RelMdColumnUniqueness`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7979">CALCITE-7979</a>] Avoid invalid combined keys for full joins in `RelMdUniqueKeys`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7982">CALCITE-7982</a>] Resolve outer lambda parameters in nested lambdas
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7983">CALCITE-7983</a>] Avoid shortening unique keys incorrectly when a join column is constant in one input
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7984">CALCITE-7984</a>] Allow functions without parentheses in lambdas in `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7986">CALCITE-7986</a>] Avoid negative variance and `NaN` in windowed `VAR_POP`, `VAR_SAMP`, `STDDEV_POP` and `STDDEV_SAMP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7988">CALCITE-7988</a>] Rewrite both join and match conditions in `AsofJoin.accept(RexShuttle)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7993">CALCITE-7993</a>] Preserve valid roll-up candidates during lattice tile lookup
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8003">CALCITE-8003</a>] Fix `RelBuilder.aggregate` for grouping expressions over inputs with at most one row
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8005">CALCITE-8005</a>] Handle sub-queries in named `WINDOW` clauses during validation and conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8007">CALCITE-8007</a>] Prevent plans containing `RexSubQuery` from reaching `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8009">CALCITE-8009</a>] Handle correlates in separate inputs of a join or set operation in `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8010">CALCITE-8010</a>] Decorrelate nested sub-queries that reference only their immediate parent in `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8011">CALCITE-8011</a>] Fix correlated `NOT IN` when a different correlation key produces nulls
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8012">CALCITE-8012</a>] Generate valid SQL when expanding `SELECT *` over `JOIN ... USING` or `NATURAL JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8013">CALCITE-8013</a>] Parse rewritten `TIMESTAMP WITH LOCAL TIME ZONE` and `TIMESTAMP WITH TIME ZONE` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8014">CALCITE-8014</a>] Fix validation of `TIME WITH LOCAL TIME ZONE` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8017">CALCITE-8017</a>] Correct field types and values for `ROW` columns on the null-generating side of outer joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8019">CALCITE-8019</a>] Correct query results for multiple empty grouping sets
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8020">CALCITE-8020</a>] Correct the row count upper bound for `GROUPING SETS` on empty input in `RelMdMaxRowCount`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8023">CALCITE-8023</a>] Handle `GROUP BY DISTINCT GROUPING SETS` starting with an empty set in `SqlValidatorImpl`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8026">CALCITE-8026</a>] Prevent `ClassCastException` in queries with `Uncollect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8027">CALCITE-8027</a>] Fix Java generation for joins and aggregates with more than six keys including an array
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8028">CALCITE-8028</a>] Preserve uncorrelated sorts with `OFFSET` or `FETCH` in `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8029">CALCITE-8029</a>] Handle uncorrelated sorts with dynamic `OFFSET` or `FETCH` in `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8030">CALCITE-8030</a>] Detect empty grouping sets under `GROUP BY DISTINCT` in `SqlValidatorUtil.hasEmptyGroup`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8033">CALCITE-8033</a>] Prevent an infinite loop in `SubstitutionVisitor.go` when `AggregateOnCalcToAggregate` matches a self-join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8034">CALCITE-8034</a>] Preserve multi-character `CHAR` literals in `VisitorDataContext`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8035">CALCITE-8035</a>] Match aggregate calls with `FILTER` in `MaterializedViewAggregateRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8036">CALCITE-8036</a>] Preserve row counts for tables with referential constraints in `ReflectiveSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8037">CALCITE-8037</a>] Distinguish unbound dynamic parameters from `NULL` in `RexImplicationChecker`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8038">CALCITE-8038</a>] Preserve rows in `SemiJoinRule` for grouping sets and global aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8039">CALCITE-8039</a>] Infer join predicates only from conjuncts that reference an equi-join column in `RelMdPredicates`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8040">CALCITE-8040</a>] Fix unparsing of parsed `EXTRACT` calls in `MysqlSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8041">CALCITE-8041</a>] Avoid inferring `x <> c` from a range containing `c` in `RexImplicationChecker`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8043">CALCITE-8043</a>] Fix `IN` sub-queries compared with a boolean under `IS [NOT] TRUE` in `SubQueryRemoveRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8044">CALCITE-8044</a>] Preserve global aggregates over potentially empty inputs in `RelBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8045">CALCITE-8045</a>] Preserve nullable element types in linq4j `Queryable` supertypes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8046">CALCITE-8046</a>] Keep constant `ORDER BY` keys required by `RANGE` frames in `WindowReduceExpressionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8047">CALCITE-8047</a>] Preserve boolean nullability when simplifying `CASE` with `UNKNOWN` treated as `FALSE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8048">CALCITE-8048</a>] Fix simplification of the `SEARCH` operand in `RexSimplify.simplifySearch`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8049">CALCITE-8049</a>] Handle predicates containing sub-queries in `RexImplicationChecker`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8050">CALCITE-8050</a>] Simplify comparisons when an operand reduces to `NULL` in `RexSimplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8051">CALCITE-8051</a>] Avoid reusing incorrect aggregate results with `EXCLUDE` in `EnumerableWindow`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8052">CALCITE-8052</a>] Correct window aggregate results when `EXCLUDE` leaves an empty frame
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8053">CALCITE-8053</a>] Fix invalid column indexes for `LEFT MARK JOIN` in `RelMdColumnUniqueness`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8054">CALCITE-8054</a>] Expand nested `SEARCH` expressions in `RexUtil.expandSearch`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8056">CALCITE-8056</a>] Preserve implicit type coercion in lateral `UNNEST` operands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8057">CALCITE-8057</a>] Preserve implicit coercion of array operands in quantified comparisons
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8058">CALCITE-8058</a>] Fix type mismatches for `DISTINCT` aggregates with `FILTER` over non-nullable columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8061">CALCITE-8061</a>] Correct constant `IN` sub-queries with nulls under `IS [NOT] TRUE` in `SubQueryRemoveRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8064">CALCITE-8064</a>] Handle comparisons with both exact and approximate literals in `RexSimplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8065">CALCITE-8065</a>] Require `OVER` for window functions wrapped in `FILTER`, `IGNORE NULLS` or `RESPECT NULLS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8079">CALCITE-8079</a>] Support empty `ARRAY`, `MAP` and `MULTISET` literals in `RexBuilder.makeLiteral` and preserve their types in `RelJson`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8082">CALCITE-8082</a>] Prevent `ProjectOverSumToSum0Rule` from converting nullable windowed `SUM` calls to `SUM0`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8084">CALCITE-8084</a>] Reject calls to `GROUPING` and `GROUPING_ID` with more than 63 arguments to prevent incorrect results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8086">CALCITE-8086</a>] Preserve the nullability of `ROW` columns and their fields during implicit casts in `INTERSECT` and `EXCEPT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8101">CALCITE-8101</a>] Fix `SecurityException` when using `fun=spatial` with the default empty model class allowlist
* Close the `FileOutputStream` when `JaninoCompiler` dumps bytecode
* Strengthen validation of `JOIN UNNEST`
* Quote identifiers when necessary in the Firebolt dialect
* Escape backslashes in string literals in the BigQuery dialect
* Fix the spelling of longitude
* Correct error messages in `TableNamespace` and the Pig adapter
* Avoid calling `sep` outside a list when unparsing SQL
* Remove redundant commas from function signatures

#### Build and test suite
{: #build-1-43-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3514">CALCITE-3514</a>] Fix `LatticeTest` when `JdbcSchema` recomputes tables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4553">CALCITE-4553</a>] Use the Gradle toolchain to compile Calcite with JDK 25 and `--release 8`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7649">CALCITE-7649</a>] Verify bytecode with ASM in the Gradle build
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7650">CALCITE-7650</a>] Fix invalid bytecode generated by JDK 11 for Checker Framework annotations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7736">CALCITE-7736</a>] Replace the Checker Framework with NullAway and JSpecify, and publish `calcite-annotations`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7751">CALCITE-7751</a>] Run CI jobs when labels are added
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7759">CALCITE-7759</a>] Upgrade the GitHub Actions `checkout` to v7, `setup-java` to v6 and `stale` to v11
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7765">CALCITE-7765</a>] Update and re-enable tests in `JdbcTest` and `RelMetadataTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7767">CALCITE-7767</a>] Update selectivity expectations and re-enable tests in `RelMetadataTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7769">CALCITE-7769</a>] Re-enable tests disabled for the Avatica change in CALCITE-7494
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7788">CALCITE-7788</a>] Upgrade the Develocity Gradle plugin to 4.5.1 and the Common Custom User Data plugin to 2.8.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7802">CALCITE-7802</a>] Upgrade the Gradle wrapper validation action
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7884">CALCITE-7884</a>] Avoid duplicate CI runs for pull requests from branches in `apache/calcite`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7892">CALCITE-7892</a>] Reduce CI time and vary the test configurations across runs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7971">CALCITE-7971</a>] Exclude Java test fixtures from aggregate Javadoc sources
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7972">CALCITE-7972</a>] Fix cross-project configuration resolution in aggregate Javadoc tasks for Gradle 9
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7991">CALCITE-7991</a>] Use Gradle 8.14.8 to build Calcite
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7992">CALCITE-7992</a>] Restore slow test selection in `testSlow` after the Gradle 8 upgrade
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7994">CALCITE-7994</a>] Upgrade GitHub Actions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7999">CALCITE-7999</a>] Fix JavaCC parser generation on Gradle 9
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8000">CALCITE-8000</a>] Fix Autostyle Java checks on Gradle 9
* [<a href="https://issues.apache.org/jira/browse/CALCITE-8101">CALCITE-8101</a>] Run tests that load classes from models in a separate `testModelClassLoading` task with per-module allowlists
* Fix the build failure in `LatticeTest`
* Declare nullable bounds for stricter NullAway type inference
* Skip Volcano optimization in a long-running test and disable a test that times out with the top-down decorrelator
* Use `assertThrows` in `PrimitiveTest`
* Add regression tests for previously fixed issues
* Regression tests for the following issues
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-685">CALCITE-685</a>] Correlated scalar sub-queries in the `SELECT` clause
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-709">CALCITE-709</a>] `LIMIT` inside a scalar sub-query
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-4792">CALCITE-4792</a>] Correlation IDs for joins with correlated queries in the `ON` condition
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5216">CALCITE-5216</a>] Parsing a parenthesized nested `WITH` clause
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5413">CALCITE-5413</a>] Decorrelation of nested sub-queries with correlated variables
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5418">CALCITE-5418</a>] Expansion of nested queries
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5420">CALCITE-5420</a>] Correlation IDs for `Project` in queries with aggregates
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5796">CALCITE-5796</a>] Execution of `DELETE` statements
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6578">CALCITE-6578</a>] Unparsing `TIMESTAMPDIFF` in `RelToSqlConverter`

#### Web site and documentation
{: #site-1-43-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5584">CALCITE-5584</a>] Check all commits in a push when deciding whether to publish the website
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7460">CALCITE-7460</a>] Fix the Maven Central and CI status badges in the README
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7511">CALCITE-7511</a>] Clarify that `RelShuttle` visits both logical and physical nodes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7544">CALCITE-7544</a>] Add the news item for the 1.42.0 release
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7576">CALCITE-7576</a>] Add an In memoriam section to the Community page
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7605">CALCITE-7605</a>] Document the threat model, inputs, downstream responsibilities and triage decisions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7625">CALCITE-7625</a>] Unify the `sqlline` scripts across modules and update the tutorial
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7771">CALCITE-7771</a>] Fix website builds after the expiration of Debian Bullseye
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7786">CALCITE-7786</a>] Use Jekyll Docker images to generate the website
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7827">CALCITE-7827</a>] Document precision loss in comparisons between `DECIMAL` and `REAL` and how to widen them to `DOUBLE`
* Install the locked gems before building the site with Jekyll
* Add Wordfully to the Powered by Calcite page
* Add Xiaojun Wu and Weiqing Zhou as committers
* Update the roles of Sergey Nuyanzin and Istvan Toth to PMC members
* Update the profiles of Stamatis Zampetakis and Ran Tao
* Document how to publish the website manually
* Add guidance for coding agents in `AGENTS.md` and `CLAUDE.md`
* Remove a stray HTML comment terminator from the History page
* Update `Gemfile.lock` and upgrade `json` to 2.19.9, `concurrent-ruby` to 1.3.7 and `nokogiri` to 1.19.4 for the website


## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.42.0">1.42.0</a> / 2026-05-31
{: #v1-42-0}

This release comes 7 months after [1.41.0](#v1-41-0),
contains contributions from 39 contributors, and resolves 249 issues.

Contributors to this release:
Alessandro Solimando,
Alexis Cubilla,
big face cat,
Cancai Cai,
Darpan Lunagariya,
Diveyam Mishra,
Dmitry Sysolyatin,
Dongsheng He,
Heng Qian,
Hongyu Guo,
Ian Bertolacci,
Issac Garcia,
Jinkun Liu,
Joseph Grogan,
Julian Hyde,
Keshav Katkar,
khanhkhanhlele,
krooswu,
Lincoln Lee,
Mihai Budiu,
Niels Pardon,
Ruben Quesada Lopez,
Sean Broeder,
Sergey Nuyanzin,
Silun Dong,
Soumyakanti Das,
Stamatis Zampetakis (Release Manager),
Tamas Mate,
Terran,
Thomas Rebele,
TJ Banghart,
Weihua Zhang,
Wenzhuang Zhu,
Xiong Duan,
Yash Limbad,
Yu Xu,
Zhen Chen,
Zhen Wang,
zhuyufeng0809,
zzwqqq.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 24;
Guava versions 21.0 to 33.4.8-jre;
other software versions as specified in gradle.properties.


#### Breaking Changes
{: #breaking-1-42-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6942">CALCITE-6942</a>]
Rename the method `decorrelateFetchOneSort` to `decorrelateSortWithRowNumber`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7301">CALCITE-7301</a>]
Prior to this change, most `SqlNode`s in the `org.apache.calcite.sql.ddl` package could not be unparsed
when created with `SqlOperator#createCall`. To fix this, those `SqlNode`s now implement their own `SqlOperator`.
`SqlNode#getOperandList()` now returns all operands required by these operators; the number and order may differ from before.
The same applies to `SqlBabelCreateTable` and `SqlUnpivot`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7351">CALCITE-7351</a>] Make `getMaxNumericScale()` and `getMaxNumericPrecision()` final
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7393">CALCITE-7393</a>]
  `RelDataTypeImpl.digest` is deprecated. We recommend using `RelDataTypeImpl.innerDigest` instead.
  See system property `CalciteSystemProperty.DISABLE_GENERATE_REL_DATA_TYPE_DIGEST_STRING`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7410">CALCITE-7410</a>]
  Changes the type of the `WINDOW_START` and `WINDOW_END` columns for
  the table functions `HOP`, `TUMBLE`, `SESSION` to match the original
  type of the timestamp column.  These types used to be hardwired to
  `TIMESTAMP(3)`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7511">CALCITE-7511</a>]
  This change adds new `visit(X)` overloads on `RelShuttle` for `TableFunctionScan`,
  `Window`, `Snapshot`, `Collect`, `Sample`, `Uncollect`, `Combine`, `ConditionalCorrelate`,
  `SortExchange`, and `TableSpool`. The corresponding rel class (or its abstract parent)
  now overrides `accept(RelShuttle)` so dispatch routes through the type-specific overload
  instead of `visit(RelNode other)`. Default implementations are provided in `RelShuttleImpl`
  and `RelHomogeneousShuttle`. Callers that implement `RelShuttle` directly must add the
  new `visit(X)` methods; the compiler will flag missing overrides. Callers that subclassed
  `RelShuttleImpl` (or `RelHomogeneousShuttle`) and handled any of these types via `instanceof`
  checks inside `visit(RelNode)` should migrate that logic to the matching `visit(X)` override —
  those `instanceof` branches will silently stop firing for the affected types. Because the
  `accept(RelShuttle)` override is placed on the abstract parent where one exists, **all**
  subclasses now dispatch through the type-specific overload, including `Enumerable*` and
  engine-specific variants; for example, `EnumerableTableFunctionScan` now also routes through
  `visit(TableFunctionScan)`. This change also adds the previously-missing
  `RelHomogeneousShuttle.visit(LogicalAsofJoin)` forwarding override; subclasses that relied
  on `LogicalAsofJoin` not being routed through their `visit(RelNode)` override will now see
  it routed there, matching every other rel type in the homogeneous shuttle.

#### New features
{: #new-features-1-42-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4460">CALCITE-4460</a>] Support custom delimiter when parsing CSV tables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5347">CALCITE-5347</a>] Add `SELECT ... BY`, a syntax extension that is shorthand for `GROUP BY` and `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5733">CALCITE-5733</a>] Simplify `a = ARRAY[1,2] AND a = ARRAY[2,3]` to `false`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5740">CALCITE-5740</a>] Add `AggToSemiJoinRule` to transform aggregate to semijoin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5787">CALCITE-5787</a>] New `RelMdInputFieldsUsed` API to track the usage of input fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6066">CALCITE-6066</a>] Add `HYPOT` function (enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7031">CALCITE-7031</a>] Implement the general decorrelation algorithm (Neumann & Kemper)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7295">CALCITE-7295</a>] `RexSimplify` should simplify a division with a `NULL` argument
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7310">CALCITE-7310</a>] Support the syntax `SELECT * EXCLUDE(columns)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7311">CALCITE-7311</a>] Support the syntax `ROW(*)` to create a nested `ROW` type with all columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7337">CALCITE-7337</a>] Add `AGE` function (enabled in PostgreSQL library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7362">CALCITE-7362</a>] Add rule to transform `WHERE` clauses into filtered aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7406">CALCITE-7406</a>] Add `ABS` function (enabled in MongoDB library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7413">CALCITE-7413</a>] Add `CONCAT` and `SUBSTRING` function (enabled in MongoDB library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7422">CALCITE-7422</a>] Support large plan optimization mode for HepPlanner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7428">CALCITE-7428</a>] Support `REGEXP` function in Hive library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7448">CALCITE-7448</a>] Add support for ':' variant path access syntax
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7498">CALCITE-7498</a>] Enhance parser to allow hints with assignments mixing literals and identifiers
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7523">CALCITE-7523</a>] Support the syntax `SELECT * REPLACE(expr as column)`

#### Dependency version upgrade
{: #dependency-1-42-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7259">CALCITE-7259</a>] Drop commons-lang3 dependency
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7290">CALCITE-7290</a>] Update json-path to 2.10.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7307">CALCITE-7307</a>] joou-java6-0.9.4 dependency conflicts with Java 9+ and JPMS
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7458">CALCITE-7458</a>] Upgrade Jackson to 2.18.6 due to CVE
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7521">CALCITE-7521</a>] Upgrade Avatica 1.28.0

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-42-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2152">CALCITE-2152</a>] SQL parser unable to parse SQL with nested joins produced by `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2274">CALCITE-2274</a>] Filter predicates aren't inferred while using dynamic star in subquery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3128">CALCITE-3128</a>] Joining two tables producing only `NULLs` will return 0 rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4525">CALCITE-4525</a>] Pull up predicate will lose some predicates when project contains same `RexInputRef`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4645">CALCITE-4645</a>] In Elasticsearch adapter, a range predicate should be translated to a range query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4765">CALCITE-4765</a>] Complex correlated `EXISTS` sub-queries used as scalar subqueries can return wrong results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4813">CALCITE-4813</a>] `ANY_VALUE` assumes that arguments should be comparable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4868">CALCITE-4868</a>] Elasticsearch adapter fails if `GROUP BY` is followed by `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5093">CALCITE-5093</a>] Quantified comparison operators (e.g. `ANY`) should support `ARRAY` arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5132">CALCITE-5132</a>] Scalar `IN` subquery returns `UNKNOWN` instead of `FALSE` when key is partially `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5223">CALCITE-5223</a>] `AdjustProjectForCountAggregateRule` throws `ArrayIndexOutOfBoundsException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5390">CALCITE-5390</a>] `RelDecorrelator` throws `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5465">CALCITE-5465</a>] Rule of `AGGREGATE_EXPAND_DISTINCT_AGGREGATES` produces an incorrect plan when SQL has distinct agg-call with `ROLLUP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5597">CALCITE-5597</a>] `SqlToRelConverter` generates wrong plan for `SELECT DISTINCT` query with `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5832">CALCITE-5832</a>] `CyclicMetadataException` thrown in complex `JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6176">CALCITE-6176</a>] `JOIN_SUB_QUERY_TO_CORRELATE` rule incorrectly handles `EXISTS` in `LEFT JOIN ON` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6291">CALCITE-6291</a>] Support converting `ArrowTable` to `Queryable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6298">CALCITE-6298</a>] Support `UNION` in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6300">CALCITE-6300</a>] Function `MAP_VALUES/MAP_KEYS` gives exception when `mapValueType` and `mapKeyType` not equals map Biggest mapKeytype or mapValueType
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6636">CALCITE-6636</a>] Support CNF condition in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6646">CALCITE-6646</a>] Support `TIMESTAMP` data type in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6681">CALCITE-6681</a>] `NullPointerException` in `ProjectCorrelateTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6757">CALCITE-6757</a>] Elasticsearch adapter returns wrong result when aggregating sub-query with aggregation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6829">CALCITE-6829</a>] `MSSQL` dialect incorrectly translates of `SELECT TRUE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6942">CALCITE-6942</a>] Decorrelate sub-queries with `LIMIT 1` and `OFFSET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6963">CALCITE-6963</a>] `SqlToRelConverter` fails when subquery is in join on clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6968">CALCITE-6968</a>] `SqlUpdate#getOperandList` omits sourceSelect operand
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7057">CALCITE-7057</a>] `NPE` when decorrelating query containing nested correlated subqueries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7085">CALCITE-7085</a>] `JOIN USING` with unqualified common column fails in a conformance where `allowQualifyingCommonColumn` is false (e.g. Oracle, Presto)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7087">CALCITE-7087</a>] SQLite does not support `RIGHT/FULL JOIN` until version 3.39.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7145">CALCITE-7145</a>] `RexSimplify` should not simplify `IS NULL(10/0)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7187">CALCITE-7187</a>] Java UDF byte arrays cannot be mapped to `VARBINARY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7196">CALCITE-7196</a>] Create an optimization pass which can convert some cases of `Correlate` + `Unnest` to `Unnest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7207">CALCITE-7207</a>] Semi Join `RelNode` cannot be translated into correct `MySQL` SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7208">CALCITE-7208</a>] Allow downstream projects implement `CREATE OR ALTER`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7251">CALCITE-7251</a>] `SEARCH` and `WINDOW` calls should carry source position information
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7254">CALCITE-7254</a>] Add rule for sharing trivially equivalent RelNodes within Combine
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7256">CALCITE-7256</a>] Make the fields of `SqlTableRef` public
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7257">CALCITE-7257</a>] Subqueries cannot be decorrelated if join condition contains `RexFieldAccess`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7258">CALCITE-7258</a>] `RelBuilder.filter` should throw if the condition is not `BOOLEAN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7266">CALCITE-7266</a>] Optimize the "well-known count bug" correction
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7268">CALCITE-7268</a>] `SqlToRelConverter` throws exception if lambda contains `IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7272">CALCITE-7272</a>] Subqueries cannot be decorrelated if have set op
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7273">CALCITE-7273</a>] `CoreRules.JOIN_REDUCE_EXPRESSIONS` throws when applied to an `ASOF JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7274">CALCITE-7274</a>] `RexFieldAccess` has wrong index when use trim unused fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7276">CALCITE-7276</a>] `SqlToRelConverter` throws exception for `UPDATE` if identifier expansion disabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7279">CALCITE-7279</a>] `ClickHouse` dialect should wrap nested joins with explicit column aliases
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7281">CALCITE-7281</a>] Deprecate `NullPolicy.ANY` in favor of `NullPolicy.SEMI_STRICT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7287">CALCITE-7287</a>] In `simplifyLike`, the `makeLiteral` call does not preserve the `RelDataType`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7289">CALCITE-7289</a>] `SELECT NULL` sub-query throwing exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7291">CALCITE-7291</a>] Verify that the same exception is thrown for the original and simplified expression in `RexSimplify#verify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7293">CALCITE-7293</a>] `MAP` constructor cannot handle `VARIANT` values that need casts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7296">CALCITE-7296</a>] `RexSimplify` should not simplify `IS NULL(CAST(10/0 AS BIGINT))`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7297">CALCITE-7297</a>] The result is incorrect when the `GROUP BY` key in a subquery is a `RexFieldAccess`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7302">CALCITE-7302</a>] Infinite loop with `JoinPushTransitivePredicatesRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7303">CALCITE-7303</a>] Sub-queries cannot be decorrelated if filter condition have multi `CorrelationId`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7305">CALCITE-7305</a>] Subqueries in `ASOF JOIN MATCH_CONDITION` cause an assertion failure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7309">CALCITE-7309</a>] Position is unparsed incorrectly for `ClickHouseSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7312">CALCITE-7312</a>] Alias is not auto generated for `LATERAL TABLE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7315">CALCITE-7315</a>] Support `LEFT_MARK` type for hash join in enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7316">CALCITE-7316</a>] The `POSITION` function in SQLite is missing the `FROM` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7317">CALCITE-7317</a>] `SubQueryRemoveRule` should skip NULL-safety checks for `IN` subqueries when both the keys and the subquery columns are `NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7318">CALCITE-7318</a>] Execution fails when the `JOIN ON` condition contains references to columns from both the left and right sides
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7319">CALCITE-7319</a>] `FILTER_INTO_JOIN` rule loses correlation variable context in HepPlanner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7319">CALCITE-7319</a>] `FILTER_INTO_JOIN` rule loses correlation variable context in HepPlanner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7320">CALCITE-7320</a>] `AggregateProjectMergeRule` throws `AssertionError` when `Project` maps multiple grouping keys to the same field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7321">CALCITE-7321</a>] `FilesTableFunction` throws `NumberFormatException` on macOS with GNU stat installed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7322">CALCITE-7322</a>] The `POSITION` function in `MySQL` is missing the `FROM` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7323">CALCITE-7323</a>] Result of cast `Number` to `Boolean` is not correct
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7325">CALCITE-7325</a>] Incorrect `VARIANT` signatures in `SqlItemOperator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7326">CALCITE-7326</a>] `FILTER_CORRELATE` rule loses correlation variable context in HepPlanner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7327">CALCITE-7327</a>] Support `IS NOT DISTINCT FROM` as equi condition of hash join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7330">CALCITE-7330</a>] `AggregateCaseToFilterRule` should not be applied on aggregate functions that don't skip `NULL` inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7331">CALCITE-7331</a>] Support the alias form `SELECT * EXCEPT` for `SELECT * EXCLUDE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7332">CALCITE-7332</a>] `SELECT * EXCLUDE` list should error when it excludes all columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7335">CALCITE-7335</a>] `RelToSqlConverter` generate sql containing Scala sub-queries includes redundant parentheses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7336">CALCITE-7336</a>] `RelFieldTrimmer` generates an incorrect plan when handling correlated sub-query within `Filter` or `Join` condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7338">CALCITE-7338</a>] Window hints are not propagated to window rel nodes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7339">CALCITE-7339</a>] Most classes in `SqlDdlNodes` use an incorrect `SqlCallFactory`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7343">CALCITE-7343</a>] `RelToSqlConverter` generate wrong SQL when scalar correlated sub-query in `Project`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7346">CALCITE-7346</a>] Prevent overflow in metadata row-count when `LIMIT/OFFSET` literal exceeds `Long` range
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7347">CALCITE-7347</a>] `UNKNOWN` type inferred for array element type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7348">CALCITE-7348</a>] Remove redundant extraction correlation variables when Trim `Project` fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7349">CALCITE-7349</a>] Upgrade the types of `FETCH` and `OFFSET` in `Sort` to `BigDecimal`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7350">CALCITE-7350</a>] Missing `allowEmptyOutputFromRewrite` parameter in `TopDownGeneralDecorrelator.unnestInternal`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7352">CALCITE-7352</a>] Incorrect `SqlLibrary` enum value used in ClickHouse SQL test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7355">CALCITE-7355</a>] `RelToSqlConverter` throws exception when the join condition contains a correlated subquery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7356">CALCITE-7356</a>] The `MARK JOIN` generated by `TopDownGeneralDecorrelator` needs to be adapted to `RelFieldTrimmer`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7357">CALCITE-7357</a>] Add runtime implementation for `IS DISTINCT FROM` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7358">CALCITE-7358</a>] Casts involving `MAP` and `ROW` types cause compile-time exceptions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7359">CALCITE-7359</a>] Incorrect result for array comparison with `ANY` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7360">CALCITE-7360</a>] The meaning of negation for unsigned numbers is not defined
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7363">CALCITE-7363</a>] Improve error message for `ASOF JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7365">CALCITE-7365</a>] `RelMdRowCount` ignores `estimateRowCoun` overrides in `SingleRel` subclasses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7366">CALCITE-7366</a>] `AssertionError` in `RexLiteral.valueMatchesType` for `CAST` to `MAP` type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7367">CALCITE-7367</a>] `NULLS FIRST` throws `ClassCastException` when sorting arrays
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7368">CALCITE-7368</a>] Validator accepts `CAST(INT TO BINARY)`, but the runtime does not implement them
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7369">CALCITE-7369</a>] `ProjectToWindowRule` loses column alias when optimizing `OVER` window queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7370">CALCITE-7370</a>] Trailing dot is not removed when normalizing timestamp strings
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7372">CALCITE-7372</a>] `TopDownGeneralDecorrelator` generates invalid SQL when the JOIN condition has correlation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7373">CALCITE-7373</a>] `FILTER_INTO_JOIN` should not push `Filter` into a `Join` when the `Filter` contains non-deterministic function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7374">CALCITE-7374</a>] `NULLS LAST` throws `ClassCastException` when sorting arrays
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7375">CALCITE-7375</a>] `ProjectWindowTransposeRule` does not correctly adjust column indices in window bounds
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7377">CALCITE-7377</a>] Validator should reject a `DESCRIPTOR` in a table function when it is not an identifier
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7378">CALCITE-7378</a>] `RelToSqlConverter` generates incorrect column reference when `hasImplicitTableAlias` is true
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7379">CALCITE-7379</a>] LHS correlated variables are shadowed by nullable RHS outputs in `LEFT JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7382">CALCITE-7382</a>] Wrong results when using `TopDownGeneralDecorrelator` with `LIMIT 1` sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7385">CALCITE-7385</a>] Support `LEFT_MARK` type for nested loop join in enumerable convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7386">CALCITE-7386</a>] Wrong results after decorrelating query with `MEASURE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7388">CALCITE-7388</a>] Redis Adapter operand config should not support empty string
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7389">CALCITE-7389</a>] `PruneJoinSingleValue` rule causes type mismatch in `EXISTS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7391">CALCITE-7391</a>] `AssertionError` when applying `FILTER_REDUCE_EXPRESSIONS` on expression `WHERE 123 IN (SELECT NULL FROM emps)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7392">CALCITE-7392</a>] Unable to implement `EnumerableCollect` for SQL queries with `UNNEST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7393">CALCITE-7393</a>] Use `RelDataTypeDigest` in composite types to improve memory footprint and computational latency
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7394">CALCITE-7394</a>] Nested sub-query with multiple levels of correlation returns incorrect results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7395">CALCITE-7395</a>] `ProjectMergeRule` incorrectly merges projects with correlation variables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7396">CALCITE-7396</a>] `PruneEmptyRules` does not support `LEFT_MARK JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7397">CALCITE-7397</a>] `AssertionError` in simplifying join condition when creating `LEFT MARK JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7398">CALCITE-7398</a>] Incorrect int `CAST` in `VariantNonNull#cast` for `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7400">CALCITE-7400</a>] `PruneJoinSingleValue` rule causes type mismatch in `IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7401">CALCITE-7401</a>] Multi-level correlated subqueries cause an out-of-range error in the `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7402">CALCITE-7402</a>] `AssertionError` type mismatch when using `TopDownGeneralDecorrelator` with nested correlated sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7403">CALCITE-7403</a>] Missing `ENUMERABLE` Convention for `LogicalConditionalCorrelate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7404">CALCITE-7404</a>] Syntax error in MongoDB adapter due to incorrect field alias
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7408">CALCITE-7408</a>] `URL_ENCODE/URL_DECODE` is unparsed incorrectly for `ClickHouseSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7409">CALCITE-7409</a>] Merge `JOIN` condition cannot contain `IS NOT DISTINCT FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7410">CALCITE-7410</a>] `TIMESTAMP` type for `TUMBLE` and `HOP` is hardwired to `TIMESTAMP(3)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7411">CALCITE-7411</a>] When a `SCALAR_QUERY` in `PROJECT` contains correlated variables execution fails using `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7412">CALCITE-7412</a>] Redis test failed on higher versions of macOS
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7414">CALCITE-7414</a>] Incorrect mapping of `CorDef` after decorrelating a `Join` in `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7415">CALCITE-7415</a>] `CalciteCatalogReader.lookupOperatorOverloads` keeps original function identifier casing instead of resolved schema-path casing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7416">CALCITE-7416</a>] Add `firedRulesCache` for `HepPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7417">CALCITE-7417</a>] Add a large plan benchmark for `HepPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7418">CALCITE-7418</a>] `SqlOverlapsOperator` does not reject some illegal comparisons (e.g., `TIME` vs `DATE`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7423">CALCITE-7423</a>] `Setop` subquery without correlated variables triggers `NullPointerException` during decorrelation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7425">CALCITE-7425</a>] Correct the logical inverse of `SqlBetweenOperator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7427">CALCITE-7427</a>] Query with `ORDER BY NULL` throws `NoSuchMethodException: compareNullsLast`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7429">CALCITE-7429</a>] Unable to implement `EnumerableMinus` for SQL queries with `EXCEPT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7431">CALCITE-7431</a>] `RelTraitSet#getTrait` mishandles `RelCompositeTrait`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7432">CALCITE-7432</a>] `NumberFormatException` when convert `NaN` literal to SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7433">CALCITE-7433</a>] Invalid unparse for `CAST` to `MAP` type in Spark
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7434">CALCITE-7434</a>] `AssertionError` in new decorrelation algorithm caused by `FilterJoinRule` omitting `variablesSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7435">CALCITE-7435</a>] Window functions should allow `ORDER BY` fields of type `INTERVAL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7437">CALCITE-7437</a>] Type coercion for quantifier operators is incomplete
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7441">CALCITE-7441</a>] `AggregateFilterToFilteredAggregateRule` fails when `WHERE` condition is nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7442">CALCITE-7442</a>] Correlated variable has wrong index inside subquery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7443">CALCITE-7443</a>] Incorrect simplification for large interval
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7447">CALCITE-7447</a>] `RelRoot.project` adds `Project` for DDL nodes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7450">CALCITE-7450</a>] `ValuesReduceRule` incorrectly drops tuples when filter condition is irreducible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7456">CALCITE-7456</a>] Enable the `TRY_CAST` function to support the MSSQL dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7457">CALCITE-7457</a>] `VALUES` and `SELECT` produce different validation results for the same expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7461">CALCITE-7461</a>] Add `@Strict` to `ByteArrayFunction` and `ByteArrayLengthFunction`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7465">CALCITE-7465</a>] Make `MATCH_RECOGNIZE` tolerant to `FINAL` and `RUNNING` non function `MEASURES`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7466">CALCITE-7466</a>] Unparse of `MATCH_RECOGNIZE` produces duplicate aliases
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7467">CALCITE-7467</a>] `MATCH_RECOGNIZE` does not support aliases for tableRef
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7468">CALCITE-7468</a>] The `SPLIT_PART` implementation is incorrect for regex patterns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7470">CALCITE-7470</a>] Unparse of `DEFINE` in `MATCH_RECOGNIZE` leads to incorrect SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7471">CALCITE-7471</a>] Alias is not auto generated for `MATCH_RECOGNIZE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7472">CALCITE-7472</a>] Arrow adapter should support `LIKE` operator push down
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7474">CALCITE-7474</a>] `LAST` in `MATCH_RECOGNIZE` might return wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7475">CALCITE-7475</a>] Babel parser allows postfix access after PostgreSQL-style `::` infix cast
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7477">CALCITE-7477</a>] Push schema pattern filter into sub-schema map lookup to avoid loading all schemas
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7479">CALCITE-7479</a>] Remove redundant aggregate group keys with FD
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7480">CALCITE-7480</a>] Unparse of `MATCH_RECOGNIZE` with `PARTITION BY` or `ORDER BY` produces invalid SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7482">CALCITE-7482</a>] Wrong variablesSet used when rewriting subquery in `JOIN ON` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7483">CALCITE-7483</a>] `RelToSqlConverter` generates `SELECT *` despite `supportGenerateSelectStar`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7484">CALCITE-7484</a>] Add a rule to eliminate redundant aggregates functions over `GROUP BY` keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7485">CALCITE-7485</a>] `FIRST_VALUE/LAST_VALUE` should only be defined for window aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7486">CALCITE-7486</a>] Operators in `MATCH_RECOGNIZE` don't support `SqlLiterals`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7490">CALCITE-7490</a>] `PruneEmptyRules` is ineffective for window statements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7491">CALCITE-7491</a>] Literals of type `TIMESTAMP WITH TIME ZONE` cause crashes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7492">CALCITE-7492</a>] Support expression that has a constant value within the group involving only `GROUP BY` keys as aggregate arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7496">CALCITE-7496</a>] OS-adapter usability
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7497">CALCITE-7497</a>] Support constant folding in Lambda expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7499">CALCITE-7499</a>] `COALESCE` with args of different types might be incorrectly simplified
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7501">CALCITE-7501</a>] `AssertionError` in alias expansion for `LEFT JOIN USING`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7502">CALCITE-7502</a>] `RelToSqlConverter` creates invalid sql when converting nested window contains `SqlCaseWhen`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7503">CALCITE-7503</a>] Hint validation does not have access to source position
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7504">CALCITE-7504</a>] Use lazy logging in Hypergraph code
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7506">CALCITE-7506</a>] `RelWriterImpl` does not output hints
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7514">CALCITE-7514</a>] `MultiJoinOptimizeBushyRule` throws `AssertionError` when a join condition references 3 or more factors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7522">CALCITE-7522</a>] Allow `EXTRACT(interval FROM tz)` to operate on `TIMESTAMP WITH TIME ZONE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7524">CALCITE-7524</a>] `JdbcSchema` throws exception for `DECIMAL` columns with precision 0 in JDBC metadata
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7526">CALCITE-7526</a>] Incorrect `TIMESTAMP WITH TIME ZONE` produces wrong error message
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7527">CALCITE-7527</a>] `SqlParserUtil.parseTimestampTzLiteral` does not validate timezone
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7530">CALCITE-7530</a>] `FOR SYSTEM_TIME AS OF` on CTE causes NPE while validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7531">CALCITE-7531</a>] Add to `BasicSqlType` constructor accepting precision, scale and nullability
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7532">CALCITE-7532</a>] Model usability
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7533">CALCITE-7533</a>] Parser rejects parenthesized query as the body of a `WITH` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7537">CALCITE-7537</a>] Invalid Postgres SQL generated for right-deep comma join trees
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7538">CALCITE-7538</a>] `SqlValidatorImpl` should reject `MATCH_RECOGNIZE` with duplicate `MEASURE` alias
* Add debug log for query plan after decorrelation completion
* Carry source position information through more code rewrites
* Make SqlValidatorImpl#maybeCast protected to allow using it by child classes

#### Build and test suite
{: #build-1-42-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4947">CALCITE-4947</a>] Checkstyle fails on classes generated by Intellij when using option "build and run [tests] using Intellij IDEA"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7020">CALCITE-7020</a>] Upgrade gradle from 8.7 to 8.14.4
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7261">CALCITE-7261</a>] `DiffRepository` generation xml does not respect alphabetical order
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7265">CALCITE-7265</a>] Allow `RelOptFixture.relFn` to be used with VolcanoPlanner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7292">CALCITE-7292</a>] Replace `case when true then deptno else null end` with a non-simplifiable expression in RelOptRulesTest
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7342">CALCITE-7342</a>] Quidem test support for `TopDownGeneralDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7345">CALCITE-7345</a>] Quidem test support for `Field Trimmer`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7381">CALCITE-7381</a>] Parameters modified by `!set` must be restored to their default values in Quidem test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7424">CALCITE-7424</a>] In Lint, support sort specifications
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7426">CALCITE-7426</a>] Add a PR submission template to Calcite
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7473">CALCITE-7473</a>] Better IntelliJ and VSCode .gitignore
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7481">CALCITE-7481</a>] Support jdk24 in CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7507">CALCITE-7507</a>] NPE in `ReleaseExtension.<init>` when building from sources
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7561">CALCITE-7561</a>] Upgrade OWASP plugin from 6.1.6 to 12.2.2
* Add sub-query, some, misc, scalar iq files in `CoreQuidemTest2`
* Move ExpandDisjunctionForJoinInputsRule test from planner.iq to hep.iq
* Replace `replace` with `toLinux` in `RelMetadataTest`
* Test cases for:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2359">CALCITE-2359</a>] Inconsistent behavior when casting interval literals to integer
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-3366">CALCITE-3366</a>] `RelDecorrelator` supports `Union`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-4232">CALCITE-4232</a>] Elasticsearch `IN` Query is not supported
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5124">CALCITE-5124</a>] `LIMIT` won't work when `GROUP BY` two or more columns in Elasticsearch Adapter
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5161">CALCITE-5161</a>] `NPE` when inserting a null value into a decimal column
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5578">CALCITE-5578</a>] RelOptRulesTest testAggregateCaseToFilter optimized plan not semantically equivalent to the original one after conversion
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6282">CALCITE-6282</a>] Avatica ignores time precision when returning TIME results
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6299">CALCITE-6299</a>] Support `JOIN` in Arrow adapter
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6452">CALCITE-6452</a>] Scalar sub-query that uses `IS NOT DISTINCT FROM` returns incorrect result
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6985">CALCITE-6985</a>] Add rule to transform `MIN/MAX` with `ORDER BY` and `LIMIT 1`
  * `SetOpToFilterRule` to verify that PROJECT containing non-deterministic expressions and subqueries are not merged

#### Web site and documentation
{: #site-1-42-0}

* Document how PMC members add JIRA users to project roles
* Add Feldera to 'powered by Calcite' page
* Site: Add Zhen Chen as PMC
* Site: Add Weihua Zhang as committer
* Site: Add Thomas Rebele as committer
* Site: Add Yu Xu as committer
* Site: Add Silun Dong as committer
* Site: Update Ruben QL info
* Bump addressable from 2.8.7 to 2.9.0 in /site
* Bump nokogiri from 1.18.9 to 1.19.3 in /site


## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.41.0">1.41.0</a> / 2025-11-01
{: #v1-41-0}

This release comes 5 months after [1.40.0](#v1-40-0),
contains contributions from 41 contributors, and resolves 155 issues.

Highlights include support for several `UNSIGNED` types in the type system,
get functional dependency metadata in `RelMetadataQuery`,
supporting various join types on DPhyp join reorder algorithm,
a new API for finding common relational sub-expressions,
and new bitwise operators. Regarding this last feature, it can be possible for a certain bitwise operator and its
corresponding already existing SQL function to have discrepancies on operand type checker and return type inference when
unsigned parameters are involved; this shall be aligned in future versions.

Contributors to this release:
Aleksey Plekhanov,
Alessandro Solimando,
Arnaud Jegou,
Chris Dennis,
Claude Brisson,
Denys Kuzmenko,
Dmitry Sysolyatin,
Gian Merlino,
Guillaume Massé,
Ian Bertolacci,
Istvan Toth,
iwanttobepowerful,
Julian Hyde,
Juntao Zhang,
Konstantin Orlov,
lincoln-lil,
liuyuhanalex,
Lucas Brenner,
Michael Mior,
Michal Stutzmann,
Mihai Budiu,
Niels Pardon,
Richard Antal,
Ruben Quesada Lopez (release manager),
Sergey Nuyanzin,
Silun Dong,
Soumyakanti Das,
Stamatis Zampetakis,
suibianwanwan,
TJ Banghart,
Wang Zhao,
wuxiaojun,
Xiaochen Zhou,
xiaojun,
Xiong Duan,
Xiong Tenghui,
xuzifu666,
Yu Xu,
Zhe Hu,
Zhen Chen,
Zhengqiang Duan.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 23;
Guava versions 21.0 to 33.4.8-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-41-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7029">CALCITE-7029</a>]
This feature introduced `RexNodeAndFieldIndex` (a new subclass of `RexVariable`) and its corresponding
`visitNodeAndFieldIndex` method in the `RexVisitor` and `RexBiVisitor` interfaces; so any implementations of
these interfaces will have to implement this method.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-7125">CALCITE-7125</a>]
This change brings back the original behavior of `CoreRules#INTERSECT_TO_DISTINCT` rule, which had been altered in 1.40.0
due to <a href="https://issues.apache.org/jira/browse/CALCITE-6893">CALCITE-6893</a> (it removed the partial aggregate pushdown
on the union branches). The <a href="https://issues.apache.org/jira/browse/CALCITE-6893">CALCITE-6893</a> behavior can still
be obtained with the new version of the rule  `CoreRules#INTERSECT_TO_DISTINCT_NO_AGGREGATE_PUSHDOWN`.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5716">CALCITE-5716</a>]
Prior to this change, `SubQueryRemoveRule` was able to process a plan created with `RelBuilder` API containing a `Filter`
with a `RexSubQuery` with a correlated variable which was (incorrectly) not declared on the `variablesSet` of the `Filter`.
This will be no longer the case and, in this type of scenario, the `Filter` operator must declare the correlated variables
used on the sub-queries inside its condition in order to be properly handled by `SubQueryRemoveRule`.

#### New features
{: #new-features-1-41-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1466">CALCITE-1466</a>] Support for `UNSIGNED` types of `TINYINT`, `SMALLINT`, `INT`, `BIGINT` in the type system
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7111">CALCITE-7111</a>] Add an API for finding common relational sub-expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5913">CALCITE-5913</a>] Support to get functional dependency metadata in `RelMetadataQuery`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7029">CALCITE-7029</a>] Support DPhyp to handle various join types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7189">CALCITE-7189</a>] Support MySQL-style non-standard `GROUP BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7184">CALCITE-7184</a>] Support for bitwise `AND` (`&`) operator in SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6731">CALCITE-6731</a>] Support bitwise `XOR` (`^`) operator in SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7109">CALCITE-7109</a>] Support bitwise leftshift (`<<`) operator and implement `LEFT_SHIFT` function in SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7190">CALCITE-7190</a>] `FETCH` and `OFFSET` in `SortMergeRule` only supports `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7181">CALCITE-7181</a>] `FETCH` in `SortRemoveRedundantRule` do not support `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7178">CALCITE-7178</a>] `FETCH` and `OFFSET` in `EnumerableMergeUnionRule` do not support `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7176">CALCITE-7176</a>] `FETCH` and `OFFSET` in `SortMergeRule` do not support `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7156">CALCITE-7156</a>] `OFFSET` and `FETCH` in `EnumerableLimit` need to support `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7160">CALCITE-7160</a>] Simplify `AND`/`OR` with `DISTINCT` predicates to `SEARCH`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7140">CALCITE-7140</a>] Improve constant reduction of expressions containing `SqlRowOperator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7116">CALCITE-7116</a>] Optimize queries with `GROUPING SETS` by converting them into equivalent `UNION ALL` of `GROUP BY` operations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7104">CALCITE-7104</a>] Remove duplicate sort keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7095">CALCITE-7095</a>] Allow `MAP<VARIANT, X>` to be indexed by any type of key
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7090">CALCITE-7090</a>] Support `LogicalRepeatUnion` in `RelHomogeneousShuttle`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7089">CALCITE-7089</a>] Implement a rule for converting a `RIGHT JOIN` to a `LEFT JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7077">CALCITE-7077</a>] Implement a rule to rewrite `FULL JOIN` as `LEFT JOIN` and `RIGHT JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7086">CALCITE-7086</a>] Implement a rule that performs the inverse operation of `AggregateCaseToFilterRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7068">CALCITE-7068</a>] ElasticSearch adapter support `LIKE` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7042">CALCITE-7042</a>] Eliminate nested `TRIM` calls, exploiting the fact that `TRIM` is idempotent
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6763">CALCITE-6763</a>] Optimize logic to select the tiles with the fewest rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5094">CALCITE-5094</a>] Calcite JDBC Adapter and Avatica should support MySQL `UNSIGNED` types of `TINYINT`, `SMALLINT`, `INT`, `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7080">CALCITE-7080</a>] Support unparse when operator is `UPDATE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7021">CALCITE-7021</a>] Support parse `CAST('1' AS INTERVAL)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7249">CALCITE-7249</a>] Support unsigned types in `RelMdSize`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1440">CALCITE-1440</a>] Add Combine `RelNode` for converting multiple SQL statements to unified `RelNode` Tree

#### Dependency version upgrade
{: #dependency-1-41-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7183">CALCITE-7183</a>] Upgrade Avatica to 1.27.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7175">CALCITE-7175</a>] Update Jackson from 2.15.0 to 2.18.4.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7177">CALCITE-7177</a>] Upgrade Guava from 33.4.0-jre to 33.4.8-jre
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7180">CALCITE-7180</a>] Upgrade Github actions versions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7163">CALCITE-7163</a>] Upgrade Sonar Gradle Plugin to version 6.3.1.5724
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7108">CALCITE-7108</a>] Upgrade aggdesigner-algorithm from 6.0 to 6.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7098">CALCITE-7098</a>] Update json-smart from 2.3 to 2.6.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7097">CALCITE-7097</a>] Update commons-lang to 3.18.0
* Bump rexml from 3.4.1 to 3.4.2 in /site
* Bump nokogiri from 1.18.8 to 1.18.9 in /site

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-41-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7194">CALCITE-7194</a>] Simplify comparisons between function calls and literals to `SEARCH`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7240">CALCITE-7240</a>] Handle `SEARCH` in DateRangeRules
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7228">CALCITE-7228</a>] Validator rejects legal `ASOF JOIN` program
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7034">CALCITE-7034</a>] `IllegalArgumentException` when correlate subQuery in `ON` clause and use rightside columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7070">CALCITE-7070</a>] `FILTER_REDUCE_EXPRESSIONS` crashes on expression `BETWEEN ( NULL) AND X`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7201">CALCITE-7201</a>] `ClassCastException` in `RexInterpreter#search` with different `NUMERIC` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7238">CALCITE-7238</a>] Query that creates a `ROW` value triggers an assertion failure in `SqlToRelConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6028">CALCITE-6028</a>] Join on with more than 20 in conditions will report a null pointer error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7230">CALCITE-7230</a>] Compiler rejects comparisons between `NULL` and a `ROW` value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7225">CALCITE-7225</a>] Comparing `ROW` values with different lengths causes an `IndexOutOfBoudsException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7222">CALCITE-7222</a>] `SortRemoveDuplicateKeysRule` miss fetch and offset information
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7010">CALCITE-7010</a>] The well-known count bug
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5743">CALCITE-5743</a>] Query gives incorrect result when `COUNT` appears in the correlated subquery select list
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5421">CALCITE-5421</a>] `SqlToRelConverter` should populate `correlateId` for join with correlated query in `HAVING` condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5199">CALCITE-5199</a>] The `leastRestrictiveStructuredType` method should reserve the `StructKind` instead of override it to `FULLY_QUALIFIED`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5568">CALCITE-5568</a>] Decorrelate will fail if the `RelNode` tree has `LogicalValues`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7231">CALCITE-7231</a>] Validator crashes with `AssertionFailure` on query with `ROW` and `IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7220">CALCITE-7220</a>] `RelToSqlConverter` throws exception for `UPDATE` with self-referencing column in `SET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7218">CALCITE-7218</a>] `ArrowSet` needs to maintain a minimal set of functional dependencies
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7217">CALCITE-7217</a>] `LATERAL` is lost after validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7216">CALCITE-7216</a>] `SqlOperator.inferReturnType` throws the wrong exception on error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7212">CALCITE-7212</a>] `VariablesSet` of `Project` is lost during `RelStructuredTypeFlattener` processing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7210">CALCITE-7210</a>] `BINARY` literal values may not match their type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7195">CALCITE-7195</a>] `COALESCE` type inference rejects legal arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7193">CALCITE-7193</a>] In an aggregation validator treats lambda variable names as column names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7192">CALCITE-7192</a>] `AggregateReduceFunctionsRule` lost `FILTER` condition in `STDDEV`/`VAR` function decomposition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7191">CALCITE-7191</a>] Hypergraph creation with incorrect hyperedges
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7186">CALCITE-7186</a>] Add mapping from `Character[]` to `VARCHAR` in Java `UDF`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7159">CALCITE-7159</a>] `LogicalAsofJoin` `deepEquals` can throw for legal expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7158">CALCITE-7158</a>] `NULL` cannot be cast to `UUID`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7157">CALCITE-7157</a>] PostgreSQL does not support string literal in `ORDER BY` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7154">CALCITE-7154</a>] When the `offset` or `limit` of a `SORT` operation is of type `BIGINT` row count calculation overflows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4617">CALCITE-4617</a>] Wrong `offset` when `SortJoinTransposeRule` pushes a `Sort` with an `offset`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7149">CALCITE-7149</a>] Constant `TIMESTAMPADD` expression causes assertion failure in validator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7147">CALCITE-7147</a>] Comparison of `INTEGER` and `BOOLEAN` produces strange results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7146">CALCITE-7146</a>] `TIMESTAMPDIFF` accepts arguments with mismatched types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7144">CALCITE-7144</a>] `LIMIT` should not be pushed through projections containing window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7135">CALCITE-7135</a>] `SqlToRelConverter` throws `AssertionError` on `ARRAY` subquery order by a field that is not present on the final projection
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7134">CALCITE-7134</a>] Incorrect type inference for some aggregate functions when groupSets contains `{}`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7132">CALCITE-7132</a>] Inconsistency with type coercion and character types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7131">CALCITE-7131</a>] `SqlImplementor.toSql` does not handle `Geometry` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7128">CALCITE-7128</a>] `SqlImplementor.toSql` does not handle `UUID` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7127">CALCITE-7127</a>] `RelToSqlConverter` corrupts condition inside an anti-join with `WHERE NOT EXISTS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7126">CALCITE-7126</a>] The calculation result of grouping function is wrong
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7125">CALCITE-7125</a>] Impossible to get a plan with partial aggregate push-down via `IntersectToDistinctRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7118">CALCITE-7118</a>] Rex-to-Lix Translation fails to correctly truncate/pad `RexDynamicParam` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7114">CALCITE-7114</a>] Invalid unparse for cast to array type in Spark
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7113">CALCITE-7113</a>] `RelJson` cannot serialize `RexLambda`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7112">CALCITE-7112</a>] Correlation variable in `HAVING` clause causes `UnsupportedOperationException` in RelToSql conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7105">CALCITE-7105</a>] `ARRAY_CONCAT` should only accept arguments with type `ARRAY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7102">CALCITE-7102</a>] Should return Presto `SqlConformance` when `DatabaseProduct` is Presto
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7096">CALCITE-7096</a>] Invalid unparse for `EXTRACT` in StarRocks/Doris
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7073">CALCITE-7073</a>] If the Java return type of a `UDF` is `ByteString`, Calcite should deduce that the SQL type is `VARBINARY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5583">CALCITE-5583</a>] JDBC adapter does not generate `SELECT *` when duplicate field names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7074">CALCITE-7074</a>] `IN`-list that includes `NULL` converted to `Values` return wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7076">CALCITE-7076</a>] `IN`-list that includes `NULL` converted to `Values` throws exception when there is a non-null column being compared with a `NULL` value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7094">CALCITE-7094</a>] Using a type alias as a constructor function causes a validator assertion failure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7088">CALCITE-7088</a>] Multiple consecutive `%` in the string matched by `LIKE` should simplify to a single `%`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7083">CALCITE-7083</a>] `RelMdDistinctRowCount` aggregates implementation problems
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7081">CALCITE-7081</a>] Invalid unparse for cast to nested type in ClickHouse
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7079">CALCITE-7079</a>] MongoDB Adapter unable to translate multiple `NOT EQUALS` expressions combined with `AND`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7070">CALCITE-7070</a>] `FILTER_REDUCE_EXPRESSIONS` crashes on expression `BETWEEN ( NULL) AND X`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7069">CALCITE-7069</a>] Invalid unparse for `INT UNSIGNED` and `BIGINT UNSIGNED` in MysqlSqlDialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7067">CALCITE-7067</a>] Maximum precision of `UNSIGNED BIGINT` type in MysqlSqlDialect should be 20
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7066">CALCITE-7066</a>] `UNSIGNED` types are not supported by databases like Oracle, SQL Server
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7065">CALCITE-7065</a>] `CoreRules.PROJECT_REDUCE_EXPRESSIONS` crashes when applied to a lambda
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7009">CALCITE-7009</a>] `AssertionError` when converting query containing multiple correlated subqueries referencing different tables in `FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7064">CALCITE-7064</a>] Test introduced in `CALCITE-7009` breaks the build for main
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7062">CALCITE-7062</a>] Row type of SetOp may ignore a column's nullability
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7061">CALCITE-7061</a>] `RelMdSize` does not handle nested `ARRAY`/`MAP` constructor calls
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7058">CALCITE-7058</a>] Decorrelator may produce different column names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7056">CALCITE-7056</a>] Convert `RelNode` to Sql failed when the `RelNode` includes quantify operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7055">CALCITE-7055</a>] Invalid unparse for cast to array type in StarRocks
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7054">CALCITE-7054</a>] Runtime conversion of `DECIMAL MULTISET` to `INT MULTISET` or `DECIMAL ARRAY` to `INT MULTISET` fails with a `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7052">CALCITE-7052</a>] When conformance specifies `isGroupbyAlias = true` the validator rejects legal queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7051">CALCITE-7051</a>] `NATURAL JOIN` and `JOIN` with `USING` does not match the appropriate columns when `caseSensitive` is `false`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7072">CALCITE-7072</a>] Validator should not insert aliases on subexpressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7162">CALCITE-7162</a>] `AggregateMergeRule` type mismatch on `MIN`/`MAX`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4756">CALCITE-4756</a>] When subquery include `NULL` value, Calcite should return the right result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7050">CALCITE-7050</a>] Invalid unparse for `FULL JOIN` in MySQLDialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7048">CALCITE-7048</a>] Derived types with `FLOAT` type arguments are handled incorrectly in Presto
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7047">CALCITE-7047</a>] Improve Volcano planner selection of sort conversion rules
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7044">CALCITE-7044</a>] Add internal operator `CAST NOT NULL` to enhance rewrite `COALESCE` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7233">CALCITE-7233</a>] `SqlToRelConverter` throws `UnsupportedOperationException` after the introduction of the internal `CAST_NOT_NULL` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7043">CALCITE-7043</a>] Type inferred for `SqlItemOperator` has incorrect nullability
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7032">CALCITE-7032</a>] Simplify `NULL > ALL (ARRAY[1,2,NULL])` to `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7024">CALCITE-7024</a>] Decorrelator does not always produce a query with the same type signature
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6952">CALCITE-6952</a>] JDBC adapter for StarRocks generates incorrect SQL for `REAL` datatype
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6950">CALCITE-6950</a>] Use `ANY` operator to check if an element exists in an array throws exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6386">CALCITE-6386</a>] Elasticsearch adapter throws `NullPointerException` when used with model.json and no username, password or pathPrefix
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6080">CALCITE-6080</a>] The simplified form after applying `AggregateReduceFunctionsRule` is giving wrong results for `STDDEV`, `Covariance` with `double` and `decimal` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4993">CALCITE-4993</a>] Simplify `EQUALS` or `NOT-EQUALS` with other number comparison
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4915">CALCITE-4915</a>] Test for query with unqualified common column and `NATURAL JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4723">CALCITE-4723</a>] Check whether JDBC adapter generates `GROUP BY ()` against Oracle, DB2, MSSQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1583">CALCITE-1583</a>] Wrong results for query with correlated subqueries with aggregate subquery expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7053">CALCITE-7053</a>] In `HepPlanner`, move down the collectGarbage to topological order for better optimizer performance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7049">CALCITE-7049</a>] When performing garbage collection, `HepPlanner` should clear the metadata cache
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7221">CALCITE-7221</a>] Make `HepPlanner.getVertexParents()` protected
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7219">CALCITE-7219</a>] Enhance functional dependency computation performance using the existing caching mechanisms
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7215">CALCITE-7215</a>] Simplify `SEARCH` operand in `RexSimplify.simplifySearch`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7203">CALCITE-7203</a>] `IntersectToSemiJoinRule` should compute once the join keys and reuse them to avoid duplicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7199">CALCITE-7199</a>] Improve column uniqueness computation for Join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7174">CALCITE-7174</a>] Improve lossless cast detection for numeric types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7173">CALCITE-7173</a>] Improve `RelMdDistinctRowCount` estimation for lossless casts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7155">CALCITE-7155</a>] Some optimization can be done according to error prone suggestions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7153">CALCITE-7153</a>] Mixed wildcards of `_` and `%` need to be simplified in `LIKE` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7141">CALCITE-7141</a>] Add missing getter to `FunctionSqlType`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7130">CALCITE-7130</a>] `DiffRepository` does not enforce any order on XML resources
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5716">CALCITE-5716</a>] Two level nested correlated subquery translates to incorrect `ON` condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3190">CALCITE-3190</a>] ElasticsearchJson throws `Exception` when `visitMappingProperties`
* Add getter method for `Uncollect.itemAliases`

#### Build and test suite
{: #build-1-41-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7129">CALCITE-7129</a>] Drop `@RuleConfig` annotation used in Quidem tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7060">CALCITE-7060</a>] Enable dumping high-level plans in quidem tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7179">CALCITE-7179</a>] Improve error message for QuidemTest
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7235">CALCITE-7235</a>] Support Flexible HEP and Volcano Planner Rule Configuration in Quidem Tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7253">CALCITE-7253</a>] Add default programs like `DecorrelateProgram` to the Hep-Rule Test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7071">CALCITE-7071</a>] Add test for replacing `JOIN` node with its child node when `JOIN` condition is `false`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7161">CALCITE-7161</a>] Calcite-snapshots Jenkins builds fail due to corrupted caches
* Enable some disabled quidem tests

#### Web site and documentation
{: #site-1-41-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7137">CALCITE-7137</a>] Small nit: method name wrong in documentation for hint strategy
* Add link to new blog post on Calcite constant folding
* Update ASF logo links
* Fix aspect ratio for ASF logos

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.40.0">1.40.0</a> / 2025-05-28
{: #v1-40-0}

This release comes 2 months after [1.39.0](#v1-39-0),
contains contributions from 20 contributors, and resolves 102 issues.

Highlights include
the addition of several improvements and additional optimization rules, notably advanced set operation handling with new rules for converting INTERSECT to semi-joins and EXISTS subqueries, MINUS to anti-joins and filters, and optimizing UNIONs with common sources,
join optimization is improved through predicate expansion from disjunctions and specialized handling of complex join conditions,
additional optimizations include new rules for MIN/MAX aggregates and smarter filter-sort interactions,
addition of Doris, DuckDB, SQLite, and Trino dialects, as well as improved support for ClickHouse,
support for aliases referencing lateral columns,
support for defining which rule sets to apply for individual Quidem tests.

Contributors to this release:
Alessandro Solimando (release manager),
Chuxin Chen,
Evgeniy Stanilovsky,
Julian Hyde,
Juntao Zhang,
Kurt Alfred Kluever,
Mihai Budiu,
Niels Pardon,
Ruben Quesada Lopez,
Sergey Nuyanzin,
Silun Dong,
Stamatis Zampetakis,
suibianwanwan,
sulees,
Ulrich Kramer,
wangdiao,
Wei Zhou,
Xiong Duan,
Yu Xu,
Zhen Chen,
zhuyufeng

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 23;
Guava versions 21.0 to 33.3.0-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-40-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6920">CALCITE-6920</a>]
The fix introduces a new property of the type system called `mapKeysCanBeNullable()` which indicates if keys in a map can be nullable.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6901">CALCITE-6901</a>]
changes the way `SINGLE_VALUE` is rewritten `MySQL` dialect leading to a different exception thrown in case of multiple values.
Before: `SQL error [1140] [42000]: In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column '*****'; this is incompatible with sql_mode=only_full_group_by`
After: `SQL error [1242] [21000]: Subquery returns more than 1 row`

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6944">CALCITE-6944</a>]
`toSqlString` now doesn't add an extra pair of parentheses for table functions.
Before: `F(A => (TABLE T PARTITION BY F1 ORDER BY F2), B => 1)`
After: `F(A => TABLE T PARTITION BY F1 ORDER BY F2, B => 1)`

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6964">CALCITE-6964</a>]
`SqlDelete#getOperandList` now returns the elements from the source `SELECT` component.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6989">CALCITE-6989</a>]
`RexBuilder#makeIn` now creates a `SEARCH` expression for `ARRAY` literals, similarly to what it does for `ROW` literals.
Taking `RexBuilder#makeIn($0, ARRAY [100, 200], ARRAY [300, 400])` as an example you have:
Before: `OR(=($0, ARRAY(100, 200)), =($0, ARRAY(300, 400)))`
After: `SEARCH($0, Sarg[[100:INTEGER, 200:INTEGER]:INTEGER NOT NULL ARRAY, [300:INTEGER, 400:INTEGER]:INTEGER NOT NULL ARRAY]:INTEGER NOT NULL ARRAY)`

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6959">CALCITE-6959</a>]
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6961">CALCITE-6961</a>]
Addition of non-default methods for `LogicalAsofJoin` and `LogicalRepeatUnion`, respectively, to `RelShuttle`.

#### New features
{: #new-features-1-40-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6878">CALCITE-6878</a>] Implement `FilterSortTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6836">CALCITE-6836</a>] Add Rule to convert `INTERSECT` to `EXISTS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6900">CALCITE-6900</a>] Support `Char` type cast in ClickHouse Dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6825">CALCITE-6825</a>] Add support for `ALL`, `SOME`, `ANY` in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6888">CALCITE-6888</a>] Doris dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6820">CALCITE-6820</a>] Trino dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6891">CALCITE-6891</a>] Implement `IntersectReorderRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6880">CALCITE-6880</a>] Implement `IntersectToSemiJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6893">CALCITE-6893</a>] Remove agg from Union children in `IntersectToDistinctRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6948">CALCITE-6948</a>] Implement `MinusToAntiJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6927">CALCITE-6927</a>] Add rule for join condition remove `IS NOT DISTINCT FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6930">CALCITE-6930</a>] Implementing `JoinConditionOrExpansionRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6914">CALCITE-6914</a>] Expand join-dependent predicates from disjunction
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6953">CALCITE-6953</a>] Extend `UnionEliminatorRule` to support `Intersect` and `Minus`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6966">CALCITE-6966</a>] Change `JoinConditionOrExpansionRule` name and accept more predicates that will allow the expansion to be performed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6969">CALCITE-6969</a>] Support ClickHouse in `SqlLibrary`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6973">CALCITE-6973</a>] Add rule to convert `Minus` to `Filter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6988">CALCITE-6988</a>] DuckDB dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6946">CALCITE-6946</a>] Expand predicates from disjunction for inputs of Join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6939">CALCITE-6939</a>] Add support for Lateral Column Alias
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6985">CALCITE-6985</a>] Add rule to transform `MIN`/`MAX` with `ORDER BY` and `LIMIT 1`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7000">CALCITE-7000</a>] Extend `IntersectToSemiJoinRule` to support n-way inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6997">CALCITE-6997</a>] SQLite dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7002">CALCITE-7002</a>] Create an optimization rule to eliminate `UNION` from the same source with different filters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7019">CALCITE-7019</a>] Simplify `NULL IN (20, 10)` to `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7008">CALCITE-7008</a>] Extend `MinusToAntiJoinRule` to support n-way inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6951">CALCITE-6951</a>] Add `STRING_TO_ARRAY` function(enabled in PostgreSQL Library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7014">CALCITE-7014</a>] Support `EQUAL`/`GreaterThanOrEqual`/`LessThanOrEqual` expressions to `RexNode` In `CalcitePrepare`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7030">CALCITE-7030</a>] Enhance `TopologicalOrderIterator` to support `BOTTOM_UP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6887">CALCITE-6887</a>] `ReduceExpressionsRule` applied to '`IN` subquery' should make the values distinct if the subquery is a `Values` composed of literals

#### Dependency version upgrade
{: #dependency-1-40-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6975">CALCITE-6975</a>] Upgrade `Quidem` version to 0.12
* Bump `nokogiri` from 1.18.2 to 1.18.8 in `/site`
* Bump `json` from 2.10.1 to 2.10.2 in `/site`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7018">CALCITE-7018</a>] Upgrade `Janino` from 3.1.11 to 3.1.12

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-40-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6875">CALCITE-6875</a>] `EnumerableFilterRule`/`EnumerableProjectRule` should not convert a `Logical Filter`/`Project` to `Enumerable Filter`/`Project` when it contains Subquery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6892">CALCITE-6892</a>] `CHAR_LENGTH` Function is not recognized in DerbySQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6901">CALCITE-6901</a>] `SINGLE_VALUE` rewrite to wrong sql in MySQL dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6903">CALCITE-6903</a>] `CalciteSchema#getSubSchemaMap` must consider implicit sub-schemas
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6897">CALCITE-6897</a>] `AbstractConverter` of root node is not needed in topdown mode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6431">CALCITE-6431</a>] Implement the `SINGLE_VALUE` aggregation in `HiveSqlDialect` And `SparkSQLDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6910">CALCITE-6910</a>] `RelToSql` does not handle `ASOF` joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6913">CALCITE-6913</a>] Some casts inserted by type coercion do not have source position information
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6834">CALCITE-6834</a>] In query that applies `COALESCE` to nullable `SUM`,`EnumerableProjectToCalcRule` throws `AssertionError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6920">CALCITE-6920</a>] The type derived for a cast to `INT ARRAY` always has non-nullable elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2109">CALCITE-2109</a>] MongoAdapter: Support `in` condition with `and` condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6911">CALCITE-6911</a>] `SqlItemOperator.inferReturnType` throws `AssertionError` for out of bounds accesses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6909">CALCITE-6909</a>] ClickHouse dialect should limit the Precision and Scale of the `Decimal` type to be within 76
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6931">CALCITE-6931</a>] `STARTSWITH`/`ENDSWITH` in SPARK should not convert to `STARTS_WITH`/`ENDS_WITH`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6835">CALCITE-6835</a>] Invalid unparse for `IS TRUE`,`IS FALSE`,`IS NOT TRUE` and `IS NOT FALSE` in `StarRocksDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6904">CALCITE-6904</a>] `IS_NOT_DISTINCT_FROM` is incorrectly handled by `EnumerableJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6936">CALCITE-6936</a>] Table function parameter matching should always be case-insensitive
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6923">CALCITE-6923</a>] `REGEXP_REPLACE_PG_...`: backward references behave differently than in postgres
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6921">CALCITE-6921</a>] `REGEXP_REPLACE` with empty string causes `Exception`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6943">CALCITE-6943</a>] Calcite JDBC adapter for Hive should translate `APPROX_COUNT_DISTINCT` to `COUNT DISTINCT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6938">CALCITE-6938</a>] Support zero value creation of nested data types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6941">CALCITE-6941</a>] `Array`/`Map` value constructor is unparsed incorrectly in ClickHouse
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6945">CALCITE-6945</a>] Use `LITERAL_AGG` to simplify `SubQueryRemoveRule` by avoiding the extra Project
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6949">CALCITE-6949</a>] ClickHouse not support `floor` `date` to `SECOND`/`MILLISECOND`/`MICROSECOND`/`NANOSECOND`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6840">CALCITE-6840</a>] Hive/Phoenix Dialect should not cast to `REAL` type directly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6959">CALCITE-6959</a>] Support `LogicalAsofJoin` in `RelShuttle`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6958">CALCITE-6958</a>] JDBC adapter for MySQL not support `floor` `date` to `MILLISECOND`/`MICROSECOND`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6954">CALCITE-6954</a>] `SqlTypeFactoryImpl#leastRestrictive` returns non-canonical collection types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6961">CALCITE-6961</a>] Support `LogicalRepeatUnion` in `RelShuttle`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6955">CALCITE-6955</a>] `PruneEmptyRules` does not handle the all attribute of `SetOp` correctly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2636">CALCITE-2636</a>] SQL parser has quadratic running time when SQL string is very large
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6944">CALCITE-6944</a>] Align `toSqlString` with SQL std for Table Args in PTF
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6964">CALCITE-6964</a>] `SqlDelete#getOperandList` return operands' both order and size not match with `SqlDelete#setOperand`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6967">CALCITE-6967</a>] Unparsing `STARTS_WITH`/`ENDS_WITH`/`BIT` functions is incorrect for the Clickhouse dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5985">CALCITE-5985</a>] `FilterTableFunctionTransposeRule` should not use "Logical" `RelNodes`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6980">CALCITE-6980</a>] `RelJson` cannot serialize binary literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6974">CALCITE-6974</a>] Default typesystem has incorrect limits for `DECIMAL` for Presto/MySQL/Phoenix
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6979">CALCITE-6979</a>] Invalid unparse for `IS TRUE`,`IS FALSE`,`IS NOT TRUE` and `IS NOT FALSE` in `ClickHouseDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6594">CALCITE-6594</a>] `RelMdSize` does not handle `ARRAY` constructor calls
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6984">CALCITE-6984</a>] `FamilyOperandTypeChecker` with a Predicate describing optional arguments does not reject mistyped expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6986">CALCITE-6986</a>] Parser rejects SQL sources that produce an empty statement list
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6983">CALCITE-6983</a>] `SortJoinTransposeRule` should not push `SORT` past a `JOIN` when `SORT`'s fetch is `DynamicParam`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6432">CALCITE-6432</a>] Infinite loop for `JoinPushTransitivePredicatesRule` when there are multiple project expressions reference the same input field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6992">CALCITE-6992</a>] `RelJson` cannot serialize `UUID` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6989">CALCITE-6989</a>] Enhance `RexBuilder#makeIn` to create `SEARCH` for `ARRAY` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6977">CALCITE-6977</a>] Unparse `DELETE` SQL throws unsupported exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6981">CALCITE-6981</a>] Runtime conversion of `DECIMAL ARRAY` to `INT ARRAY` fails with a `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6995">CALCITE-6995</a>] Support `FULL JOIN` in StarRocks/Doris Dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5387">CALCITE-5387</a>] Type-mismatch on nullability in `JoinPushTransitivePredicatesRule` `RelRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6999">CALCITE-6999</a>] Invalid unparse for `TRIM` in `PrestoDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7006">CALCITE-7006</a>] Incorrect `left join` results with `IS NOT DISTINCT FROM` under specific plan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6962">CALCITE-6962</a>] `Exists` subquery returns incorrect result when `or` condition involves null column
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7005">CALCITE-7005</a>] Invalid unparse for `IS TRUE`,`IS FALSE`,`IS NOT TRUE` and `IS NOT FALSE` in Hive/Presto Dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6991">CALCITE-6991</a>] Validator cannot infer type for `COALESCE` when call is not expanded
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7013">CALCITE-7013</a>] Support building `RexLiterals` from `Character` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7001">CALCITE-7001</a>] Cast of malformed literal to `TIMESTAMP WITH LOCAL TIME ZONE` need to throw informative error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7025">CALCITE-7025</a>] Verifying the Quantify operator without compatible types, should throw an exception about the Quantify Operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6866">CALCITE-6866</a>] `PostgreSQLDialect` support to unparse `LISTAGG` aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7022">CALCITE-7022</a>] Decouple `ModelHandler` from `CalciteConnection`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5638">CALCITE-5638</a>] Columns trimmer need to consider sub queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-7027">CALCITE-7027</a>] Improve error message in case of several `UNION`, `INTERSECT`, `EXCEPT` in a query
* Documentation Supplement for `MinusToAntiJoinRule`
* Use `StandardCharsets` in `RuleMatchVisualizer.java`

#### Build and test suite
{: #build-1-40-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6895">CALCITE-6895</a>] Change `JdbcTest.testVersion` to strictly match minor version in `gradle.properties`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6915">CALCITE-6915</a>] Generalize terminology Linter to allow pattern based checks in commit messages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6960">CALCITE-6960</a>] The tests for `SemiJoinRemoveRule` should explicitly include a semi join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6957">CALCITE-6957</a>] The `RelOptRulesTest` tests should fail if the xml file contains tests that do not exist in Java
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6335">CALCITE-6335</a>] Quidem tests should allow specifying optimization passes to apply to programs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6883">CALCITE-6883</a>] Add Javadoc for `RelRoot#isTrivial` variants and refactor related tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6998">CALCITE-6998</a>] The command `!set planner-rules` does not support rules with multiple `Config`


#### Web site and documentation
{: #site-1-40-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6934">CALCITE-6934</a>] The examples for DDL extension on the official website cannot run
* Update documentation for example0 in `RelBuilderExample`

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.39.0">1.39.0</a> / 2025-03-16
{: #v1-39-0}

This release comes 5 months after [1.38.0](#v1-38-0),
contains contributions from 45 contributors, and resolves 209 issues.
Highlights include
the support of the `VARIANT` and `UUID` data types,
the support of checked arithmetic,
the addition of an optimal join enumeration algorithm based on dynamic programming (DPhyp),
new operators and data type support in Arrow adapter,
enhanced SQL compatibility with additional functions across Oracle, PostgreSQL, Hive, Spark, and MSSQL.

Contributors to this release:
Aleksey Plekhanov,
Alessandro Solimando,
Anton Kovalevsky,
Binhua Hu,
Cancai Cai,
Claude Brisson,
Clay Johnson,
Dmitry Sysolyatin,
Dongsheng He,
Francis Chuang,
Heng Xiao,
Hongyu Guo,
Hugh Pearse,
Illes Solt,
Jiajun Xie,
Joey Tong,
Julian Hyde,
Krisztian Kasa,
Lino Rosa,
Mihai Budiu,
Niels Pardon,
Oliver Lee,
Qi Zhu,
Rafael Acevedo,
Ruben Quesada Lopez,
Silun Dong,
Sreeharsha Ramanavarapu,
Stamatis Zampetakis (release manager),
suibianwanwan,
Tanner Clary,
tison,
TJ Banghart,
Ulrich Kramer,
Viggo Chen,
Vikram Ahuja,
Wang Zhao,
Xiaochen Zhou,
Xiong Duan,
Yanjing Wang,
YiwenWu,
Yu Xu,
Zhe Hu,
Zhen Chen,
Zhengqiang Duan,
Zoltan Haindrich.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 23;
Guava versions 21.0 to 33.3.0-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-39-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6764">CALCITE-6764</a>]
introduces a new method
`RelDataTypeFactory#enforceTypeWithNullability` in the existing
`RelDataTypeFactory` interface.  The behavior of the new function is
similar to the existing API `createTypeWithNullability`; however, the
existing implementations of the `createTypeWithNullability` API cannot
create nullable record (`ROW`) types.  Nullable record types are
legitimate in several SQL dialects.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6685">CALCITE-6685</a>]
introduces support for checked arithmetic on short integer types.  A
new `SqlConformance.checkedArithmetic()` attribute is added to control
this behavior. The `BIG_QUERY` and `SQL_SERVER_2008` conformance have
been changed to use checked arithmetic, matching the specification of
these dialects.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6704">CALCITE-6704</a>]
Limit result size of `RelMdUniqueKeys` handler. Certain query patterns can lead
to an exponentially large number of unique keys that can cause crashes and OOM
errors. To prevent this kind of issues the `RelMdUniqueKeys` handler is now using
a limit to restrict the number of keys for each relational expression. The limit
is set to `1000` by default. The value is reasonably large to ensure that
most common use-cases will not be affected and at the same time bounds exponentially
large results set to a manageable value. Users that need a bigger/smaller limit
should create a new instance of `RelMdUniqueKeys` and register it using the
metadata provider of their choice.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6728">CALCITE-6728</a>]
introduces new methods to lookup tables and sub schemas inside schemas.
The methods used before (`Schema:getTable(String name)`, `Schema:getTableNames()`,
`Schema.getSubSchema(String name)` and `Schema.getSubSchemaNames(String name)`)
have been marked as deprecated.

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6766">CALCITE-6766</a>] Move `DATEADD` and `DATEDIFF` from PostgreSQL to Redshift library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6664">CALCITE-6664</a>] Replace `GREATEST`, `LEAST` functions in Spark library with the implementation of PostgreSQL Library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4758">CALCITE-4758</a>] Wrong result when `SOME` sub-query in `SqlNodeList` is converted to `VALUES`

#### New features
{: #new-features-1-39-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4918">CALCITE-4918</a>] Support `VARIANT` data type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6685">CALCITE-6685</a>] Support checked arithmetic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6846">CALCITE-6846</a>] Support basic DPhyp join reorder algorithm
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5409">CALCITE-5409</a>] Implement `BatchNestedLoopJoin` for JDBC
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6738">CALCITE-6738</a>] Support a `UUID` type natively
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6668">CALCITE-6668</a>] Support `IS TRUE`/`IS FALSE` operator in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6760">CALCITE-6760</a>] Support `TIME` data type in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6690">CALCITE-6690</a>] Support `DECIMAL` with precision and scale in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6730">CALCITE-6730</a>] Add `CONVERT` function (enabled in Oracle library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6666">CALCITE-6666</a>] Support Oracle `SYSDATE` and `SYSTIMESTAMP` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6821">CALCITE-6821</a>] Support `CRC32` function for Hive and Spark library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6844">CALCITE-6844</a>] Enable various existing `ARRAY` functions in Hive
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6800">CALCITE-6800</a>] Enable a few existing functions to Hive library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6831">CALCITE-6831</a>] Add `ARRAY_SLICE` function（enabled in Hive Library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6689">CALCITE-6689</a>] Add `INSTR` function in Hive library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6815">CALCITE-6815</a>] Support `BIN` function for Spark and Hive Library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6812">CALCITE-6812</a>] Support `BASE64` and `UNBASE64` functions for Hive
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6805">CALCITE-6805</a>] Support `HEX` function for Hive and Spark Library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4860">CALCITE-4860</a>] Support `NULLS FIRST` and `NULLS LAST` query in Elasticsearch adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6726">CALCITE-6726</a>] Support `%` (modulo) operator in MSSQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6678">CALCITE-6678</a>] Support `DUAL` table query when db provides this feature
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6645">CALCITE-6645</a>] Support user-defined function without parentheses when db dialect's `allowNiladicParentheses` property is false
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6663">CALCITE-6663</a>] Support `SPLIT_PART` function for PostgreSQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5612">CALCITE-5612</a>] Support PostgreSQL's `SET TRANSACTION` command in Babel parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6643">CALCITE-6643</a>] Enable `LENGTH`/`CHAR_LENGTH` function in `PrestoSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6633">CALCITE-6633</a>] Add `CEILING` to MSSQL dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6612">CALCITE-6612</a>] Add `DATE_SUB` function(enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6618">CALCITE-6618</a>] Support `NOT EQUALS` operator in Arrow adapter

#### Dependency version upgrade
{: #dependency-1-39-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6871">CALCITE-6871</a>] Upgrade avatica from 1.25.0 to 1.26.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6794">CALCITE-6794</a>] Site Gemfile contains vulnerable ruby libraries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6782">CALCITE-6782</a>] Upgrade Cassandra to 4.1.6 and Cassandra driver to 4.18.1

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-39-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6885">CALCITE-6885</a>] `SqlToRelConverter#convertUsing` should not fail if `commonTypeForBinaryComparison` returns null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6650">CALCITE-6650</a>] Optimize the `IN`/`SOME` sub-query using metadata row count
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6877">CALCITE-6877</a>] Generate `LogicalProject` in `RelRoot.project()` when mapping is not name trivial
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6879">CALCITE-6879</a>] Support `APPROX_DISTINCT_COUNT` for more dialects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6876">CALCITE-6876</a>] Druid Adapter support more functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6788">CALCITE-6788</a>] `LoptOptimizeJoinRule` should be able to delegate costs to the planner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6870">CALCITE-6870</a>] `FilterToCalcRule`/`ProjectToCalcRule` should not convert a `Filter`/`Project` to `Calc` when it contains sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6874">CALCITE-6874</a>] `FilterCalcMergeRule`/`ProjectCalcMergeRule` should not merge a `Filter`/`Project` to `Calc` when it contains sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6873">CALCITE-6873</a>] `FilterProjectTransposeRule` should not push the `Filter` past the `Project` when the `Filter` contains a sub-query with correlation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6867">CALCITE-6867</a>] Druid Adapter transforms an SQL `NOT IN` filter to a Druid `IN` filter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6850">CALCITE-6850</a>] `ProjectRemoveRule` with two projects does not keep field names from the top one
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6864">CALCITE-6864</a>] `ProjectAggregateMergeRule` loses the project's field names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6652">CALCITE-6652</a>] `RelDecorrelator` can't decorrelate query with `LIMIT` 1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6837">CALCITE-6837</a>] Invalid code generated for `ROW_NUMBER` function in `Enumerable` convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6274">CALCITE-6274</a>] Join between Elasticsearch indexes returns empty result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6853">CALCITE-6853</a>] Nested window aggregate throws `UnsupportedOperationException` with the default `ValidatorConfig`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6847">CALCITE-6847</a>] ClickHouse doesn't support `TRUE`/`FALSE` keywords in join predicate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6819">CALCITE-6819</a>] MSSQL doesn't support `TRUE`/`FALSE` keywords in join predicate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6832">CALCITE-6832</a>] Redundant `fields`/`nullable` entries in `STRUCT` serialization to JSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6839">CALCITE-6839</a>] SUM function throws overflow exceptions due to incorrect return types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6833">CALCITE-6833</a>] JDBC adapter generates invalid table alias for semi-join in `UNION`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6824">CALCITE-6824</a>] Sub-query in join conditions rewrite fails if referencing a column from the right-hand side table
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6838">CALCITE-6838</a>] `RelToSqlConverter` should generate double parentheses when the input to `UNNEST` is a query statement
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6785">CALCITE-6785</a>] `RelToSqlConverter` generate wrong sql when `UNNEST` has a correlate variable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6804">CALCITE-6804</a>] Anti-join with `WHERE NOT EXISTS` syntax has corrupted condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6817">CALCITE-6817</a>] Add string representation of default nulls direction for `RelNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6818">CALCITE-6818</a>] Write `LIMIT` for fetch operations in Snowflake
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6790">CALCITE-6790</a>] Write `LIMIT` for fetch operations in Vertica
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6813">CALCITE-6813</a>] `UNNEST` infers incorrect nullability for the result when applied to an array that contains nullable `ROW` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6796">CALCITE-6796</a>] Convert Type from `BINARY` to `VARBINARY` in PrestoDialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6771">CALCITE-6771</a>] Convert Type from `FLOAT` to `DOUBLE` in PrestoDialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6503">CALCITE-6503</a>] `JdbcAdapter` cannot push down `NOT IN` sub-queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6303">CALCITE-6303</a>] UNION with CTE(s) results in exception during query validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4561">CALCITE-4561</a>] Wrong results for plan with `EnumerableHashJoin` (semi) on nullable colunms
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6791">CALCITE-6791</a>] Search pattern during matching in `REPLACE` function should be case insensitive in MSSQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6786">CALCITE-6786</a>] `ANY`/`SOME` operator yields multiple rows in correlated queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2295">CALCITE-2295</a>] Correlated sub-query with project generates wrong plan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6756">CALCITE-6756</a>] Preserve `CAST` of `STRING` operand in binary comparison for PostgreSQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6778">CALCITE-6778</a>] `SOME` rewrite for correlated queries does not handle null values correctly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6764">CALCITE-6764</a>] Field access from a nullable `ROW` should be nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6744">CALCITE-6744</a>] `RelMetadataQuery.getColumnOrigins` should return null when column origin includes correlation variables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6754">CALCITE-6754</a>] Remove deprecated method calling in `Driver`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5626">CALCITE-5626</a>] Sub-query with fully-qualified table name throws 'table not found' during validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6301">CALCITE-6301</a>] Following "must-filter" columns, add "bypass" columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6776">CALCITE-6776</a>] Multiple expanded `IS NOT DISTINCT FROM` cannot be collapsed back
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6779">CALCITE-6779</a>] Casts from `UUID` to `DATE` should be invalid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6777">CALCITE-6777</a>] Conversion between `UUID` and `BINARY` produces wrong results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6774">CALCITE-6774</a>] `REPLACE` function returns wrong result when search pattern is an empty string
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6413">CALCITE-6413</a>] `SqlValidator` does not invoke `TypeCoercionImpl::binaryComparisonCoercion` for both `NATURAL` and `USING` join conditions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6775">CALCITE-6775</a>] `ToChar` and `ToTimestamp` PG implementors should use translator's root instead of creating a new root expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6770">CALCITE-6770</a>] Preserve column names when casts are inserted in projects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6745">CALCITE-6745</a>] UDF without parameters cannot be validated when use default conformance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6762">CALCITE-6762</a>] Preserving the `CAST` conversion for operands in Presto
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6749">CALCITE-6749</a>] `RelMdUtil#setAggChildKeys` may return an incorrect result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6699">CALCITE-6699</a>] Invalid unparse for `VARCHAR` in StarRocksDialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3772">CALCITE-3772</a>] `RelFieldTrimmer` incorrectly trims fields when the query includes correlated sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6751">CALCITE-6751</a>] Reduction of `CAST` from string to interval is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6759">CALCITE-6759</a>] `RelToSqlConverter` returns the wrong result when `Aggregate` is on `Sort`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6759">CALCITE-6759</a>] `SqlToRelConverter` should not remove `ORDER BY` in sub-query if it has an `OFFSET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6761">CALCITE-6761</a>] StarRocks generates incorrect SQL for certain units in the `EXTRACT` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6746">CALCITE-6746</a>] `ProjectWindowTranspose` rule is unsound
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6727">CALCITE-6727</a>] Column uniqueness constrain should only apply to inner join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6649">CALCITE-6649</a>] Enhance `RelMdPredicates` pull up predicate from project
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6740">CALCITE-6740</a>] `RexToLixTranslator` generates code with many redundant structures
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6742">CALCITE-6742</a>] `StandardConvertletTable.convertCall` loses casts from `ROW` comparisons
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6741">CALCITE-6741</a>] The type of a comparison is nullable when either operand is nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6665">CALCITE-6665</a>] Add `isEmpty` metadata to check if a relational expression returns no rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6691">CALCITE-6691</a>] `QUALIFY` on project references wrong columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6735">CALCITE-6735</a>] Type coercion for comparisons does not coerce `ROW` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6734">CALCITE-6734</a>] `RelFieldTrimmer` should trim `Aggregate`'s input fields which are arguments of unused aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6736">CALCITE-6736</a>] Validator accepts comparisons between arrays, multisets, maps without regard to element types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6737">CALCITE-6737</a>] `LoptOptimizeJoinRule` can not identify selfjoin on unique join keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6725">CALCITE-6725</a>] The caching mechanism key in `ElasticsearchSchemaFactory` is affected by the order of hosts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6733">CALCITE-6733</a>] Type inferred by coercion for comparisons with decimal is too narrow
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6700">CALCITE-6700</a>] MySQL `BIT_COUNT` function should return result when parameter is `BOOLEAN`, `STRING`, `DATE`, `TIME` and `TIMESTAMP` type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6566">CALCITE-6566</a>] JDBC adapter should generate `PI` function with parentheses in most dialects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6221">CALCITE-6221</a>] JDBC adapter generates invalid query when the same table is joined multiple times
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6714">CALCITE-6714</a>] Cast literal to interval gives the wrong result if literal is casted
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6715">CALCITE-6715</a>] Enhance `RelFieldTrimmer` to trim `LogicalCorrelate` nodes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6146">CALCITE-6146</a>] Target charset should be used when comparing two strings through `CONVERT`/`TRANSLATE` function during validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6723">CALCITE-6723</a>] Type inference for `ARRAY_INSERT` function is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6721">CALCITE-6721</a>] Incorrect implementation of `SqlFunction.checkedDivide`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6711">CALCITE-6711</a>] Functions whose output value can be null should return a nullable type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6720">CALCITE-6720</a>] Refactor cross product logic in `RelMdUniqueKeys#getPassedThroughCols` using `Linq4j#product`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6688">CALCITE-6688</a>] Allow operators of `SqlKind.SYMMETRICAL` to be reversed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4954">CALCITE-4954</a>] Group `TEXT` field failed in Elasticsearch adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6713">CALCITE-6713</a>] `NVL2`'s return data type should be nullable if and only if at least one of the second and third parameters are nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6712">CALCITE-6712</a>] `FROM_BASE64` and `PARSE_URL` return data type should always be nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6709">CALCITE-6709</a>] Parser accepts a call to `TRIM` with no arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6706">CALCITE-6706</a>] Checked arithmetic does not take effect in sub-queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6707">CALCITE-6707</a>] Type inference for `CHR` function is wrong
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6684">CALCITE-6684</a>] Support Arrow filter pushdown conditions that have subexpressions of a decimal type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6705">CALCITE-6705</a>] Allow for dialect-specific unparsing for numeric literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6640">CALCITE-6640</a>] `RelMdUniqueKeys` generates non-minimal keys when columns are repeated in projections
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6703">CALCITE-6703</a>] `RelJson` cannot handle timestamps prior to 1970-01-25 20:31:23.648
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5590">CALCITE-5590</a>] `NullPointerException` when converting `IN` expression that is used inside `SELECT` list and `GROUP BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6647">CALCITE-6647</a>] `SortUnionTransposeRule` should not push sort past a union when sort's fetch is `DynamicParam`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6586">CALCITE-6586</a>] Rules not firing due to `RelMdPredicates` returning `null` in `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6614">CALCITE-6614</a>] `InnodbFilterRule` incorrectly constructs condition when creating `InnodbFilter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6615">CALCITE-6615</a>] `BindableTableScan` `estimateRowCount` does not calculate push down filters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6680">CALCITE-6680</a>] `RexImpTable` erroneously declares `NullPolicy.NONE` for `IS_EMPTY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6674">CALCITE-6674</a>] Make `RelDecorrelator` rules configurable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6682">CALCITE-6682</a>] Framing unsupported error message lacks `LAG`/`LEAD` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4512">CALCITE-4512</a>] `GROUP BY` expression with argument name same with `SELECT` field and alias causes validation error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6677">CALCITE-6677</a>] `HAVING` clauses fail validation when type coercion is applied to `GROUP BY` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6651">CALCITE-6651</a>] Use `RelBuilder` in `SqlToRelConverter` to construct `Union`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6350">CALCITE-6350</a>] Unexpected result from `UNION` with literals expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6662">CALCITE-6662</a>] `RelJson.rangePointFromJson` cannot create Double numerics
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4590">CALCITE-4590</a>] Incorrect query result with fixed-length string
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6655">CALCITE-6655</a>] Aggregation of deeply nested window not detected when unparsing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6605">CALCITE-6605</a>] Lattice SQL supports complex column expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5532">CALCITE-5532</a>] `CompositeOperandTypeChecker` should check operands without type coercion first
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6642">CALCITE-6642</a>] `AggregateUnionTransposeRule` should account for changes in nullability of pushed down aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6641">CALCITE-6641</a>] Compiling programs with `ASOF` joins can report obscure errors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6607">CALCITE-6607</a>] `RexExecutor` can throw during evaluation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6639">CALCITE-6639</a>] Optimization that pulls up predicates causes `ASOF` JOIN validation failure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6632">CALCITE-6632</a>] Wrong optimization because window missing constants in digest
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6637">CALCITE-6637</a>] Date type results should not be automatically converted to `TIMESTAMP` in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6604">CALCITE-6604</a>] Add support for `SqlWindowTableFunction` in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5156">CALCITE-5156</a>] Support implicit integer types cast for `IN` sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6638">CALCITE-6638</a>] Expression simplification such as `1 > a or 1 <= a or a is null` to `TRUE` is incorrect when casts are not lossless
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6631">CALCITE-6631</a>] Common type for a comparison operator is wrong when comparing a Java type long with a SQL type `INTEGER`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6608">CALCITE-6608</a>] `RexBuilder#makeIn` should create `EQUALS` instead of `SEARCH` for single point values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6623">CALCITE-6623</a>] MongoDB adapter throws a `ClassCastException` when `Decimal128` or `Binary` types are used, or when a primitive value is cast to a string
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5036">CALCITE-5036</a>] Remove RexSimplify from RelMdPredicates#getPredicates to avoid performance regression
* Reduced the number of type checks
* Remove `IN_FENNEL` operator
* Remove unused properties in CalciteResource.properties
* Add method `ImmutableBitSet.stream()`
* Casts between time intervals do not require scaling
* Implement `VARIANT` functions `TYPEOF`, `VARIANTNULL`

#### Build and test suite
{: #build-1-39-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6865">CALCITE-6865</a>] Sonar analysis fails due to OOM
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6856">CALCITE-6856</a>] Add JOIN test for MongoDB adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6827">CALCITE-6827</a>] Build failure due to json-smart version mismatch
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6806">CALCITE-6806</a>] Add CI action to ensure site remains buildable after changes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6747">CALCITE-6747</a>] Multiple SLF4J bindings in Spark unit test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6810">CALCITE-6810</a>] Update tests for `CONVERT_TIMEZONE` and `CONCAT` function in RedShift library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6801">CALCITE-6801</a>] Linter should disallow tags such as 'Chore' in commit messages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6803">CALCITE-6803</a>] Publish website: error while trying to write to /home/
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5127">CALCITE-5127</a>] Enable tests in unnest.iq
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6780">CALCITE-6780</a>] `AbstractSqlTester` fails to build query for expression `TRIM(string)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6769">CALCITE-6769</a>] Migrate Build Scan publication to develocity.apache.org
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6732">CALCITE-6732</a>] `CHR` and `REPEAT` function are not covered by Redshift library in `SqlOperatorTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6724">CALCITE-6724</a>] `MockTable` support for multiple (individual & composite) keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6676">CALCITE-6676</a>] `DiffRepository` does not update log (_actual) file when assertion fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6635">CALCITE-6635</a>] Refactor Arrow adapter Test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6592">CALCITE-6592</a>] Add test for `RelMdPredicates` pull up predicate from `UNION` when it's input predicates include `NULL` values
* Add `IS_UNKNOWN` operator test in Arrow Adapter
* Add `TRIM` function unit test for Hsqldb

#### Web site and documentation
{: #site-1-39-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6758">CALCITE-6758</a>] Update Elasticsearch adapter tutorial document
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6698">CALCITE-6698</a>] Add Javadoc to `PartiallyOrderedSet#getNonChildren` and `getNonParents` to clarify their behavior
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6613">CALCITE-6613</a>] Make the Background code examples in Calcite official documentation clearer
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6610">CALCITE-6610</a>] ASF matomo integration for website analytics
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6845">CALCITE-6845</a>] Self-host website images
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6843">CALCITE-6843</a>] Self-host Lato font on website due to ASF's content security policy
* Site: Reformat `CONCAT_WS` and `REVERSE` document
* Site: Add talks from Calcite Meetup February 2025
* Update document for resolve in SqlValidatorScope
* Update javadoc for the fun connect string parameter
* Improve document in RelBuilder
* Modify `DAYNAME` and `MONTHNAME` doc description when set different locale

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.38.0">1.38.0</a> / 2024-10-15
{: #v1-38-0}

This release comes 5 months after [1.37.0](#v1-37-0),
contains contributions from 39 contributors, and resolves 165 issues.
Highlights include the
[`AS MEASURE`](https://issues.apache.org/jira/browse/CALCITE-4496)
clause to define measures and use them in
[simple queries](https://issues.apache.org/jira/browse/CALCITE-6519),
[`ASOF` join](https://issues.apache.org/jira/browse/CALCITE-6372),
the
[`EXCLUDE`](https://issues.apache.org/jira/browse/CALCITE-5855)
clause in window aggregates, Postgres-compatible implementations of the
[`TO_DATE`, `TO_TIMESTAMP`](https://issues.apache.org/jira/browse/CALCITE-6449)
and
[`TO_CHAR`](https://issues.apache.org/jira/browse/CALCITE-6358)
functions, and the extension of the type system to allow
[types with negative scale](https://issues.apache.org/jira/browse/CALCITE-6560).

Contributors to this release:
Aleksey Plekhanov,
Alessandro Solimando,
Barry Kelly,
Bowen Yang,
Cancai Cai,
Clay Johnson,
Cyril de Catheu,
Dawid Wysakowicz,
Evgeniy Stanilovsky,
Fan Luo,
Gian Merlino,
Ian Bertolacci,
Itiel Sadeh,
James Duong,
Jiabao Sun,
Jiajun Xie,
jianhong.hu,
Jie Cheng,
Julian Hyde (release manager),
Konstantin Orlov,
Krisztian Kasa,
Michael Mior,
Mihai Budiu,
Mou Wu,
Niels Pardon,
Nitish Kumar,
Norman Jordan,
Pranava B,
Rodrigo Rueda,
Ruben Quesada Lopez,
Sergey Nuyanzin,
Stamatis Zampetakis,
suibianwanwan,
Tim Grein,
TJ Banghart,
Wegdan Ghazi,
Xiong Duan,
YiwenWu,
Zoltan Haindrich.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 23;
Guava versions 21.0 to 33.3.0-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-38-0}

*Cast to DECIMAL*. In previous versions of Calcite the casts to
`DECIMAL` types were treated as no-ops. After the fix of
[<a href="https://issues.apache.org/jira/browse/CALCITE-6322">CALCITE-6322</a>],
calculations that use `DECIMAL` values may produce slightly
different results.

*Represention of floating point values in `RexLiteral`*.
Previously, floating point values were encoded into `BigDecimal`
values.  This caused precision loss
when representing the results of simplifying expressions whose
results are floating point.  After the fix of
[<a href="https://issues.apache.org/jira/browse/CALCITE-2067">CALCITE-2067</a>],
`RexLiteral` stores the value of a SQL `DOUBLE`, `FLOAT` or `REAL` values
using a Java `double`. The result of `RexLiteral.getValue()` accordingly
changes type in this case.

*Deprecated methods in `interface RelDataTypeSystem`*.
[<a href="https://issues.apache.org/jira/browse/CALCITE-6598">CALCITE-6598</a>]
deprecates methods `getMaxNumericScale()` and `getMaxNumericPrecision()`,
to be consistent with `getMinScale(SqlTypeName)` added in
[<a href="https://issues.apache.org/jira/browse/CALCITE-6560">CALCITE-6560</a>].
From 1.38, you should instead call `getMaxScale(DECIMAL)` and
`getMaxPrecision(DECIMAL)`. If you have overridden these methods, Calcite will
continue to call your overriding method in 1.38 but will cease in 1.39.
To avoid this *breaking change in 1.39*, during 1.38 you should move your
override logic to the `getMaxScale` and `getMaxPrecision` methods.

#### New features
{: #new-features-1-38-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6603">CALCITE-6603</a>]
  Lattice SQL supports generation of specified dialects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6560">CALCITE-6560</a>]
  Allow types with negative scale
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6576">CALCITE-6576</a>]
  In `SET` clause of `UPDATE` statement, allow column identifiers to be prefixed
  with table alias
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6584">CALCITE-6584</a>]
  Validate prefixed column identifiers in `SET` clause of `UPDATE` statement
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4838">CALCITE-4838</a>]
  Add `RoundingMode` in `RelDataTypeSystem` to specify the rounding behavior
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6020">CALCITE-6020</a>]
  Add planner rule, `class ProjectOverSumToSum0Rule`, that converts `SUM` to
  `SUM0`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6372">CALCITE-6372</a>]
  Add `ASOF` join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6519">CALCITE-6519</a>]
  Support non-aggregate query that uses measure in `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4496">CALCITE-4496</a>]
  Measure columns (`SELECT ... AS MEASURE`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5802">CALCITE-5802</a>]
  In `RelBuilder`, add method `aggregateRex`, to allow aggregating complex
  expressions such as "`1 + SUM(x + 2)`"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6444">CALCITE-6444</a>]
  Add a function library for Amazon Redshift
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6427">CALCITE-6427</a>]
  Use a higher precision for `DECIMAL` intermediate results for some aggregate
  functions like `STDDEV`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5855">CALCITE-5855</a>]
  Support frame exclusion in window functions, e.g.
  `OVER (... EXCLUDE CURRENT ROW)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6365">CALCITE-6365</a>]
  Support `RETURNING` clause of `JSON_QUERY` function

New functions:
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3592">CALCITE-3592</a>]
  Implement `BITNOT` scalar function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6527">CALCITE-6527</a>]
  Add `DATE_ADD` function (enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6549">CALCITE-6549</a>]
  Add `LOG1P` function (enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3779">CALCITE-3779</a>]
  Implement `BITAND`, `BITOR`, `BITXOR` scalar functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3697">CALCITE-3697</a>]
  Implement `BITCOUNT` scalar function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5807">CALCITE-5807</a>]
  Add `SUBSTRING_INDEX` function (enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6396">CALCITE-6396</a>]
  Add `ADD_MONTHS` function (enabled in Oracle, Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6310">CALCITE-6310</a>]
  Add `REGEXP_REPLACE` function (enabled in Postgres library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6472">CALCITE-6472</a>]
  Add degree-based trigonometric functions to Postgres function library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6312">CALCITE-6312</a>]
  Add `LOG` function (enabled in Postgres library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6445">CALCITE-6445</a>]
  Add `REVERSE` function (enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6449">CALCITE-6449</a>]
  Enable Postgres implementations of `TO_DATE` and `TO_TIMESTAMP` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5634">CALCITE-5634</a>]
  Enable `GREATEST`, `LEAST` functions in Postgres library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6446">CALCITE-6446</a>]
  Add `CONCAT_WS` function (enabled in Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6454">CALCITE-6454</a>]
  Implement array comparison operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6325">CALCITE-6325</a>]
  Add `LOG` function (enabled in MySQL and Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6392">CALCITE-6392</a>]
  Support all Postgres 14 date/time patterns for `TO_DATE` and `TO_TIMESTAMP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6441">CALCITE-6441</a>]
  Add `BOOLAGG_AND`, `BOOLAGG_OR` aggregate functions (enabled in Snowflake
  library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6311">CALCITE-6311</a>]
  Support Postgres `DATE_PART` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6424">CALCITE-6424</a>]
  Enable `RLIKE` function in MySQL library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6397">CALCITE-6397</a>]
  Add `NVL2` function (enabled in Oracle, Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6358">CALCITE-6358</a>]
  Support all Postgres 14 date/time patterns for `TO_CHAR` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6313">CALCITE-6313</a>]
  Add `POWER` function for Postgres
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6483">CALCITE-6483</a>]
  Enable `LEN` and `LENGTH` in the correct function libraries

#### Dependency version upgrade
{: #dependency-1-38-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6587">CALCITE-6587</a>]
  Support Java 23 and Guava 33.3.0; also upgrade
  Hadoop from 2.7.5 to 2.10.2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5737">CALCITE-5737</a>]
  Support JDK 21 and JDK 22; also upgrade
  asm from 7.2 to 9.6;
  byte-buddy from 1.9.3 to 1.14.15;
  forbiddenapis from 3.5.1 to 3.7;
  mockito from 2.23.4 to 3.12.4
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6174">CALCITE-6174</a>]
  Upgrade gradle from 7.6.1 to 8.7

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-38-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6620">CALCITE-6620</a>]
  `VALUES` created by `RelBuilder` do not have a homogeneous type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6617">CALCITE-6617</a>]
  `TypeCoercion` is not applied correctly to comparisons
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6598">CALCITE-6598</a>]
  In `interface RelDataTypeSystem`, deprecate methods `getMaxNumericScale` and
  `getMaxNumericPrecision`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6599">CALCITE-6599</a>]
  `RelMdPredicates` should pull up more predicates from `VALUES` when there are
  several literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6585">CALCITE-6585</a>]
  In the Postgres `TO_CHAR` function, improve caching
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6593">CALCITE-6593</a>]
  `EnumerableHashJoin` throws `NullPointerException` when outer-joining tables
  with many fields and unmatching rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6600">CALCITE-6600</a>]
  `AggregateJoinTransposeRule` throws `ArrayIndexOutOfBoundsException` when
  applied on a `SemiJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6595">CALCITE-6595</a>]
  Preserve collation on non-distinct aggregate calls in
  `AggregateExpandWithinDistinctRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6596">CALCITE-6596</a>]
  Enable function-level cache by default
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6498">CALCITE-6498</a>]
  Elasticsearch multi-field mappings do not work
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6374">CALCITE-6374</a>]
  `LatticeSuggester` throws `NullPointerException` when aggregate call is covered
  with `CAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6226">CALCITE-6226</a>]
  Wrong `ISOWEEK` and no `ISOYEAR` in BigQuery `FORMAT_DATE` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6522">CALCITE-6522</a>]
  `MAP_KEYS` and `MAP_VALUES` functions should throw if a key value is null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6071">CALCITE-6071</a>]
  `RexCall` should carry source position information for runtime error reporting
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6581">CALCITE-6581</a>]
  Incorrect `INTERVAL` math for `WEEK` and `QUARTER`
* Check for correlation variables in project when constructing aggregate in
  `SqlToRelConverter.createAggImpl`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6550">CALCITE-6550</a>]
  Improve SQL function overloading
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6343">CALCITE-6343</a>]
  Ensure that `AS` operator doesn't change return type of measures
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6408">CALCITE-6408</a>]
  Not-null `ThreadLocal`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6563">CALCITE-6563</a>]
  `RelToSqlConverter` should not merge two window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6569">CALCITE-6569</a>]
  `RelToSqlConverter` missing `IGNORE NULLS` for window function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6565">CALCITE-6565</a>]
  JDBC adapter for MSSQL generates incorrect SQL for `CHAR` without precision
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6557">CALCITE-6557</a>]
  `AggregateMergeRule` throws `AssertionError` "type mismatch"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6559">CALCITE-6559</a>]
  Query with measure that applies `AVG` to `SMALLINT` throws `AssertionError`
  "Cannot add expression of different type to set"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4871">CALCITE-4871</a>]
  `CAST` a literal to `DECIMAL` type returns wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6555">CALCITE-6555</a>]
  `RelBuilder.aggregateRex` wrongly thinks aggregate functions of "`GROUP BY ()`"
  queries are `NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5613">CALCITE-5613</a>]
  Assert for number of args for metadata methods at `CacheGeneratorUtil`
* Use `ACCEPT_SUB_QUERY` when parsing operands to square-bracketed array
  constructor function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6543">CALCITE-6543</a>]
  In `RelOptCostImpl`, change the `toString()` method to be consistent with
  `VolcanoCost`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6547">CALCITE-6547</a>]
  Result type inferred for `STDDEV_SAMP` is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6546">CALCITE-6546</a>]
  In JDBC adapter for Hive, must generate an alias for a sub-query in the `FROM`
  clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4806">CALCITE-4806</a>]
  Lossy `CAST` is incorrectly simplified
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5883">CALCITE-5883</a>]
  `ROWS` window aggregates ignore frames when there is no `ORDER BY` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6540">CALCITE-6540</a>]
  `RelOptUtil.pushDownJoinConditions` does not correctly adjust the match
  condition of an `ASOF` join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6534">CALCITE-6534</a>]
  Adjust type when pulling up `Calc` in `JoinUnifyRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6533">CALCITE-6533</a>]
  Division between `INTEGER` and `DECIMAL` produces incorrect result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6346">CALCITE-6346</a>]
  JdbcAdapter loses cast for dynamic filter arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6501">CALCITE-6501</a>]
  `AssertionError` in `JoinUnifyRule` due to type mismatch
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6518">CALCITE-6518</a>]
  `ClassCastException` during validation when loading multiple libraries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6464">CALCITE-6464</a>]
  Type inference for `DECIMAL` division seems incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6433">CALCITE-6433</a>]
  `SUBSTRING` function can return incorrect empty result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6481">CALCITE-6481</a>]
  Optimize `VALUES - UNION - VALUES` to a single `VALUES` the `IN`-list contains
  `CAST` and it is converted to `VALUES`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6513">CALCITE-6513</a>]
  `FilterProjectTransposeRule` may cause `OutOfMemoryError` when `Project`
  expressions are complex
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6471">CALCITE-6471</a>]
  Improve performance of `SqlToRelConverter` by preventing unconditional
  conversion of `SqlNode` instances to string for null-check messages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6480">CALCITE-6480</a>]
  JDBC adapter for Oracle should not generate `CASE WHEN` expression that returns
  a `BOOLEAN` value, because Oracle does not support it
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6506">CALCITE-6506</a>]
  Type inference for `IN`-list is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6478">CALCITE-6478</a>]
  JSON functions should return `NULL` when input is `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6322">CALCITE-6322</a>]
  Casts to `DECIMAL` types are ignored
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3522">CALCITE-3522</a>]
  `SqlValidator.validateLiteral` rejects literals with a `DECIMAL` type that
  require more than 64 bits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6266">CALCITE-6266</a>]
  `SqlValidatorException` with `LATERAL TABLE` and `JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6507">CALCITE-6507</a>]
  Random functions are incorrectly considered deterministic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6502">CALCITE-6502</a>]
  Parser loses position information for `Expression3`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6473">CALCITE-6473</a>]
  `HAVING` clauses may not contain window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6482">CALCITE-6482</a>]
  Oracle dialect convert `BOOLEAN` literal when version &lt; 23
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6495">CALCITE-6495</a>]
  Allow `ProjectSetOpTransposeRule` to work with any subclass of `Project`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6485">CALCITE-6485</a>]
  `AssertionError` when an `IN`-list containing `NULL` has an implicit coercion
  type converter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6169">CALCITE-6169</a>]
  `EnumUtils.convert` does not implement the correct SQL cast semantics
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6218">CALCITE-6218</a>]
  `RelToSqlConverter` fails to convert correlated lateral joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6488">CALCITE-6488</a>]
  Ensure collations created by `RelCollations` are canonized once
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6295">CALCITE-6295</a>]
  Support `IS NOT NULL` in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6296">CALCITE-6296</a>]
  Support `IS NULL` in Arrow adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6475">CALCITE-6475</a>]
  `RelToSqlConverter` fails when the `IN`-list contains `NULL` and it is
  converted to `VALUES`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6474">CALCITE-6474</a>]
  `Aggregate` with constant key can get a `RowCount` greater than its
  `MaxRowCount`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6450">CALCITE-6450</a>]
  Postgres `CONCAT_WS` function throws exception when parameter type is
  `(<CHAR(1)>, <INTEGER ARRAY>)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6462">CALCITE-6462</a>]
  `VolcanoPlanner` internal valid may throw exception when log trace is enabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6468">CALCITE-6468</a>]
  `RelDecorrelator` throws `AssertionError` if correlated variable is used as
  `Aggregate` group key
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3094">CALCITE-3094</a>]
  Code of method grows beyond 64 KB when joining two tables with many fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6453">CALCITE-6453</a>]
  Simplify casts which are result of constant reduction
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6388">CALCITE-6388</a>]
  `PsTableFunction` throws `NumberFormatException` when the `user` column has
  spaces
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6435">CALCITE-6435</a>]
  `SqlToRelConverter` incorrectly simplifies some `IN` expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6460">CALCITE-6460</a>]
  `SortRemoveConstantKeysRule` fails with `AssertionError` due to mismatched
  collation on resulting `Sort`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6401">CALCITE-6401</a>]
  JDBC adapter cannot push down `JOIN` whose condition includes `IS TRUE`,
  `IS NULL`, dynamic parameter, `CAST`, literal comparison
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6436">CALCITE-6436</a>]
  JDBC adapter generates SQL missing parentheses when comparing 3 values with
  the same precedence, such as "`(a = b) = c`"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6369">CALCITE-6369</a>]
  Expanding `*` (star) gives `ArrayIndexOutOfBoundsException` with redundant
  columns and `USING`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6442">CALCITE-6442</a>]
  Validator rejects `FILTER` in `OVER` windows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6380">CALCITE-6380</a>]
  Casts from `INTERVAL` and `STRING` to `DECIMAL` are incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6008">CALCITE-6008</a>]
  `ARRAY_AGG` should return `ARRAY NULL` when there are no input rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6414">CALCITE-6414</a>]
  JDBC adapter should generate `BOOLOR_AGG`, `BOOLAND_AGG` for `MAX`, `MIN` on
  `BOOLEAN` values in Snowflake dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6434">CALCITE-6434</a>]
  JDBC adapter generates wrong SQL for Spark and Hive because it fails to quote
  an identifier containing "`$`"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6426">CALCITE-6426</a>]
  JDBC adapter for StarRocks generates invalid SQL for `INT` and `BIGINT` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6430">CALCITE-6430</a>]
  JDBC adapter for Postgres, MySQL and HSQLDB generates incorrect SQL for
  `SINGLE_VALUE` when the sub-query returns one not-`NULL` value and `NULL` value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6429">CALCITE-6429</a>]
  Arrow adapter should default to the Enumerable convention for unsupported
  filters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6370">CALCITE-6370</a>]
  `AS` operator problems with `USING` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6422">CALCITE-6422</a>]
  Query with "`<>`" throws `NullPointerException` during materialized view
  matching
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6423">CALCITE-6423</a>]
  JDBC adapter for MySQL generates invalid SQL for `CHAR` without precision
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6244">CALCITE-6244</a>]
  Improve `Expressions#constant` to allow Java records
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6419">CALCITE-6419</a>]
  JDBC adapter for Hive and Spark generates invalid SQL for `VARCHAR` without
  precision
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6417">CALCITE-6417</a>]
  JDBC adapter for Hive generates wrong SQL for `MAP` and `ARRAY` value
  constructors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6416">CALCITE-6416</a>]
  Remove unnecessary `SUBSTRING` rewrite in `SparkSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6415">CALCITE-6415</a>]
  Invalid unparse for `TIMESTAMP` with `HiveSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6340">CALCITE-6340</a>]
  `RelBuilder` drops traits when aggregating over duplicate projected fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6400">CALCITE-6400</a>]
  `MAP_ENTRIES` function should throw if a key value is null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6389">CALCITE-6389</a>]
  `RexBuilder.removeCastFromLiteral` does not preserve semantics for some types of
  literal
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6382">CALCITE-6382</a>]
  Type inference for `SqlLeadLagAggFunction` is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6395">CALCITE-6395</a>]
  Significant precision loss when representing `REAL` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6377">CALCITE-6377</a>]
  `TIME` expression causes `IllegalStateException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6361">CALCITE-6361</a>]
  `Uncollect.deriveUncollectRowType` throws `AssertionError` if the input value
  is not a collection
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6376">CALCITE-6376</a>]
  Selecting 6 columns with `QUALIFY` operation results in exception

#### Build and test suite
{: #build-1-38-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6609">CALCITE-6609</a>]
  Remove redundant warning suppression for Guava's `Beta` and `Unstable` APIs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6493">CALCITE-6493</a>]
  Add MySQL and other professional term restrictions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6580">CALCITE-6580</a>]
  Remove uses of method `Locale.setDefault`
* Try automatically marking PRs as stale
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6572">CALCITE-6572</a>]
  Add more tests for `NULL` arguments to `TO_CHAR` functions
* Add tests for year month intervals
* Add `cast.iq`, a Quidem test for `CAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6552">CALCITE-6552</a>]
  Enable CheckerFramework in 'server' module
* Remove `FENNEL_VM`; enable some disabled tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6526">CALCITE-6526</a>]
  Refactor `DEVELOCITY_ACCESS_KEY` definition in one place
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5034">CALCITE-5034</a>]
  Remove unused remote S3 build cache
* Enable more tests in `RelBuilderExample`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6515">CALCITE-6515</a>]
  Remove constants describing which bugs have been fixed in Bug
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6514">CALCITE-6514</a>]
  Enable tests about `AssertionError` while translating `IN`-list that contains
  `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6496">CALCITE-6496</a>]
  Enable tests from `outer.iq`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6490">CALCITE-6490</a>]
  Missing tests for `SqlFunctions.overlay`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6511">CALCITE-6511</a>]
  Migrate from Gradle Enterprise Gradle Plugin to Develocity Gradle Plugin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6484">CALCITE-6484</a>]
  Sonar analysis fails intermittently due to `OutOfMemoryError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6497">CALCITE-6497</a>]
  Use helper setup method throughout whole `ElasticsearchAdapterTest`
* Add Steelwheels data set
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6470">CALCITE-6470</a>]
  Run specific JMH benchmarks without modifying sources
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6466">CALCITE-6466</a>]
  Add benchmark for SQL parser instantiation
* Add `testSortRemoveConstantKeyWhenOrderByIsNull` in `RelOptRulesTest`
* Test case for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-4921">CALCITE-4921</a>]
  Nested `NATURAL JOIN` or `JOIN` with `USING` can't find common column
* Remove conditional `stream.iq` execution

#### Web site and documentation
{: #site-1-38-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6531">CALCITE-6531</a>]
  Correct Javadoc example in `SqlStaticAggFunction.constant`
* Change Mihai Budiu's role
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6487">CALCITE-6487</a>]
  `TRIM` function documentation refers to `string1` two times
* Improve `OVERLAY` operator docs and fix typo in exception
* Document `MAP` types in grammar
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6428">CALCITE-6428</a>]
  Typo in adapter documentation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6383">CALCITE-6383</a>]
  `class SameOperandTypeChecker` is incorrectly documented

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.37.0">1.37.0</a> / 2024-05-06
{: #v1-37-0}

This release comes 5 months after [1.36.0](#v1-36-0),
contains contributions from 46 contributors, and resolves 138 issues.
It's worth highlighting the introduction of adapter for Apache Arrow
([<a href="https://issues.apache.org/jira/browse/CALCITE-2040">CALCITE-2040</a>]),
StarRocks dialect
([<a href="https://issues.apache.org/jira/browse/CALCITE-6257">CALCITE-6257</a>]).
The release also added support for lambda expressions in SQL
([<a href="https://issues.apache.org/jira/browse/CALCITE-3679">CALCITE-3679</a>]),
'must-filter' columns
([<a href="https://issues.apache.org/jira/browse/CALCITE-6219">CALCITE-6219</a>]).
For table function calls it is now possible to use them without `TABLE()` wrapper
in `FROM`
([<a href="https://issues.apache.org/jira/browse/CALCITE-6254">CALCITE-6254</a>]).
Furthermore, there is support for optional `FORMAT` of `CAST` operator from SQL:2016
([<a href="https://issues.apache.org/jira/browse/CALCITE-6254">CALCITE-6254</a>])
and more than 15 new SQL functions in various libraries such as BigQuery,
Postgres and Spark.

Contributors to this release:
abhishekagarwal87,
Adam Kennedy,
Alessandro Solimando,
Barry Kelly,
Benchao Li,
Bruno Volpato,
caicancai,
chen768959,
Clint Wylie,
Corvin Kuebler,
Devaspati Krishnatri,
Dmitry Sysolyatin,
Dylan Chen,
Forward Xu,
Francis Chuang,
Hanumath Maduri,
Hongyu Guo,
James Duong,
Jerin John,
Jiajun Xie,
Julian Hyde,
Leonid Chistov,
maweibin,
Mihai Budiu,
Mingcan Wang,
Niels Pardon,
Norman Jordan,
Oliver Lee,
Paul Jackson,
Ran Tao,
Rob D'Hondt,
Ruben Quesada Lopez,
Sergey Nuyanzin (release manager),
Stamatis Zampetakis,
Tanner Clary,
Tim Nieradzik,
TJ Banghart,
Ulrich Kramer,
Will Noble,
xinqiu.hu,
Yingyu Wang,
YiwenWu,
Yubin Li,
Zhengqiang Duan,
zhujiang,
zstan.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 19;
Guava versions 21.0 to 32.1.3-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-37-0}

* In the context of
  [<a href="https://issues.apache.org/jira/browse/CALCITE-6015">CALCITE-6015</a>]
  the visibility of the method `SqlCall.getCallSignature` has been converted
  from `protected` to `public`.
  Any subclass overriding it will need to be adjusted accordingly.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6321">CALCITE-6321</a>]
  Add `copy(List<RexLiteral>)` method to `Window` class
* As a consequence of the support for lambda expressions
  ([<a href="https://issues.apache.org/jira/browse/CALCITE-3679">CALCITE-3679</a>])
  new methods have been added to `RexVisitor`and `RexBiVisitor`;
  any class implementing one of them will have to implement the new methods.

#### New features
{: #new-features-1-37-0}

* Supporting new functions
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6205">CALCITE-6205</a>]
    Add `BITAND_AGG`, `BITOR_AGG` functions (enabled in Snowflake library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6156">CALCITE-6156</a>]
    Add `ENDSWITH`, `STARTSWITH` functions (enabled in Postgres, Snowflake libraries)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6116">CALCITE-6116</a>]
    Add `EXISTS` function (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6182">CALCITE-6182</a>]
    Add `LENGTH`/`LEN` functions (enabled in Snowflake library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6224">CALCITE-6224</a>]
    Add `LOG2` function (enabled in MySQL, Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6223">CALCITE-6223</a>]
    Add `MAP_CONTAINS_KEY` function (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6314">CALCITE-6314</a>]
    Add `RANDOM` function (enabled in Postgres library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6315">CALCITE-6315</a>]
    Support Postgres `TO_CHAR`, `TO_DATE`, `TO_TIMESTAMP`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6278">CALCITE-6278</a>]
    Add `REGEXP`, `REGEXP_LIKE` function (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6309">CALCITE-6309</a>]
    Add `REGEXP_LIKE` function (enabled in MySQL, Oracle, Postgres and Spark
    libraries)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6179">CALCITE-6179</a>]
    Support `WEEKOFMONTH` function format and add test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6215">CALCITE-6215</a>]
  Support century format datetime/timestamp in pg
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6268">CALCITE-6268</a>]
  Support implementing custom `JdbcSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6255">CALCITE-6255</a>]
  Support BigQuery-style `JSON_OBJECT` invocation syntax
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6219">CALCITE-6219</a>]
  'Must-filter' columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2980">CALCITE-2980</a>]
  Implement the `FORMAT` clause of the `CAST` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3679">CALCITE-3679</a>]
  Allow lambda expressions in SQL queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3329">CALCITE-3329</a>]
  Implement osquery for OS adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2040">CALCITE-2040</a>]
  Create adapter for Apache Arrow
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6257">CALCITE-6257</a>]
  StarRocks dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6254">CALCITE-6254</a>]
  Support table function calls in `FROM` clause without `TABLE()` wrapper
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6138">CALCITE-6138</a>]
  Add parser support for `TIME WITH TIME ZONE` and `TIMESTAMP WITH TIME ZONE` as
  a data type

#### Dependency version upgrade
{: #dependency-1-37-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6124">CALCITE-6124</a>]
  Bump json-path from 2.7.0 to 2.8.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6229">CALCITE-6229</a>]
  Bump json-path from 2.8.0 to 2.9.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6378">CALCITE-6378</a>]
  Bump Redis Docker image from 2.8.19 to 7.2.4
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6356">CALCITE-6356</a>]
  Upgrade Calcite to Avatica 1.25.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6243">CALCITE-6243</a>]
  Upgrade Cassandra to 4.1.3 and DataStax driver for Cassandra to 4.17.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6181">CALCITE-6181</a>]
  Upgrade Janino from 3.1.9 to 3.1.11
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6119">CALCITE-6119</a>]
  Upgrade testcontainers to 1.19.3
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6081">CALCITE-6081</a>]
  Remove bouncycastle dependency

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-37-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6355">CALCITE-6355</a>]
  `RelToSqlConverter[ORDER BY]` generates an incorrect order by when
  `NULLS LAST` is used in non-projected field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6210">CALCITE-6210</a>]
  Cast to `VARBINARY` causes an assertion failure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5289">CALCITE-5289</a>]
  Assertion failure in `MultiJoinOptimizeBushyRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6345">CALCITE-6345</a>]
  Intervals with more than 100 years are not supported
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6265">CALCITE-6265</a>]
  Type coercion is failing for numeric values in prepared statements (follow-up)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6248">CALCITE-6248</a>]
  Illegal dates are accepted by casts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6282">CALCITE-6282</a>]
  Avatica ignores time precision when returning `TIME` results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6338">CALCITE-6338</a>]
  `RelMdCollation#project` can return an incomplete list of collations in the
  presence of aliasing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5976">CALCITE-5976</a>]
  Function `ARRAY_PREPEND`/`ARRAY_APPEND`/`ARRAY_INSERT` gives exception when
  inserted element type not equals array component type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6349">CALCITE-6349</a>]
  `CoreRules.PROJECT_REDUCE_EXPRESSIONS` crashes on expressions with `ARRAY_REPEAT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6333">CALCITE-6333</a>]
  `NullPointerException` in `AggregateExpandDistinctAggregatesRule.doRewrite`
  when rewriting filtered distinct aggregation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6285">CALCITE-6285</a>]
  Function `ARRAY_INSERT` produces an incorrect result for negative indices
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6015">CALCITE-6015</a>]
  `AssertionError` during optimization of `EXTRACT` expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6317">CALCITE-6317</a>]
  Incorrect constant replacement when group keys are `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6348">CALCITE-6348</a>]
  `ARRAY_OVERLAP` with a `NULL` argument crashes the compiler
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6347">CALCITE-6347</a>]
  `ARRAY_REPEAT` with a string argument causes a compiler crash
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6127">CALCITE-6127</a>]
  The spark array function gives `NullPointerException` when element is row type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6074">CALCITE-6074</a>]
  The size of `REAL`, `DOUBLE`, and `FLOAT` is not consistent
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6115">CALCITE-6115</a>]
  Interval type specifier with zero fractional second precision does not pass
  validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5955">CALCITE-5955</a>]
  BigQuery `PERCENTILE` functions are unparsed incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6048">CALCITE-6048</a>]
  `ServerTest#testTruncateTable` fails intermittently due to method not found
  exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5811">CALCITE-5811</a>]
  Error messages produced for constant out-of-bounds arguments are confusing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6128">CALCITE-6128</a>]
  `RelBuilder.limit` should apply offset and fetch to previous Sort operator,
  if possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6118">CALCITE-6118</a>]
  Missing empty `ARRAY` function usage in reference doc
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6121">CALCITE-6121</a>]
  Invalid unparse for `TIMESTAMP` with `SparkSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6109">CALCITE-6109</a>]
  Linq4j `OptimizeShuttle` should not create new instances of
  `TernaryExpression` if it does not do any optimization
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6095">CALCITE-6095</a>]
  Arithmetic expression with `VARBINARY` value causes AssertionFailure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6150">CALCITE-6150</a>]
  JDBC adapter for ClickHouse generates incorrect SQL for certain units in the
  `EXTRACT` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6117">CALCITE-6117</a>]
  Converting `SAFE_CAST` from `RexCall` to `SqlCall` fails to add the type as an
  argument
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6211">CALCITE-6211</a>]
  `SUBSTRING` with `Integer.MIN_VALUE` as a second parameter raise unexpected
  exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6213">CALCITE-6213</a>]
  The default behavior of `NullCollation` in Presto is `LAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6227">CALCITE-6227</a>]
  `ELEMENT(NULL)` causes an assertion failure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6168">CALCITE-6168</a>]
  `RexExecutor` can throw during compilation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5130">CALCITE-5130</a>]
  `AssertionError`: "Conversion to relational algebra failed to preserve datatypes"
  when union `VARCHAR` literal and `CAST(null AS INTEGER)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6178">CALCITE-6178</a>]
  `WITH RECURSIVE` query when cloned using `SqlShuttle` loses `RECURSIVE` property
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6332">CALCITE-6332</a>]
  Optimization `CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES_TO_JOIN` produces
  incorrect results for aggregates with groupSets
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6353">CALCITE-6353</a>]
  Optimization `CoreRules.PROJECT_REDUCE_EXPRESSIONS` crashes while optimizing
  `ARRAY_CONCAT` expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6262">CALCITE-6262</a>]
  `CURRENT_TIMESTAMP(P)` ignores `DataTypeSystem#getMaxPrecision`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6283">CALCITE-6283</a>]
  Function `ARRAY_APPEND` with a `NULL` array argument crashes with
  `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6306">CALCITE-6306</a>]
  JDBC adapter should not generate `FILTER` (`WHERE`) in MySQL and StarRocks dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5893">CALCITE-5893</a>]
  Wrong `NULL` operand behavior of
  `ARRAY_CONTAINS`/`ARRAY_EXCEPT`/`ARRAY_INTERSECT` in Spark library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6290">CALCITE-6290</a>]
  Incorrect return type for BigQuery `TRUNC`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6252">CALCITE-6252</a>]
  BigQuery `FORMAT_DATE` uses the wrong calendar for Julian dates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6214">CALCITE-6214</a>]
  Remove `DISTINCT` in aggregate function if field is unique
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6258">CALCITE-6258</a>]
  Map value constructor is unparsed incorrectly for `PrestoSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6249">CALCITE-6249</a>]
  `RelNode::estimatedRowCount` should not be used in `computeSelfCost`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6251">CALCITE-6251</a>]
  `InnerEnumerator` in `EnumerableDefaults::correlateBatchJoin` is not closed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6247">CALCITE-6247</a>]
  BigQuery `FORMAT_DATE` function handles incorrectly the `%e` format specifier
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6238">CALCITE-6238</a>]
  Exception while evaluating `ROUND`/`TRUNCATE` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6228">CALCITE-6228</a>]
  `ELEMENT` function infers incorrect return type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5647">CALCITE-5647</a>]
  `RelMdPopulationSize` should use `mq.getRowCount(rel)` instead of
  `rel.estimateRowCount(mq)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6241">CALCITE-6241</a>]
  Enable a few existing functions to Spark library
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6094">CALCITE-6094</a>]
  `Linq4j.ConstantExpression.write` crashes on special FP values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6190">CALCITE-6190</a>]
  Incorrect precision derivation for negative numeric types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6202">CALCITE-6202</a>]
  `sqlsh` does not print error message when query fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6200">CALCITE-6200</a>]
  `RelJson` throw `UnsupportedOperationException` for `RexDynamicParam`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6044">CALCITE-6044</a>]
  `RelMetadataQuery` should regard single-row relational expressions as unique
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5846">CALCITE-5846</a>]
  Preserve filters on non-distinct aggCalls in `AggregateExpandWithinDistinctRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6100">CALCITE-6100</a>]
  The `equalsDeep` of `SqlRowTypeNameSpec` should use `equalsDeep` for fieldTypes
  rather than reference comparison
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6183">CALCITE-6183</a>]
  The second parameter of `RexProgramBuilder#registerInternal` is always false
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6149">CALCITE-6149</a>]
  Unparse for `CAST` Nullable with `ClickHouseSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5649">CALCITE-5649</a>]
  Get row count statistics from `ReflectiveSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6220">CALCITE-6220</a>]
  Rewrite `MIN`/`MAX(bool)` as `BOOL_AND`/`BOOL_OR` for Postgres, Redshift
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6321">CALCITE-6321</a>]
  Add `copy(List<RexLiteral>)` method to Window class
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6337">CALCITE-6337</a>]
  Distinguish naked measure support between inside and outside aggregation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6323">CALCITE-6323</a>]
  Serialize return type during `RelJson.toJson(RexNode node)` for `SqlKind.SAFE_CAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6111">CALCITE-6111</a>]
  Explicit cast from expression to numeric type doesn't check overflow
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6162">CALCITE-6162</a>]
  Add rule(s) to remove joins with constant single tuple relations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6192">CALCITE-6192</a>]
  `DEFAULT` expression with `NULL` value throws unexpected exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6147">CALCITE-6147</a>]
  `CAST(CAST(EMPNO AS VARCHAR) AS INT)` should be simplified to `EMPNO`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6102">CALCITE-6102</a>]
  `SqlWriter` in `SqlInsert`'s unparse start a list but does not end it
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5607">CALCITE-5607</a>]
  Serialize return type during `RelJson.toJson(RexNode node)` for `SqlKind.MINUS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6269">CALCITE-6269</a>]
  Fix missing/broken BigQuery date-time format elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6231">CALCITE-6231</a>]
  JDBC adapter generates `UNNEST` when it should generate `UNNEST ... WITH ORDINALITY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6208">CALCITE-6208</a>]
  Update `JSON_VALUE` return type inference to make explicit array return types
  be nullable with nullable elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6199">CALCITE-6199</a>]
  Trim unused fields for `SNAPSHOT` and `SAMPLE` if table has `VIRTUAL` column
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6063">CALCITE-6063</a>]
  If `ARRAY` subquery has `ORDER BY` (without `LIMIT`), rows are not sorted
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6032">CALCITE-6032</a>]
  Multilevel correlated query is failing in `RelDecorrelator` code path

#### Build and test suite
{: #build-1-37-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6103">CALCITE-6103</a>]
  Use eclipse-temurin image to build and publish javadocs for the website
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6131">CALCITE-6131</a>]
  There are duplicate sample tests in `SqlTypeUtilTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6125">CALCITE-6125</a>]
  Automate generation of contributor names in release notes by adding a git
  mailmap file
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6165">CALCITE-6165</a>]
  Add `DATE_ADD` test and `DATE_DIFF` test on `SqlOperatorTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6184">CALCITE-6184</a>]
  Add `checkNullTest` on `SqlOperatorTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6187">CALCITE-6187</a>]
  Linter should disallow tags such as `[MINOR]` in commit messages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6273">CALCITE-6273</a>]
  Add sqrt negative test in `SqlOperatorTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6189">CALCITE-6189</a>]
  Improve `FormatElementEnumTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6234">CALCITE-6234</a>]
  Add tests on `SqlOperatorTest` for `to_char` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6172">CALCITE-6172</a>]
  Allow aliased operators to re-use existing tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6359">CALCITE-6359</a>]
  Update GitHub Actions workflows to use docker compose v2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6092">CALCITE-6092</a>]
  Skip breaking `CAST` String to `TIME` tests until fixed in Avatica 1.24.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6384">CALCITE-6384</a>]
  Add ASF header to `buildcache.yml`, `gradle-wrapper-validation.yml`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6385">CALCITE-6385</a>]
  LintTest fails when run in source distribution
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6387">CALCITE-6387</a>]
  Make Arrow adapter passing tests with jdk17+
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6390">CALCITE-6390</a>]
  Exclude Arrow project on Windows builds

#### Web site and documentation
{: #site-1-37-0}
* Site: Switch PMC Chair to Benchao Li
* Site: Troubleshooting/Website publishing improvements in release guide
* Site: Remove committer by request process
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6083">CALCITE-6083</a>]
  On web site, ensure contributors file is sorted
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6098">CALCITE-6098</a>]
  Update `LICENSE` and `NOTICE` for Jekyll website template
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6250">CALCITE-6250</a>]
  Limitations of MongoDB adapter are not documented
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6256">CALCITE-6256</a>]
  Incorrect rendering of HTML on InnoDB adapter page
* Add `.gitignore` and `.ratignore` for jenv
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6097">CALCITE-6097</a>]
  Gridism CSS dependency is mispelled in `LICENSE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6096">CALCITE-6096</a>]
  Remove obsolete html5shiv and respond entries from `LICENSE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6194">CALCITE-6194</a>]
  Contributor rules do not give instructions about how to quote commits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6212">CALCITE-6212</a>]
  Config `locale = 'en_US'` for javadoc task
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6316">CALCITE-6316</a>]
  Update Javadoc for `RelWriterTest#testDeserializeMinusDateOperator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6105">CALCITE-6105</a>]
  Documentation does not specify the behavior of `SPLIT` function for empty
  string arguments

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.36.0">1.36.0</a> / 2023-11-10
{: #v1-36-0}

This release comes 3 months after [1.35.0](#v1-35-0),
contains contributions from 30 contributors, and resolves 125 issues.

Among other new features, it's worth highlighting the adding of 30 new
SQL functions in various libraries such as BigQuery and Spark, many
improvements hardening `TABLESAMPLE`, and also the following features:
* [<a href="https://issues.apache.org/jira/browse/CALCITE-129">CALCITE-129</a>]
  Support recursive `WITH` queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6022">CALCITE-6022</a>]
  Support `CREATE TABLE ... LIKE DDL` in server module
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5962">CALCITE-5962</a>]
  Support parse Spark-style syntax `LEFT ANTI JOIN` in Babel parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5184">CALCITE-5184</a>]
  Support `LIMIT start, ALL` in MySQL conformance, equivalent to `OFFSET start`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5889">CALCITE-5889</a>]
  Add a `RelRule` that converts `Minus` into `UNION ALL..GROUP BY...WHERE`

In addition to new features, it's also worth highlighting the
integrating of
<a href="https://issues.apache.org/jira/browse/CALCITE-5615">SQL Logic Test suite</a>.

Contributors to this release:
Benchao Li (release manager),
Cancai Cai,
Claude Brisson,
Evgeniy Stanilovskiy,
Hanumath Maduri,
Hongyu Guo,
Itiel Sadeh,
Jerin John,
Jiajun Xie,
Julian Hyde,
Kaustubh Beedkar,
Lei Shen,
Leonid Chistov,
Michael Mior,
Mihai Budiu,
Mingcan Wang,
Oliver Lee,
Ran Tao,
Ruben Quesada Lopez,
Runkang He,
Tanner Clary,
Thomas Rebele,
Tim Nieradzik,
Wang Zhao,
Wegdan Ghazi,
Wenrui Meng,
Xiaogang Zhou,
ZhangJian He,
Zhengqiang Duan,
Zoltan Haindrich.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 19;
Guava versions 21.0 to 32.1.3-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-36-0}

None.

#### New features
{: #new-features-1-36-0}

* Supporting new SQL functions in BigQuery, Hive and Spark libraries:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5826">CALCITE-5826</a>]
    Add `FIND_IN_SET` function (enabled in Hive and Spark libraries)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5979">CALCITE-5979</a>]
    Enable `REGEXP_REPLACE` function in BigQuery library
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6077">CALCITE-6077</a>]
    Add `FACTORIAL` function (enabled in Hive and Spark libraries)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5918">CALCITE-5918</a>]
    Add `MAP` function (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5825">CALCITE-5825</a>]
    Add `URL_ENCODE` and `URL_DECODE` function (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-6021">CALCITE-6021</a>]
    Add `CURRENT_DATETIME` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5993">CALCITE-5993</a>]
    Add `CODE_POINTS_TO_STRING`, `TO_CODE_POINTS` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5978">CALCITE-5978</a>]
    Add `REGEXP_INSTR` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5935">CALCITE-5935</a>]
    Add `CODE_POINTS_TO_BYTES` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5933">CALCITE-5933</a>]
    Add `SAFE_DIVIDE` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5821">CALCITE-5821</a>]
    Add `FORMAT_NUMBER` function (enabled in Hive and Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5911">CALCITE-5911</a>]
    Add `REGEXP_EXTRACT_ALL` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5910">CALCITE-5910</a>]
    Add `REGEXP_EXTRACT` and `REGEXP_SUBSTR` functions (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5766">CALCITE-5766</a>]
    Add `SAFE_NEGATE` function (enabled for BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5770">CALCITE-5770</a>]
    Add `SAFE_SUBTRACT` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5848">CALCITE-5848</a>]
    Add `BIT_GET` and `GETBIT` functions (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5644">CALCITE-5644</a>]
    Add `CONTAINS_SUBSTR` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5640">CALCITE-5640</a>]
    Add `SAFE_ADD` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5830">CALCITE-5830</a>]
    Add `ARRAY_INSERT` function(enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5873">CALCITE-5873</a>]
    Add `REGEXP_CONTAINS` function (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5827">CALCITE-5827</a>]
    Add `IS_INF` and `IS_NAN` functions (enabled in BigQuery library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5831">CALCITE-5831</a>]
    Add `SOUNDEX` function (enabled in Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5735">CALCITE-5735</a>]
    Add `SAFE_MULTIPLY` function (enabled for BigQuery)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5820">CALCITE-5820</a>]
    Add `PARSE_URL` function (enabled in Hive and Spark library)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5851">CALCITE-5851</a>]
    Add `LEVENSHTEIN` function (enabled in Hive and Spark library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-129">CALCITE-129</a>]
  Support recursive `WITH` queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6011">CALCITE-6011</a>]
  Add `FilterWindowTransposeRule` to push a `Filter` past a `Window`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6038">CALCITE-6038</a>]
  Remove `ORDER BY ... LIMIT n` when input has at most one row, n >= 1, and
  there is no `OFFSET` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6022">CALCITE-6022</a>]
  Support `CREATE TABLE ... LIKE DDL` in server module
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6031">CALCITE-6031</a>]
  Add the planner rule that pushes `Filter` past `Sample`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4189">CALCITE-4189</a>]
  Simplify `p OR (p IS NOT TRUE)` to `TRUE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6009">CALCITE-6009</a>]
  Add optimization to remove redundant `LIMIT` that is more than input row count
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5570">CALCITE-5570</a>]
  Support nested map type for `SqlDataTypeSpec`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5962">CALCITE-5962</a>]
  Support parse Spark-style syntax `LEFT ANTI JOIN` in Babel parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5940">CALCITE-5940</a>]
  Add a `RelRule` to merge `Limit`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5971">CALCITE-5971</a>]
  Add `SampleToFilterRule` to rewrite bernoulli `Sample` to `Filter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5994">CALCITE-5994</a>]
  Add optimization rule to remove `Sort` when its input's row number is less or
  equal to one
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5836">CALCITE-5836</a>]
  Implement Rel2Sql for `MERGE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5889">CALCITE-5889</a>]
  Add a `RelRule` that converts `Minus` into `UNION ALL..GROUP BY...WHERE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5944">CALCITE-5944</a>]
  Add metadata for `Sample`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5941">CALCITE-5941</a>]
  Support `LITERAL_AGG` in `Interpreter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-985">CALCITE-985</a>]
  Validate `MERGE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5870">CALCITE-5870</a>]
  Allow literals like `DECIMAL '12.3'` (consistent with Postgres)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5916">CALCITE-5916</a>]
  In `RelBuilder`, add `sample()` method (equivalent to SQL `TABLESAMPLE` clause)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5184">CALCITE-5184</a>]
  Support `LIMIT start, ALL` in MySQL conformance, equivalent to `OFFSET start`

#### Dependency version upgrade
{: #dependency-1-36-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5763">CALCITE-5763</a>]
  Increase minimum Guava version to 21.0, maximum version to 32.1.3-jre, and
  stop building on Guava 19.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5938">CALCITE-5938</a>]
  Update HSQLDB to Version 2.7.2 (using JDK8 JAR, default supports JDK11+)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6004">CALCITE-6004</a>]
  Replace deprecated mongo-java-driver dependency
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5966">CALCITE-5966</a>]
  Upgrade commons-dbcp2 to 2.9.0

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-36-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-6088">CALCITE-6088</a>]
  `SqlItemOperator` fails in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5863">CALCITE-5863</a>]
  Calcite rejects valid query with multiple `ORDER BY` columns and constant
  `RANGE` bounds in window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5984">CALCITE-5984</a>]
  Allow disabling field trimming in `Prepare` via
  `SqlToRelConverter.Config#isTrimUnusedFields`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5990">CALCITE-5990</a>]
  Explicit cast to numeric type doesn't check overflow
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6052">CALCITE-6052</a>]
  `SqlImplementor` writes `REAL`, `FLOAT`, or `DOUBLE` literals as `DECIMAL` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6041">CALCITE-6041</a>]
  `MAP` sub-query gives `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6037">CALCITE-6037</a>]
  The function category of
  `ARRAY`/`EXTRACT_VALUE`/`XML_TRANSFORM`/`EXTRACT_XML`/`EXISTSNODE` is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6024">CALCITE-6024</a>]
  A more efficient implementation of `SqlOperatorTable`, backed by an immutable
  multi-map keyed by upper-case operator name
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5949">CALCITE-5949</a>]
  `RexExecutable` should return unchanged original expressions when it fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6013">CALCITE-6013</a>]
  `RelBuilder` should simplify plan by pruning unused measures
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6040">CALCITE-6040</a>]
  The operand type inference of `SqlMapValueConstructor` is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6030">CALCITE-6030</a>]
  `DATE_PART` is not handled by the `RexToLixTranslator`
* Following
  [<a href="https://issues.apache.org/jira/browse/CALCITE-5570">CALCITE-5570</a>]
  Support nested map type for `SqlDataTypeSpec`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6050">CALCITE-6050</a>]
   Add interface `ImmutablePairList`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5950">CALCITE-5950</a>]
  `DEFAULT` expression is ignored during `INSERT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6006">CALCITE-6006</a>]
  `RelToSqlConverter` loses charset information
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5948">CALCITE-5948</a>]
  Use explicit casting if element type in `ARRAY`/`MAP` does not equal derived
  component type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5989">CALCITE-5989</a>]
  Type inference for `RPAD` and `LPAD` functions (BIGQUERY) is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5982">CALCITE-5982</a>]
  Allow implementations of `CalciteMeta` to return extra columns in their
  responses to `DatabaseMetaData.getTables` and `getColumns` requests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6007">CALCITE-6007</a>]
  Sub-query that contains `WITH` and has no alias generates invalid SQL after
  expansion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6003">CALCITE-6003</a>]
  `JSON_ARRAY()` with no arguments does not unparse correctly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6026">CALCITE-6026</a>]
  MongoDB: Column is not quoted in `ORDER BY` clause and throws JsonParseException
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6005">CALCITE-6005</a>]
  `POLYGON` string representation is different on Apple silicon
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5974">CALCITE-5974</a>]
  Elasticsearch adapter throws `ClassCastException` when index mapping sets
  `dynamic_templates` without `properties`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5995">CALCITE-5995</a>]
  `JSON_VALUE`, `JSON_EXISTS`, `JSON_QUERY` functions should cache generated
  objects between calls
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5960">CALCITE-5960</a>]
  `CAST` throws NullPointerException if `SqlTypeFamily` of targetType is null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5997">CALCITE-5997</a>]
  `OFFSET` operator is incorrectly unparsed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5961">CALCITE-5961</a>]
  Type inference of `ARRAY_COMPACT` is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5999">CALCITE-5999</a>]
  `DECIMAL` literals as sometimes unparsed looking as `DOUBLE` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5988">CALCITE-5988</a>]
  `SqlImplementor.toSql` cannot emit `VARBINARY` literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5996">CALCITE-5996</a>]
  `TRANSLATE` operator is incorrectly unparsed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5862">CALCITE-5862</a>]
  Incorrect semantics of `ARRAY` function (Spark library) when elements have
  Numeric and Character types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5931">CALCITE-5931</a>]
  Allow round decimals like `1.00` in window ranges
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5732">CALCITE-5732</a>]
  `EnumerableHashJoin` and `EnumerableMergeJoin` on composite key return rows
  matching condition `NULL = NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5967">CALCITE-5967</a>]
  `UnsupportedOperationException` while implementing a call that requires a
  special collator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5952">CALCITE-5952</a>]
  `SemiJoinJoinTransposeRule` should check if JoinType supports pushing
  predicates into its inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5953">CALCITE-5953</a>]
  `AggregateCaseToFilterRule` may make inaccurate `SUM` transformations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5861">CALCITE-5861</a>]
  `ReduceExpressionsRule` rules should constant-fold expressions in window bounds
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5965">CALCITE-5965</a>]
  Avoid unnecessary String concatenations in the `RexFieldAccess` constructor to
  improve the performance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5914">CALCITE-5914</a>]
  Cache compiled regular expressions in SQL function runtime
* Refactor: In `ReflectUtil`, add methods isStatic and isPublic
* Refactor: In `RexImpTable`, ensure that every method is in BuiltInMethod
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5922">CALCITE-5922</a>]
  The SQL generated for the `POSITION` function(with 3 input arguments) by the
  `SparkSqlDialect` is not recognized by Spark SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5920">CALCITE-5920</a>]
  Reset `PERCENTILE_CONT`/`PERCENTILE_DISC` to reserved keywords
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5946">CALCITE-5946</a>]
  `TimeString` should allow fractional seconds ending in zero
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5906">CALCITE-5906</a>]
  JDBC adapter should generate `TABLESAMPLE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5895">CALCITE-5895</a>]
  `TABLESAMPLE (0)` should return no rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5813">CALCITE-5813</a>]
  Type inference for sql functions `REPEAT`, `SPACE`, `XML_TRANSFORM`, and
  `XML_EXTRACT` is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5908">CALCITE-5908</a>]
  Refactor: Remove unnecessary null checks in `CalciteSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5843">CALCITE-5843</a>]
  Constant expression with nested casts causes a compiler crash
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5885">CALCITE-5885</a>]
  `SqlNode#toSqlString()` does not honor dialect's `supportsCharSet()` flag on
  nested types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5869">CALCITE-5869</a>]
  `LEAST_RESTRICTIVE` does not use inner type of `MEASURE` for comparisons
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5903">CALCITE-5903</a>]
  `RelMdCollation` does not define collations for `EnumerableLimit`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5882">CALCITE-5882</a>]
  Compile-time evaluation of `SPLIT` function returns incorrect result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5879">CALCITE-5879</a>]
  `AssertionError` during constant reduction of `SPLIT` expression that returns null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5875">CALCITE-5875</a>]
  Remove unnecessary null checks in Redis adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5859">CALCITE-5859</a>]
  Compile-time evaluation of `LEFT(NULL, n)` should not throw `RuntimeException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5837">CALCITE-5837</a>]
  `RexUtil#pullFactors` output's order should be deterministic even when the
  `RexNode` kind is `OR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5877">CALCITE-5877</a>]
  `AssertionError` during `MOD` operation if result scale is greater than maximum
  numeric scale
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5841">CALCITE-5841</a>]
  Improve singleton implementation for `ChinookAvaticaServer` in calcite-plus
* Following [<a href="https://issues.apache.org/jira/browse/CALCITE-5688">CALCITE-5688</a>]
  Eliminate warnings in server parser

#### Build and test suite
{: #build-1-36-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5921">CALCITE-5921</a>]
  `SqlOperatorFixture.checkFails` and `checkAggFails` don't check runtime failure
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5923">CALCITE-5923</a>]
  `SqlOperatorTest` using `safeParameters` are not using overridable fixture
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6014">CALCITE-6014</a>]
  Create a `SqlOperatorFixture` that parses, unparses, and then parses again before executing
* Incorrect test fixture used by `SqlOperatorTest.testLeastFunc`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5980">CALCITE-5980</a>]
  QuidemTests are not effectively executed on Windows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5615">CALCITE-5615</a>]
  Run SQL Logic Test suite using Calcite's HSQLDB JDBC adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5909">CALCITE-5909</a>]
  `SqlParserTest.testNoUnintendedNewReservedKeywords` fails in IDE while passes in command line
* Refactor `RelDataTypeSystemTest` to use test fixture
* Add various lint checks
* Code style: lint
* In `Puffin`, allow an action to test whether it is looking at the last line of a source

#### Web site and documentation
{: #site-1-36-0}

* Site: Add Runkang He as committer
* Site: Add Hongyu Guo as committer
* Site: Add Lei Shen as committer
* Site: Add Ran Tao as committer
* Site: Add Mihai Budiu as committer
* Site: Add Apache Wayang (incubating) to powered-by page
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5884">CALCITE-5884</a>]
  `ARRAY_TO_STRING` function should return `NULL` if its `nullValue` argument is `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6075">CALCITE-6075</a>]
  Site: Cloning source code from GitHub using git protocol fails
* Add example for `MAP` type in reference docs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6033">CALCITE-6033</a>]
  Correct broken links on adapter page
* [<a href="https://issues.apache.org/jira/browse/CALCITE-6017">CALCITE-6017</a>]
  Update the GitHub link of released versions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5905">CALCITE-5905</a>]
  Documentation for `CREATE TYPE` is incorrect
* Remove mentions of binary distribution from README
* Update broken link in `RelMetadataProvider` Javadoc
* The parameter names of `SqlTypeMappingRules.Builder#add` are misleading

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.35.0">1.35.0</a> / 2023-07-26
{: #v1-35-0}

This release comes 4 months after [1.34.0](#v1-34-0),
contains contributions from 36 contributors, and resolves 140 issues.

Among other new features, it adds more than 40 new SQL functions in
various libraries such as BigQuery and Spark.

It is worth highlighting the following improvements:

* Some improvements in calcite core.
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5703">CALCITE-5703</a>]
      Reduce amount of generated runtime code
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5479">CALCITE-5479</a>]
      `FamilyOperandTypeChecker` is not readily composable in sequences
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5425">CALCITE-5425</a>]
      Should not pushdown Filter through Aggregate without group keys
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5506">CALCITE-5506</a>]
      `RelToSqlConverter` should retain the aggregation logic when Project without
      `RexInputRef` on the Aggregate

* Some improvements in simplifying an expression.
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5769">CALCITE-5769</a>]
      Optimizing `CAST(e AS t) IS NOT NULL` to `e IS NOT NULL`
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5780">CALCITE-5780</a>]
      Simplify `1 > x OR 1 <= x OR x IS NULL` to `TRUE`
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5798">CALCITE-5798</a>]
      Improve simplification of `(x < y) IS NOT TRUE` when x and y are not nullable
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5759">CALCITE-5759</a>]
      `SEARCH(1, Sarg[IS NOT NULL])` should be simplified to `TRUE`
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5639">CALCITE-5639</a>]
      `RexSimplify` should remove `IS NOT NULL` check when `LIKE` comparison is present

Contributors to this release:
Adam Kennedy,
Aitozi,
Akshay Dayal,
Benchao Li,
Charles Givre,
Clay Johnson,
Dmitry Sysolyatin,
Evgeny Stanilovsky,
Feng Guo,
Gian Merlino,
Guillaume Massé,
Hongyu Guo,
Ian Bertolacci,
Itiel Sadeh,
Jacky Lau,
Jiajun Xie,
Jiang Zhu
Joey Moore,
Julian Hyde,
Lei Zhang,
Leonid Chistov,
Mihai Budiu,
NobiGo (release manager),
Oliver Lee,
Ran Tao,
Roman Kondakov,
Ruben Quesada Lopez,
Runkang He,
Sergey Nuyanzin,
Stamatis Zampetakis,
TJ Banghart,
Tanner Clary,
Tim Nieradzik,
Will Noble,
Zhe Hu,
Zou Dan.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 19;
Guava versions 16.0.1 to 31.1-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-35-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5823">CALCITE-5823</a>]
  Remove commons-collections dependency from innodb.
* The way of Locale parsing changed within [<a href="https://issues.apache.org/jira/browse/CALCITE-5746">CALCITE-5746</a>]
  Now locale's language tag should match IETF BCP 47 language tag or be empty.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5477">CALCITE-5477</a>]
  Build with Guava 19.0.

#### New features
{: #new-features-1-35-0}

* Supporting new SQL functions in BigQuery:
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5728">CALCITE-5728</a>]
      Add `ARRAY_TO_STRING` function (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5476">CALCITE-5476</a>]
      Add `DATETIME_TRUNC` function (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5565">CALCITE-5565</a>]
      Add `LOG` function (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5543">CALCITE-5543</a>]
      Add functions `PARSE_DATE`, `PARSE_DATETIME`, `PARSE_TIME`, `PARSE_TIMESTAMP` (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5564">CALCITE-5564</a>]
      Add parsing and validation for `PERCENTILE_CONT`/`PERCENTILE_DISC` functions (enabled in BigQuery)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5557">CALCITE-5557</a>]
      Add `SAFE_CAST` function (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5580">CALCITE-5580</a>]
      Add `SPLIT` function (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5709">CALCITE-5709</a>]
      Add `TO_BASE32` and `FROM_BASE32` functions (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5782">CALCITE-5782</a>]
      Add `TO_HEX` and `FROM_HEX` functions (enabled in BigQuery library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5660">CALCITE-5660</a>]
      Add array subscript operators `OFFSET`, `ORDINAL`, `SAFE_OFFSET`, `SAFE_ORDINAL` (enabled in BigQuery library)
* Supporting new SQL functions in Spark:
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5624">CALCITE-5624</a>]
      Add `ARRAY` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5751">CALCITE-5751</a>]
      Add `ARRAY_APPEND`, `ARRAY_POSITION`, `ARRAY_REMOVE`, `ARRAY_PREPEND` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5707">CALCITE-5707</a>]
      Add `ARRAY_CONTAINS` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5734">CALCITE-5734</a>]
      Add `ARRAY_COMPACT` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5704">CALCITE-5704</a>]
      Add `ARRAY_EXCEPT`, `ARRAY_INTERSECT`, `ARRAY_UNION` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5657">CALCITE-5657</a>]
      Add `ARRAY_DISTINCT` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5778">CALCITE-5778</a>]
      Add `ARRAY_JOIN`, `ARRAYS_OVERLAP`, `ARRAYS_ZIP` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5710">CALCITE-5710</a>]
      Add `ARRAY_MAX`, `ARRAY_MIN` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5700">CALCITE-5700</a>]
      Add `ARRAY_SIZE`, `ARRAY_REPEAT` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5822">CALCITE-5822</a>]
      Add `BIT_LENGTH` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5772">CALCITE-5772</a>]
      Add `MAP_CONCAT`, `MAP_FROM_ENTRIES` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5714">CALCITE-5714</a>]
      Add `MAP_ENTRIES` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5744">CALCITE-5744</a>]
      Add `MAP_FROM_ARRAYS`, `STR_TO_MAP` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5695">CALCITE-5695</a>]
      Add `MAP_KEYS`, `MAP_VALUES` function (enabled in Spark library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5738">CALCITE-5738</a>]
      Add `SORT_ARRAY` function (enabled in Spark library)
* Supporting new SQL functions in BigQuery, MSSql, MySQL, Oracle and Postgres:
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5548">CALCITE-5548</a>]
      Add MSSQL-style `CONVERT` function (enabled in MSSql library)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5741">CALCITE-5741</a>]
      Add `CONCAT_WS` function (enabled in MSSQL, MySQL, Postgres libraries)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-3959">CALCITE-3959</a>]
      Add `INSTR` function (enabled in BigQuery, MySQL, Oracle libraries)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5642">CALCITE-5642</a>]
      Add `SHA256`, `SHA512` functions (enabled in BigQuery and Postgres libraries)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5585">CALCITE-5585</a>]
      Add `STRPOS` function (enabled in BigQuery, Postgres libraries)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-5619">CALCITE-5619</a>]
      Add `TO_CHAR(<TIMESTAMP>, <STRING>)` function (enabled in MySQL, Oracle,
      Postgres libraries)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-4771">CALCITE-4771</a>]
      Add `TRY_CAST` function (enabled in MSSQL library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5761">CALCITE-5761</a>]
  Allow `DECADE`, `CENTURY`, and `MILLENNIUM` time units in `DATE_TRUNC`,
  `TIMESTAMP_TRUNC`, `DATETIME_TRUNC` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5783">CALCITE-5783</a>]
  Support hint for `TableFunctionScan`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5593">CALCITE-5593</a>]
  Elasticsearch adapter should support aliases
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5411">CALCITE-5411</a>]
  `SparkSqlDialect` should support `ROLLUP` and `CUBE` aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5664">CALCITE-5664</a>]
  Add `CONVERT(string USING transcodingName)` function, also known as TRANSLATE
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5610">CALCITE-5610</a>]
  Add `COTH`, `CSCH`, `SECH` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-111">CALCITE-111</a>]
  Support `CONVERT` function, for changing character sets
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5606">CALCITE-5606</a>]
  Add `SqlLibrary.ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5746">CALCITE-5746</a>]
  Support JDK 19
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5662">CALCITE-5662</a>]
  Allow `CAST(BOOLEAN as INTEGER)` (if enabled by conformance)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4334">CALCITE-4334</a>]
  `LITERAL_AGG`, an internal aggregate function that returns a constant value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5688">CALCITE-5688</a>]
  Support `TRUNCATE TABLE` DDL statement in server parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5711">CALCITE-5711</a>]
  Implement the `SINGLE_VALUE` aggregation in Postgres Dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5608">CALCITE-5608</a>]
  Implement `ASINH`, `ACOSH`, `ATANH` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5602">CALCITE-5602</a>]
  Implement `CSC` and `SEC` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5367">CALCITE-5367</a>]
  Implement spatial type functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5160">CALCITE-5160</a>]
  `ANY`/`SOME`, `ALL` operators should support collection expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5403">CALCITE-5403</a>]
  Babel parser should parse Postgres's `SET`, `RESET`, `BEGIN`, `SHOW`, `ROLLBACK`, `COMMIT` commands

#### Dependency version upgrade
{: #dependency-1-35-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5440">CALCITE-5440</a>]
  Bump gradle from 7.4.2 to 7.6.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5361">CALCITE-5361</a>]
  Update janino from 3.1.8 to 3.1.9
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5587">CALCITE-5587</a>]
  Upgrade geode-core from 1.10.0 to 1.15.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5819">CALCITE-5819</a>]
  Upgrade commons-collections from 3.x to 4.4
* Upgrade Jackson from 2.14.1 to 2.15.0
* Bump vlsi-release-plugins from 1.84 to 1.90

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-35-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5747">CALCITE-5747</a>]
  Conflicting `FLOOR` return type between Calcite and BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5865">CALCITE-5865</a>]
  ClassCastException with `FLOOR` and `CEIL` on conformances that are not builtin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5779">CALCITE-5779</a>]
  Implicit column alias for single-column table function should work
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5788">CALCITE-5788</a>]
  Order of metadata handler methods is inconsistent in different java versions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5790">CALCITE-5790</a>]
  Validator should disallow a query with * but no `FROM` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5771">CALCITE-5771</a>]
  Apply two different `NULL` semantics for `CONCAT` function (enabled in MySQL, Postgres, BigQuery and MSSQL)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5759">CALCITE-5759</a>]
  `SEARCH(1, Sarg[IS NOT NULL])` should be simplified to `TRUE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5425">CALCITE-5425</a>]
  Should not pushdown Filter through Aggregate without group keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5745">CALCITE-5745</a>]
  `CONCAT` function (enabled in Oracle library) should only return `NULL` when both arguments are `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5755">CALCITE-5755</a>]
  In `Sarg`, allow `TimestampString` values to be serialized to/from JSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5767">CALCITE-5767</a>]
  JDBC adapter for MSSQL adds `GROUPING` to `ORDER BY` clause twice when emulating `NULLS LAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5381">CALCITE-5381</a>]
  Add `convertCorrelateToJoin` config property to `RelBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5554">CALCITE-5554</a>]
  In `EXTRACT` function, add `DAYOFWEEK` and `DAYOFYEAR` as synonyms for `DOW`, `DOY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5506">CALCITE-5506</a>]
  `RelToSqlConverter` should retain the aggregation logic when Project without `RexInputRef` on the Aggregate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5680">CALCITE-5680</a>]
  Wrong plan for multiple `IN` sub-queries with only literal operands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5547">CALCITE-5547</a>]
  `JOIN USING` returns incorrect column names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5653">CALCITE-5653</a>]
  `SELECT DISTINCT` aggregate function with `ORDER BY` gives invalid validation error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5621">CALCITE-5621</a>]
  Allow user-defined type declarations (UDTs) in the root of the JSON catalog
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5530">CALCITE-5530</a>]
  `RelToSqlConverter[ORDER BY]` generates an incorrect field alias when 2 projection fields have the same name
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5679">CALCITE-5679</a>]
  `HepPlanner#buildFinalPlan`: do not clear metadata cache if RelNode has not changed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5614">CALCITE-5614</a>]
  Serialize `Sarg` values to and from JSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4698">CALCITE-4698</a>]
  Result type of datetime '+' operators and `TIMESTAMPADD` function should be the same as the operand type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5671">CALCITE-5671</a>]
  Add option to disable SSL certificate validation to ES adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5675">CALCITE-5675</a>]
  Infer predicates for anti-join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5639">CALCITE-5639</a>]
  `RexSimplify` should remove `IS NOT NULL` check when `LIKE` comparison is present
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5670">CALCITE-5670</a>]
  Assertion error in `SemiJoinJoinTransposeRule` when Semi-Join has keys from both tables of the bottom Join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5646">CALCITE-5646</a>]
  `JoinDeriveIsNotNullFilterRule` incorrectly handles `COALESCE` in join condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5563">CALCITE-5563</a>]
  Reduce loops to optimize `RelSubset#getParents` and `RelSubset#getParentSubsets`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5651">CALCITE-5651</a>]
  Inferred scale for decimal should not exceed maximum allowed scale
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5655">CALCITE-5655</a>]
  Wrong plan for multiple `IN`/`SOME` sub-queries with OR predicate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5650">CALCITE-5650</a>]
  Obtain typesystem from dialect in `RelToSqlConverterTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5648">CALCITE-5648</a>]
  `SqlDelegatingConformance` incorrectly delegates to `SqlConformanceEnum.DEFAULT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5538">CALCITE-5538</a>]
  Allow creating `TimestampString` with fractional seconds ending in 0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5605">CALCITE-5605</a>]
  Add BigQuery as supported library for `CHR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5571">CALCITE-5571</a>]
  Remove `org.jetbrains.annotations` from java source code
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4555">CALCITE-4555</a>]
  Invalid zero literal value is used for `TIMESTAMP WITH LOCAL TIME ZONE` type in `RexBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5722">CALCITE-5722</a>]
  `Sarg.isComplementedPoints` fails with anti-points which are equal under `compareTo` but not `equals`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5730">CALCITE-5730</a>]
  Initial null values can be dropped by `EnumerableLimitSort` with offset
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5723">CALCITE-5723</a>]
  Oracle dialect generates SQL that cannot be recognized by lower version Oracle Server(<12) when unparsing OffsetFetch
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5553">CALCITE-5553</a>]
  `RelStructuredTypeFlattener` produces bad plan for single field struct
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5669">CALCITE-5669</a>]
  Add rules to remove `Correlate` when one of its inputs is empty
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4554">CALCITE-4554</a>]
  Support `TIMESTAMP WITH LOCAL TIME ZONE` for `Snapshot` and `MatchRecognize`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5677">CALCITE-5677</a>]
  `SUBSTR` signature incorrect for BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5674">CALCITE-5674</a>]
  `CAST` expr to target type should respect nullable when it is complex type (follow-up)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5705">CALCITE-5705</a>]
  Generalize `RemoveEmptySingleRule` to work with arbitrary relations and pruning configurations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5668">CALCITE-5668</a>]
  When parsing SQL in Postgres dialect, allow unquoted table names to contain dollar sign, letters with diacritical marks and non-Latin letters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5699">CALCITE-5699</a>]
  Negated posix regex expressions throw NullPointerException when applied to NULL values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5691">CALCITE-5691</a>]
  `IN` sub-query inside `FILTER` clause throws IndexOutOfBoundsException
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5674">CALCITE-5674</a>]
  `CAST` expr to target type should respect nullable when it is complex type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5698">CALCITE-5698</a>]
  `EXTRACT` from `INTERVAL` should return negative numbers if interval is negative
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5757">CALCITE-5757</a>]
  BigQuery `DATE_TRUNC` return type should be `ARG0` and `TIMESTAMP_TRUNC`/`DATETIME_TRUNC` should return `TIMESTAMP` for `DATE`/`TIMESTAMPs` and `TIMESTAMP_LTZ` for `TIMESTAMP_LTZ`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5768">CALCITE-5768</a>]
  JDBC adapter should insert a subquery for a query with `ORDER BY` ordinal
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5676">CALCITE-5676</a>]
  In JDBC `DatabaseMetaData.getColumns`, set DATA_TYPE and TYPE_NAME metadata values for `MEASURE` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5401">CALCITE-5401</a>]
  Rule fired by `HepPlanner` can return Volcano's `RelSubset`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5721">CALCITE-5721</a>]
  Capture build scans on ge.apache.org to benefit from deep build insights
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5703">CALCITE-5703</a>]
  Reduce amount of generated runtime code
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5717">CALCITE-5717</a>]
  `RelBuilder.project` of literals on a single-row `Aggregate` should create a Values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5697">CALCITE-5697</a>]
  `RelBuilder.convert` does not match nullability if top of stack is a Project
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5839">CALCITE-5839</a>]
  `EnumerableInterpretable#StaticFieldDetector` can overwrite its flag and return an incorrect result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5479">CALCITE-5479</a>]
  `FamilyOperandTypeChecker` is not readily composable in sequences
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5824">CALCITE-5824</a>]
  Handle IndexCondition null pointQueryKey list in innodb
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5769">CALCITE-5769</a>]
  Optimizing `CAST(e AS t) IS NOT NULL` to `e IS NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5780">CALCITE-5780</a>]
  Simplify `1 > x OR 1 <= x OR x IS NULL` to `TRUE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5708">CALCITE-5708</a>]
  `SUBSTRING` validation error if any parameter is a NULL literal
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5816">CALCITE-5816</a>]
  Only return left-hand table columns when validate `LEFT SEMI JOIN` query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5798">CALCITE-5798</a>]
  Improve simplification of `(x < y) IS NOT TRUE` when x and y are not nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5810">CALCITE-5810</a>]
  Prevent overflow in substring length computation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5793">CALCITE-5793</a>]
  JDBC adapter should use `NULLS FIRST`, `NULLS LAST` syntax for BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5789">CALCITE-5789</a>]
  Query with two nested subqueries where the inner-most references the outer-most table returns wrong result
* Add .gitignore for Java VSCode plugin
* Refactor: In tests, pass 'typeSystem' connection property value via a ThreadLocal
* Refactor: In `RexImpTable`, create field 'variableName' to implement method 'getVariableName()'
* Refactor: Move class `AggConverter` out of `SqlToRelConverter`
* Refactor: Use `PairList`
* Refactor: Make `SqlValidatorScope` mandatory
* Refactor: Add fields `AggregateCall.rexList` and `RelBuilder.AggCall.preOperands`
* Refactor: Add `RelNode.stripped`
* Refactor: `RelBuilder.variable(Holder)` becomes `variable(Supplier)`
* Refactor: In `ImmutableBitSet`, specialize forEach, and add forEachInt, anyMatch, allMatch

#### Build and test suite
{: #build-1-35-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5785">CALCITE-5785</a>]
  Gradle remote build caching is broken for :babel:fmppMain and :server:fmppMain tasks
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5611">CALCITE-5611</a>]
  In `SqlOperatorTest`, show SQL for failed tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5726">CALCITE-5726</a>]
  Canonize use of Hamcrest matchers in test code
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5765">CALCITE-5765</a>]
  Add `LintTest`, to apply custom lint rules to source code
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5773">CALCITE-5773</a>]
  Gradle show tasks fails when creating javadocAggregateIncludingTests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5786">CALCITE-5786</a>]
  `QuidemTest` and `DiffRepository` are not compatible with Gradle incremental builds since they write to build/resources
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5574">CALCITE-5574</a>]
  Break `MockCatalogReaderSimple#init` into smaller methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5727">CALCITE-5727</a>]
  `RelOptFixture#checkUnchanged` should assert planAfter is not present
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5596">CALCITE-5596</a>]
  Elasticsearch adapter test fails on Apple silicon
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5764">CALCITE-5764</a>]
  Add `Puffin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5706">CALCITE-5706</a>]
  Add class `PairList`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5762">CALCITE-5762</a>]
  Create class `TestUnsafe`, that contains unsafe methods used by tests
* In tests, don't allow multi-line strings as argument to CalciteAssert.returnsUnordered
* Disable JIRA worklog notifications for GitHub PRs
* Code style: Lint
* Code style: improve Javadoc
* Code style: disallow '))' and ').' at the start of a line

#### Web site and documentation
{: #site-1-35-0}

* Site: Add TJ Banghart as committer
* Site: Add Dan Zou as committer
* Site: Add Zhe Hu as committer
* Site: Add Yong Liu as committer
* Site: Add Oliver Lee as committer
* Site: Add Tanner Clary as committer
* Site: Add talks from Calcite Meetup March 2023
* Site: Clarify that SQL does not support recursive queries yet
* Site: Troubleshooting/Website publishing improvements in release guide
* Bump nokogiri from 1.13.4 to 1.14.3 in /site
* Update javadoc for `RelColumnOrigin#isDerived` method

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.34.0">1.34.0</a> / 2023-03-14
{: #v1-34-0}

This release comes 1 month after [1.33.0](#v1-33-0),
contains contributions from 18 contributors, and resolves 34 issues. It's worth highlighting the
introduction of QUALIFY clause ([<a href="https://issues.apache.org/jira/browse/CALCITE-5268">CALCITE-5268</a>]),
which facilitates filtering the results of window functions. Among other improvements and fixes, it
adds roughly 15 new functions in BigQuery library for handling dates, times, and timestamps, and
provides a fix ([<a href="https://issues.apache.org/jira/browse/CALCITE-5522">CALCITE-5522</a>])
for a small breaking change in `DATE_TRUNC` function
([<a href="https://issues.apache.org/jira/browse/CALCITE-5447">CALCITE-5447</a>]), which was
introduced accidentally in [1.33.0](#v1-33-0).

Contributors to this release:
Alessandro Solimando,
Benchao Li,
Brandon Chong,
Dmitry Sysolyatin,
Francis Chuang,
Gian Merlino,
Guillaume Massé,
Jiajun Xie,
Julian Hyde,
Moritz Mack,
Oliver Lee,
Peng Wang,
Stamatis Zampetakis (release manager),
Tanner Clary,
Tim Nieradzik,
TJ Banghart,
xinqiu.hu,
Zou Dan.

<!--
Command used to generate the release notes (nb: it does not work on MacOS)
git log b64cb1325cfe1a5143ea3ca534f991b6f881c3c5..ee9b80b0b68d442991dfaa142722e3488ec73e79 --format="%s" | sed 's|\[\(CALCITE-[0-9]\+\)\]|* [<a href="https://issues.apache.org/jira/browse/\1">\1</a>]\n|'
-->

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 18;
Guava versions 16.0.1 to 31.1-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-34-0}

[<a href="https://issues.apache.org/jira/browse/CALCITE-3870">CALCITE-3870</a>]
  Change the default value of
[SqlToRelConverter.Config.expand](https://calcite.apache.org/javadocAggregate/org/apache/calcite/sql2rel/SqlToRelConverter.Config.html#isExpand())
from true to false. From  now on `SqlToRelConverter`, handles sub-queries (such
as `IN`, `EXISTS`, and scalar sub-queries) by converting them to `RexSubQuery`
expressions, rather than expanding them. To expand these `RexSubQuery`
expressions, the `SubQueryRemoveRule` rule must be enabled in the planning
phase.
To keep the old behavior (which is discouraged but still supported),
initialize `SqlToRelConverter` using `SqlToRelConverter.config().withExpand(true)` as the value for
the `config` argument.

#### New features
{: #new-features-1-34-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5268">CALCITE-5268</a>]
  Add `QUALIFY` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5469">CALCITE-5469</a>]
  Add `DATETIME_ADD`, `DATETIME_DIFF`, `DATE_ADD`, `DATE_DIFF` functions (enabled in BigQuery library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5484">CALCITE-5484</a>]
  Add `DATETIME_SUB` function (enabled in BigQuery library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5357">CALCITE-5357</a>]
  Add `FORMAT_TIME`, `FORMAT_DATE`, `FORMAT_DATETIME`, `FORMAT_TIMESTAMP` functions (enabled in BigQuery library)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5508">CALCITE-5508</a>]
  Add constructor functions for `DATE`, `TIME`, `TIMESTAMP`, `DATETIME` (enabled in BigQuery library)

#### Dependency version upgrade
{: #dependency-1-34-0}

* Bump Quidem from 0.10 to 0.11

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-34-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5545">CALCITE-5545</a>]
  Allow for overriding `SqlValidator` to enable custom `SqlNode` validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5504">CALCITE-5504</a>]
  Array value constructor is unparsed incorrectly for `SparkSqlDialect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5518">CALCITE-5518</a>]
  `RelToSqlConverter` generates invalid order of `ROLLUP` fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5510">CALCITE-5510</a>]
  `RelToSqlConverter` should use ordinal for `ORDER BY` if the dialect allows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5478">CALCITE-5478</a>]
  Use highest input precision for datetimes in `SqlTypeFactoryImpl.leastRestrictive`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5522">CALCITE-5522</a>]
  Babel parser cannot handle some overloads of the `DATE_TRUNC` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5531">CALCITE-5531</a>]
  `COALESCE` function throws `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5507">CALCITE-5507</a>]
  `HAVING` alias fails for mixed usage of alias and aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5503">CALCITE-5503</a>]
  `CheapestPlanReplacer` should reuse repeated nodes in a DAG plan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5468">CALCITE-5468</a>]
  `SqlToRelConverter` throws if `ORDER BY` contains `IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5515">CALCITE-5515</a>]
  Add keyspace parameter to `CassandraSchema` and `CassandraTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5416">CALCITE-5416</a>]
  JDBC adapter for MySQL 5 incorrectly combines `GROUP BY ROLLUP` and `ORDER BY` clauses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5505">CALCITE-5505</a>]
  JavaCC warns about missing LOOKAHEAD directives in Parser.jj
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5514">CALCITE-5514</a>]
  In `RelJson`, add a public `toRex()` instance method
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5442">CALCITE-5442</a>]
  Tweak janino code generation in `EnumerableInterpretable` to allow debugging
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5521">CALCITE-5521</a>]
  Remove redundant rowtype check in `RelSubset#add`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5483">CALCITE-5483</a>]
  `ProjectAggregateMergeRule` throws exception if literal is non-numeric
* `TryThreadLocal` values are now not-null by default

#### Build and test suite
{: #build-1-34-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5546">CALCITE-5546</a>]
  Code style: Break long assignment expressions after '='
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5501">CALCITE-5501</a>]
  `SqlToRelConverterTest.checkActualAndReferenceFiles` fails intermittently in Jenkins CI
* Add test for [<a href="https://issues.apache.org/jira/browse/CALCITE-5524">CALCITE-5524</a>] JDBC adapter generates `LIMIT`, `OFFSET` in wrong order for Presto dialect
* Add tests for [<a href="https://issues.apache.org/jira/browse/CALCITE-2980">CALCITE-2980</a>] Implement the `FORMAT` clause of the `CAST` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5537">CALCITE-5537</a>]
  Slow test case failures in `LatticeSuggesterTest`
* Autostyle: Disallow space or newline before ')' in method declaration or call

#### Web site and documentation
{: #site-1-34-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5555">CALCITE-5555</a>]
  Remove obsolete instructions for processing requests for new JIRA accounts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5550">CALCITE-5550</a>]
  Update instructions for requesting Jira account to use self-serve facility
* `CompositeOperandTypeChecker`'s javadoc uses wrong class name

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.33.0">1.33.0</a> / 2023-02-06
{: #v1-33-0}

This release comes five months after [1.32.0](#v1-32-0),
contains contributions from 33 contributors, and resolves 107 issues.

Among others, it is worth highlighting the following improvements:

* Many improvements to the BigQuery dialect as part of [<a href="https://issues.apache.org/jira/browse/CALCITE-5180">CALCITE-5180</a>]
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5269">CALCITE-5269</a>]
    Implement BigQuery `TIME_TRUNC` and `TIMESTAMP_TRUNC` functions
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5360">CALCITE-5360</a>]
    Implement `TIMESTAMP_ADD` function (compatible with BigQuery)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5389">CALCITE-5389</a>]
    Add `STARTS_WITH` and `ENDS_WITH` functions (for `BIG_QUERY` compatibility)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5404">CALCITE-5404</a>]
    Implement BigQuery's `POW()` and `TRUNC()` math functions
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5423">CALCITE-5423</a>]
    Implement `TIMESTAMP_DIFF` function (compatible with BigQuery)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5430">CALCITE-5430</a>]
    Implement `IFNULL()` for BigQuery dialect
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5432">CALCITE-5432</a>]
    Implement BigQuery `TIME_ADD`/`TIME_DIFF`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5436">CALCITE-5436</a>]
    Implement `DATE_SUB`, `TIME_SUB`, `TIMESTAMP_SUB` (compatible w/ BigQuery)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-5447">CALCITE-5447</a>]
    Add `DATE_TRUNC` for BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5105">CALCITE-5105</a>]
  Add `MEASURE` type and `AGGREGATE` aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5155">CALCITE-5155</a>]
  Custom time frames
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5280">CALCITE-5280</a>]
  Implement geometry aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5314">CALCITE-5314</a>]
  Prune empty parts of a query by exploiting stats/metadata


Contributors to this release:
Aitozi,
Aleksey Plekhanov,
Alessandro Solimando,
Benchao Li,
Bertil Chapuis,
Christophe Le Saec,
Dmitry Sysolyatin,
Francis Chuang,
Gian Merlino,
Greg Hart,
Hanumath Maduri,
Istvan Toth,
Jake Xie,
James Turton,
Jasmin Trada,
Jess Balint (release manager),
Julian Hyde,
Kevin Risden,
Krisztian Kasa,
Liya Fan,
Mou Wu,
Oliver Lee,
Scott Reynolds,
Sergey Nuyanzin,
Stamatis Zampetakis,
TJ Banghart,
Tanner Clary,
Thomas Rebele,
Tim Nieradzik,
Volodymyr Vysotskyi,
Xurenhe,
Zhengqiang Duan,
Zou Dan.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 18;
Guava versions 16.0.1 to 31.1-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-33-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5293">CALCITE-5293</a>]
  Support general set operators in `PruneEmptyRules`. The default configuration of `PruneEmptyRules` for Set operators has changed: the rules matching scope has increased.

#### New features
{: #new-features-1-33-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2884">CALCITE-2884</a>]
  Implement `JSON_INSERT`, `JSON_REPLACE`, `JSON_SET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4186">CALCITE-4186</a>]
  Add `ST_CoveredBy` spatial function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5105">CALCITE-5105</a>]
  Add `MEASURE` type and `AGGREGATE` aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5127">CALCITE-5127</a>]
  Support correlation variables in Project
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5155">CALCITE-5155</a>]
  Custom time frames
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5159">CALCITE-5159</a>]
  `ARRAY` string constructor, and implicit cast from string literal (enabled in Postgres conformance)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5269">CALCITE-5269</a>]
  Implement BigQuery `TIME_TRUNC` and `TIMESTAMP_TRUNC` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5280">CALCITE-5280</a>]
  Implement geometry aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5281">CALCITE-5281</a>]
  Implement geometry set returning functions (SRF)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5283">CALCITE-5283</a>]
  Add `ARG_MIN`, `ARG_MAX` (aka `MIN_BY`, `MAX_BY`) aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5360">CALCITE-5360</a>]
  Implement `TIMESTAMP_ADD` function (compatible with BigQuery)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5362">CALCITE-5362</a>]
  Implement geometry measurement functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5389">CALCITE-5389</a>]
  Add `STARTS_WITH` and `ENDS_WITH` functions (for `BIG_QUERY` compatibility)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5393">CALCITE-5393</a>]
  `VALUE` as an synonym for `VALUES` keyword (enabled in MySQL conformance)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5404">CALCITE-5404</a>]
  Implement BigQuery's `POW()` and `TRUNC()` math functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5423">CALCITE-5423</a>]
  Implement `TIMESTAMP_DIFF` function (compatible with BigQuery)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5430">CALCITE-5430</a>]
  Implement `IFNULL()` for BigQuery dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5432">CALCITE-5432</a>]
  Implement BigQuery `TIME_ADD`/`TIME_DIFF`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5436">CALCITE-5436</a>]
  Implement `DATE_SUB`, `TIME_SUB`, `TIMESTAMP_SUB` (compatible w/ BigQuery)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5447">CALCITE-5447</a>]
  Add `DATE_TRUNC` for BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5451">CALCITE-5451</a>]
  Implement `LPAD()` and `RPAD()` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5495">CALCITE-5495</a>]
  Allow `WEEK` and `QUARTER` in `INTERVAL` literals

#### Dependency version upgrade
{: #dependency-1-33-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5341">CALCITE-5341</a>]
  Upgrade Calcite to Avatica 1.23.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5351">CALCITE-5351</a>]
  Bump jackson to 2.13.4 and jackson databind to 2.13.4.2 to avoid CVEs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5356">CALCITE-5356</a>]
  Update junit4 to 4.13.2 and junit5 to 5.9.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5374">CALCITE-5374</a>]
  Upgrade jackson version to 2.14.0

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-33-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4351">CALCITE-4351</a>]
  `RelMdUtil#numDistinctVals` always returns 0 for large inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4632">CALCITE-4632</a>]
  Exception in `RelToSqlConverter`: "Cannot convert x to DECIMAL(n, m) due to overflow"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4804">CALCITE-4804</a>]
  Support `Snapshot` operator serialization and deserialization
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4972">CALCITE-4972</a>]
  Subfields of array columns containing structs are not qualified in `getFieldOrigins`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4982">CALCITE-4982</a>]
  Do not push 'cast to not null' through `Join` in `ProjectJoinTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5141">CALCITE-5141</a>]
  Incomplete implicit type conversion for insert values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5209">CALCITE-5209</a>]
  Proper sub-query handling if it is used inside select list and group by
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5217">CALCITE-5217</a>]
  Implement `unparseSqlIntervalLiteral` in the Firebolt dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5230">CALCITE-5230</a>]
  Return type of `PERCENTILE_DISC` should be the same as sort expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5252">CALCITE-5252</a>]
  JDBC adapter sometimes miss parentheses around `SELECT` in `WITH_ITEM` body
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5253">CALCITE-5253</a>]
  `NATURAL` join and `USING` should fail if join columns are not unique - expression validation partially broken
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5259">CALCITE-5259</a>]
  Add `getParameterRowType` method to `Planner` interface
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5264">CALCITE-5264</a>]
  `HintStrategy` rule exclusion does not match innermost rels
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5265">CALCITE-5265</a>]
  JDBC adapter sometimes adds unnecessary parentheses around `SELECT` in `INSERT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5267">CALCITE-5267</a>]
  Remove unused variable 'newCasts' in `AggregateCaseToFilterRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5276">CALCITE-5276</a>]
  Implicitly convert strings to geometries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5286">CALCITE-5286</a>]
  Join with parameterized `LIMIT` throws `AssertionError` "not a literal"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5288">CALCITE-5288</a>]
  Expression `(a > 5 and a < 15) or (a > 10 and a < 20)` should be simplified to `SEARCH(a, Sarg[(5..20)])`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5291">CALCITE-5291</a>]
  Make BigQuery lexical policy case insensitive
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5293">CALCITE-5293</a>]
  Support general set operators in `PruneEmptyRules`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5294">CALCITE-5294</a>]
  Prune the null-generating side of an outer join if it is empty
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5296">CALCITE-5296</a>]
  In a query with `ROLLUP`, validator wrongly infers that a column is `NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5297">CALCITE-5297</a>]
  Casting dynamic variable twice throws exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5298">CALCITE-5298</a>]
  CalciteSystemProperty `calcite.test.dataset` path check fails under Java Security Manager
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5299">CALCITE-5299</a>]
  JDBC adapter sometimes adds unnecessary parentheses around `SELECT` in `WITH` body
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5305">CALCITE-5305</a>]
  Character literals with C-style escapes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5310">CALCITE-5310</a>]
  `JSON_OBJECT` in scalar sub-query throws `AssertionError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5314">CALCITE-5314</a>]
  Prune empty parts of a query by exploiting stats/metadata
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5326">CALCITE-5326</a>]
  `SqlMerge` generate extra bracket on `toSqlString`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5332">CALCITE-5332</a>]
  Configuring `PruneEmptyRules` is cumbersome
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5336">CALCITE-5336</a>]
  Support inferring constants from predicates with `IS NOT DISTINCT FROM` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5337">CALCITE-5337</a>]
  `UnionPullUpConstantsRule` produces an invalid plan when pulling up constants for nullable fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5339">CALCITE-5339</a>]
  Use `Method#getParameterCount` rather than `Method#getParameters` to get length
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5342">CALCITE-5342</a>]
  Refactor SqlFunctions `lastDay`, `addMonths`, `subtractMonths` to use `DateTimeUtils` from Avatica
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5348">CALCITE-5348</a>]
  When translating `ORDER BY` in `OVER`, use the session's default null collation (e.g. `NULLS LAST`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5349">CALCITE-5349</a>]
  `RelJson` deserialization should support `SqlLibraryOperators`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5355">CALCITE-5355</a>]
  Use the Presto SQL dialect for AWS Athena
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5377">CALCITE-5377</a>]
  `RelFieldTrimmer` support Sort with dynamic param
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5383">CALCITE-5383</a>]
  Update `CONCAT` function to allow `BIG_QUERY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5385">CALCITE-5385</a>]
  Add BigQuery as supported library for implemented functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5388">CALCITE-5388</a>]
  `tempList` expression inside `EnumerableWindow.getPartitionIterator` should be unoptimized
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5391">CALCITE-5391</a>]
  `JoinOnUniqueToSemiJoinRule` should preserve field names, if possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5392">CALCITE-5392</a>]
  Support `Snapshot` in `RelMdExpressionLineage`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5394">CALCITE-5394</a>]
  `RelToSqlConverter` fails when semi-join is under a join node
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5395">CALCITE-5395</a>]
  `RelToSqlConverter` fails when `SELECT *` is under a semi-join node
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5405">CALCITE-5405</a>]
  MongoDB: Invalid `TIMESTAMP` conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5407">CALCITE-5407</a>]
  MongoDB: Invalid `ARRAY` conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5408">CALCITE-5408</a>]
  Return type of `PERCENTILE_CONT` should be the same as sort expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5410">CALCITE-5410</a>]
  Assertion error on `PERCENT_REMAINDER` operator with `DECIMAL` type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5414">CALCITE-5414</a>]
  Use `DateTimeUtils` to correctly convert between `java.sql` types and Unix timestamps
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5424">CALCITE-5424</a>]
  Customize handling of literals based on type system
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5439">CALCITE-5439</a>]
  Validation of Pivot fails after creating a deep copy of `SqlNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5450">CALCITE-5450</a>]
  Add support for `WEEK(WEEKDAY)` for custom time frames to relevant functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5452">CALCITE-5452</a>]
  Add BigQuery `LENGTH()` as synonym for `CHAR_LENGTH()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5454">CALCITE-5454</a>]
  Update BigQuery Conformance for `!=` and `%` operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5466">CALCITE-5466</a>]
  Constant condition can't be reduced after correlate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5471">CALCITE-5471</a>]
  `RelSupplier.SqlRelSupplier#apply` should use `.project()`, not `.rel`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5489">CALCITE-5489</a>]
  When creating a `RexCall` to `TIMESTAMP_DIFF` function, cannot convert a `TIMESTAMP` literal to a `org.apache.calcite.avatica.util.TimeUnit`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5491">CALCITE-5491</a>]
  Allow `TIME` and `DATE` to be args for `TIMESTAMPDIFF`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5493">CALCITE-5493</a>]
  Time zone tests in `SqlFunctions` should pass in `Europe/London`

#### Build and test suite
{: #build-1-33-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5197">CALCITE-5197</a>]
  Bump gradle to 7.4.2 and add checksum autoupdate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5306">CALCITE-5306</a>]
  Remove JDK15/16 EOL non-LTS JDKs in CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5340">CALCITE-5340</a>]
  Tests should fail when actual and expected XML reference files are not identical
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5417">CALCITE-5417</a>]
  Include Proj4J as an api dependency once the license allows it
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5427">CALCITE-5427</a>]
  Provide code quality/coverage metrics with SonarCloud and JaCoCo
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5428">CALCITE-5428</a>]
  Reduce minimum Guava version to 16.0.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5433">CALCITE-5433</a>]
  Druid tests hang/fail intermittently in CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5474">CALCITE-5474</a>]
  Disable Sonar quality gates to avoid checks appearing as failures
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5475">CALCITE-5475</a>]
  Improve test coverage accuracy by aggregating modules

#### Web site and documentation
{: #site-1-33-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5239">CALCITE-5239</a>]
  Site: JDBC Adapter's current limitations is incorrect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5287">CALCITE-5287</a>]
  SQL reference page is missing from website

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.32.0">1.32.0</a> / 2022-09-10
{: #v1-32-0}

This release
<a href="https://issues.apache.org/jira/browse/CALCITE-5263">fixes</a>
<a href="http://cve.mitre.org/cgi-bin/cvename.cgi?name=2022-39135">CVE-2022-39135</a>,
an XML External Entity (XEE) vulnerability that allows a SQL query to
read the contents of files via the SQL functions `EXISTS_NODE`,
`EXTRACT_XML`, `XML_TRANSFORM` or `EXTRACT_VALUE`.

Coming 1 month after [1.31.0](#v1-31-0) with 19 issues fixed by 17
contributors, this release also
<a href="https://issues.apache.org/jira/browse/CALCITE-4294">replaces
the ESRI spatial engine with JTS and proj4j</a>, adds
<a href="https://issues.apache.org/jira/browse/CALCITE-5262">65
spatial SQL functions</a> including `ST_Centroid`, `ST_Covers` and
`ST_GeomFromGeoJSON`, adds the
<a href="https://issues.apache.org/jira/browse/CALCITE-5241">CHAR</a>
SQL function, and improves the return type of the
<a href="https://issues.apache.org/jira/browse/CALCITE-4999">ARRAY and
MULTISET</a> functions.

Contributors to this release:
Alessandro Solimando,
Ali Mansour,
Andrei Sereda,
Benchao Li,
Bertil Chapuis,
Chunwei Lei,
David Handermann,
Dmitry Sysolyatin,
Jiajun Bernoulli,
Jing Zhang,
Julian Hyde (release manager),
Lincoln Lee,
Mou Wu,
Ruben Quesada Lopez,
Stamatis Zampetakis,
TJ Banghart,
Zhengqiang Duan.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 18;
Guava versions 16.0.1 to 31.1-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-32-0}

None.

#### New features
{: #new-features-1-32-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5262">CALCITE-5262</a>]
  Add many spatial functions, including support for WKB (well-known binary) and
  GeoJSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5241">CALCITE-5241</a>]
  Implement `CHAR` function for MySQL and Spark, also JDBC `{fn CHAR(n)}`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5251">CALCITE-5251</a>]
  Support SQL hint for `Snapshot`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4802">CALCITE-4802</a>]
  Support `IF(condition, then, else)` statements in Babel parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4999">CALCITE-4999</a>]
  `ARRAY`, `MULTISET` functions should return a collection of scalars if a
  sub-query returns 1 column
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5126">CALCITE-5126</a>]
  Implicit column alias for single-column `UNNEST` should work with any
  single-column `UNNEST`'s input

#### Dependency version upgrade
{: #dependency-1-32-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5278">CALCITE-5278</a>]
  Upgrade Janino from 3.1.6 to 3.1.8
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5232">CALCITE-5232</a>]
  Upgrade protobuf-java from 3.17.1 to 3.21.5

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-32-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5270">CALCITE-5270</a>]
  JDBC adapter should not generate `FILTER (WHERE ...)` in Firebolt dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5277">CALCITE-5277</a>]
  Increase `BINDABLE_CACHE` hit rate by making the order of
  `EnumerableRelImplementor.stashedParameters` deterministic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5263">CALCITE-5263</a>]
  SQL functions `EXISTS_NODE`, `EXTRACT_XML`, `XML_TRANSFORM` and `EXTRACT_VALUE`
  allow user files to be read via XML External Entity (XEE) vulnerability
  <a href="http://cve.mitre.org/cgi-bin/cvename.cgi?name=2022-39135">CVE-2022-39135</a>
  (fixed by using a secure implementation of XML `DocumentBuilder`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4294">CALCITE-4294</a>]
  Use JTS and proj4j rather than ESRI as the underlying library for geospatial
  (`ST_`) functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5247">CALCITE-5247</a>]
  `FilterJoinRule` cannot simplify left join to inner join for
  `WHERE RHS.C1 IS NOT NULL OR RHS.C2 IS NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5243">CALCITE-5243</a>]
  `SELECT NULL AS C` causes
  `NoSuchMethodException: java.sql.ResultSet.getVoid(int)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5201">CALCITE-5201</a>]
  Improve `SemiJoinRule` to match `Join`'s right input which is unique for join
  keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4223">CALCITE-4223</a>]
  Metadata handlers for `TableScan` should see whether the `RelOptTable`
  implements the handler
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5178">CALCITE-5178</a>]
  Single column with `ROW` type generates wrong plan

#### Build and test suite
{: #build-1-32-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5274">CALCITE-5274</a>]
  In `DiffRepository`, use a more secure `DocumentBuilderFactory` instance
* Add tests for correlated CTEs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5192">CALCITE-5192</a>]
  `CodeGenerationBenchmark` throws `IllegalStateException`

#### Web site and documentation
{: #site-1-32-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5275">CALCITE-5275</a>]
  Release notes for Calcite 1.32.0
* Cosmetic changes to release notes
* Remove redundant 'the' in javadoc
* Change sereda's role from Committer to PMC
* Fix 1.31.0 release date to 2022-08-02 (was 2022-08-01)
* Fix checkstyle violation for Calcite 1.31 release note

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.31.0">1.31.0</a> / 2022-08-02
{: #v1-31-0}

This release comes four months after [1.30.0](#v1-30-0),
contains contributions from 28 contributors, and resolves 81 issues.

Among others, it is worth highlighting the following improvements:

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4865">CALCITE-4865</a>]
  Allow table functions to be polymorphic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5107">CALCITE-5107</a>]
  Support SQL hint for `Filter`, `SetOp`, `Sort`, `Window`, `Values`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-35">CALCITE-35</a>]
  Support parsing parenthesized joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3890">CALCITE-3890</a>]
  Derive `IS NOT NULL` filter for the inputs of inner join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5085">CALCITE-5085</a>]
  Firebolt dialect implementation

Contributors to this release:
Ada Wang,
Andrei Sereda (release manager),
Benchao Li,
Chunwei Lei,
Daniel Henneberger,
Dmitry Sysolyatin,
Francis Chuang,
godfreyhe,
hannerwang,
henneberger,
Jing Zhang,
Julian Hyde,
Konstantin Orlov,
Liya Fan,
Michael Mior,
NobiGo,
onTheQT,
Roman Kondakov,
Ruben Quesada Lopez,
Sergey Nuyanzin,
Stamatis Zampetakis,
Viliam Durina,
Vladimir Ozerov,
Volodymyr Vysotskyi,
Wenrui Meng,
xiejiajun,
xurenhe,
zhangyue.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 18;
Guava versions 19.0 to 31.1-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-31-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4936">CALCITE-4936</a>]
  Generalize `FilterCalcMergeRule`/`ProjectCalcMergeRule` to accept any
  `Filter`/`Project`/`Calc` operator.
  * Old behavior: The Project operator is transformed into Calc.
  * New behavior: The Project operator is not transformed and the rule becomes NOOP.

#### New features
{: #new-features-1-31-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4865">CALCITE-4865</a>]
  Allow table functions to be polymorphic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5089">CALCITE-5089</a>]
  Allow `GROUP BY ALL` or `DISTINCT` set quantifier on `GROUPING SETS`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5085">CALCITE-5085</a>]
  Firebolt dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5086">CALCITE-5086</a>]
  SQL parser should allow `OFFSET` to occur before `LIMIT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5125">CALCITE-5125</a>]
  Extend `||` operator to work with arrays

#### Dependency version upgrade
{: #dependency-1-31-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5196">CALCITE-5196</a>]
  Bump apiguardian to 1.1.2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5221">CALCITE-5221</a>]
  Upgrade Avatica version to 1.22.0. Vulnerability fix
  <a href="http://cve.mitre.org/cgi-bin/cvename.cgi?name=2022-36364">CVE-2022-36364</a>
  (see <a href="https://issues.apache.org/jira/browse/CALCITE-5218">CALCITE-5218</a>)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5115">CALCITE-5115</a>]
  Upgrade jackson-databind from 2.9.10.1 to 2.13.2.1, and jackson from 2.10.0 to 2.13.2.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5112">CALCITE-5112</a>]
  Upgrade Jetty from 9.4.15.v20190215 to 9.4.46.v20220331
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5070">CALCITE-5070</a>]
  Upgrade Jekyll and ruby gems for site generation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5037">CALCITE-5037</a>]
  Upgrade HSQLDB to 2.5.2


#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-31-0}
* [<a href="https://issues.apache.org/jira/browse/CALCITE-35">CALCITE-35</a>]
  Support parsing parenthesized joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5169">CALCITE-5169</a>]
  `xx < 1 OR xx > 1` cannot be simplified to `xx <> 1`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4448">CALCITE-4448</a>]
  Use `TableMacro` user-defined table functions with `QueryableTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5000">CALCITE-5000</a>]
  Expand `AGGREGATE_REDUCE_FUNCTIONS`, when arg of agg-call exists in the
  aggregate's group
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5091">CALCITE-5091</a>]
  `RelMdRowCount` can return more accurate rowCount when fetch is deterministic
  and offset is dynamic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5149">CALCITE-5149</a>]
  Refine `RelMdColumnUniqueness` for Aggregate by considering intersect keys
  between target keys and group keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5036">CALCITE-5036</a>]
  `RelMdPredicates` support to analyze constant key for the operator of
  `IS_NOT_DISTINCT_FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5044">CALCITE-5044</a>]
  JDBC adapter generates integer literal in `ORDER BY`, which some dialects
  wrongly interpret as a reference to a field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4936">CALCITE-4936</a>]
  Generalize `FilterCalcMergeRule`/`ProjectCalcMergeRule` to accept any
  `Filter`/`Project`/`Calc` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5083">CALCITE-5083</a>]
  In `RelBuilder.project_`, do not unwrap SARGs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5061">CALCITE-5061</a>]
  Improve recursive application of the field trimming
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3890">CALCITE-3890</a>]
  Derive `IS NOT NULL` filter for the inputs of inner join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5118">CALCITE-5118</a>]
  `SqlDatePartFunction#rewriteCall` should check operands length
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5162">CALCITE-5162</a>]
  `RelMdUniqueKeys` can return more precise unique keys for Aggregate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5073">CALCITE-5073</a>]
  `JoinConditionPushRule` cannot infer `LHS.C1 = LHS.C2` from
  `LHS.C1 = RHS.C1 AND LHS.C2 = RHS.C1`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5107">CALCITE-5107</a>]
  Support SQL hint for `Filter`, `SetOp`, `Sort`, `Window`, `Values`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5194">CALCITE-5194</a>]
  Cannot parse parenthesized `UNION` in `FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5206">CALCITE-5206</a>]
  Parser allows `MERGE` with mismatched parentheses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4746">CALCITE-4746</a>]
  `PIVOT` with aggregate and no without alias fails in Babel parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5045">CALCITE-5045</a>]
  Alias within GroupingSets throws type mis-match exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5145">CALCITE-5145</a>]
  `CASE` statement within `GROUPING SETS` throws type mis-match exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5195">CALCITE-5195</a>]
  `ArrayIndexOutOfBoundsException` when inferring more equal conditions from join
  condition for semi join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5157">CALCITE-5157</a>]
  Query that applies dot operator (field access) to parenthesized expression
  throws `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5191">CALCITE-5191</a>]
  Allow `ORDER BY` alias in BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5134">CALCITE-5134</a>]
  Queries with subquery inside select list does not work if subquery uses table
  from left join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5177">CALCITE-5177</a>]
  Query loses hint after decorrelation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5143">CALCITE-5143</a>]
  Allow custom time unit abbreviations in `FLOOR`, `CEIL`, `EXTRACT`,
  `DATE_PART`, `DATEADD`, `DATEDIFF` and similar functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5179">CALCITE-5179</a>]
  In `RelToSqlConverter`, `AssertionError` for values with more than two items
  when `SqlDialect#supportsAliasedValues` is false
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4907">CALCITE-4907</a>]
  JDBC adapter cannot push down join ON `TRUE` (cartesian product)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5147">CALCITE-5147</a>]
  Allow `DATE`, `TIME`, `TIMESTAMP`, `INTERVAL` literals in BigQuery dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5013">CALCITE-5013</a>]
  Unparse `SqlSetOperator` should be retained parentheses when generating SQL for
  `UNION ... LIMIT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4897">CALCITE-4897</a>]
  Implicit type conversion is not complete for set operation in DML
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5027">CALCITE-5027</a>]
  Incorrect format for timestamp literals in `SqlDialect.quoteTimestampLiteral`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5153">CALCITE-5153</a>]
  Create an immutable version of `ListSqlOperatorTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5139">CALCITE-5139</a>]
  Improve Join print plan to add the `CorrelationId` info
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5003">CALCITE-5003</a>]
  `MergeUnion` on types with different collators produces wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5117">CALCITE-5117</a>]
  Optimize the `EXISTS` sub-query using `RelMdRowCount` metadata
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4861">CALCITE-4861</a>]
  Optimization of chained `CAST` calls can lead to unexpected behavior
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5048">CALCITE-5048</a>]
  Query with parameterized `LIMIT` and correlated sub-query throws
  `AssertionError`, "not a literal"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5032">CALCITE-5032</a>]
  `RelOptUtil#splitJoinCondition` returns wrong when there is no equal condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4992">CALCITE-4992</a>]
  Resource leak in Elasticsearch adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4401">CALCITE-4401</a>]
  `SqlJoin.toString` throws `RuntimeException`, "No list started"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5088">CALCITE-5088</a>]
  `JsonBuilder` should escape backslashes in JSON strings
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5021">CALCITE-5021</a>]
  Double `JOIN` is created for `NOT IN` when `IN`-list that the values all
  non-nullable is converted to `Values`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5064">CALCITE-5064</a>]
  Dialect factory returns ANSI SQL dialect for BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4989">CALCITE-4989</a>]
  Nested JSON_OBJECT creation does not produce proper JSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5050">CALCITE-5050</a>]
  Metadata (`RelMdRowCount`) should reflect the fact that an `Aggregate` with no
  `GROUP BY` always returns 1 row
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4913">CALCITE-4913</a>]
  Deduplicate correlated variables in `SELECT` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5150">CALCITE-5150</a>]
  Parser should parse subquery with order by inside array constructor
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5171">CALCITE-5171</a>]
  `NATURAL` join and `USING` should fail if join columns are not unique
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5170">CALCITE-5170</a>]
  Assertion error on range distribution creation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5163">CALCITE-5163</a>]
  `MysqlSqlDialect` support to unparse `LISTAGG` aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5166">CALCITE-5166</a>]
  Method `accept(RelShuttle)` is not overridden in `LogicalCalc` and
  `LogicalTableModify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5137">CALCITE-5137</a>]
  `EnumerableUncollect` throws `NullPointerException` if input has ((List) null)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5081">CALCITE-5081</a>]
  Group keys of Aggregate are wrongly changed during decorrelation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5138">CALCITE-5138</a>]
  Join on condition generates wrong plan when the condition is sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5131">CALCITE-5131</a>]
  Remove redundant type cast

#### Build and test suite
{: #build-1-31-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5095">CALCITE-5095</a>]
  Support Java 18 and Guava 31.1-jre
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5140">CALCITE-5140</a>]
  Spark, Piglet tests fail in GitHub CI with OpenJ9
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4147">CALCITE-4147</a>]
  Rename master branch to main
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5038">CALCITE-5038</a>]
  Making `AGGREGATE_ANY_PULL_UP_CONSTANTS`'s test case more rigorous

#### Web site and documentation
{: #site-1-31-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5092">CALCITE-5092</a>]
  Update [site/README.md](https://github.com/apache/calcite/blob/main/site/README.md)
  about how to release the site
* Site: Add Jing Zhang as committer
* Site: Add Benchao Li as committer
* Site: Add Chunwei Lei and Vladimir Ozerov as PMC members
* Site: Outline process for becoming Calcite committer by request
* Site: Remove missing avatar for Ted Dunning
* Site: Fix release announcement for 1.30.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5075">CALCITE-5075</a>]
  Build fails due to rat check on Gemfile.lock
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5079">CALCITE-5079</a>]
  Update code demo of tutorial
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5102">CALCITE-5102</a>]
  Update github-pages gem for site build
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5106">CALCITE-5106</a>]
  Upgrade to Jekyll 4 and remove unnecessary dependencies from gemfile for site
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5108">CALCITE-5108</a>]
  Make website GDPR-compliant
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5110">CALCITE-5110</a>]
  Geode adapter's java doc url is invalid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5165">CALCITE-5165</a>]
  Improve javadoc
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3129">CALCITE-3129</a>]
  Automate website builds
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5111">CALCITE-5111</a>]
  jekyll-cache directory should be ignored by git
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5015">CALCITE-5015</a>]
  Fix typo in `PartiallyOrderedSet`

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.30.0">1.30.0</a> / 2022-03-20
{: #v1-30-0}

This release comes over two months after [1.29.0](#v1-29-0),
contains contributions from 29 authors,
and resolves 36 issues.

Among others, it is worth highlighting the following.

* [Babel parser support MySQL NULL-safe equal operator '<=>'](https://issues.apache.org/jira/browse/CALCITE-4980)
* [Support SQL hints for temporal table join](https://issues.apache.org/jira/browse/CALCITE-4967)
* [Fluent test fixtures so that dependent projects can write parser, validator and rules tests](https://issues.apache.org/jira/browse/CALCITE-4885)
* [Vulnerability issue CVE-2021-27568 fixed](https://issues.apache.org/jira/browse/CALCITE-5030)

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 17;
Guava versions 19.0 to 31.0.1-jre;
other software versions as specified in gradle.properties.

Contributors to this release:
Alessandro Solimando,
Bill Neil,
Chen Kai,
Eugen Stan,
Feng Zhu,
Jacques Nadeau,
Jake Xie,
Jay Narale,
Jiatao Tao,
Jing Zhang,
Julian Hyde,
Liya Fan (release manager),
LM Kang,
mans2singh,
Marco Jorge,
Marieke Gueye,
NobiGo,
Roman Puchkovskiy,
Ruben Quesada Lopez,
Scott Reynolds,
Soumyakanti Das,
Stamatis Zampetakis,
Vova Vysotskyi,
Will Noble,
Xiong Duan,
Xurenhe,
Yanjing Wang,
Yiqun Zhang,
Zhe Hu.

#### New features
{: #new-features-1-30-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4980">CALCITE-4980</a>]
  Babel parser support MySQL NULL-safe equal operator '<=>'
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4967">CALCITE-4967</a>]
  Support SQL hints for temporal table join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4885">CALCITE-4885</a>]
  Fluent test fixtures so that dependent projects can write parser, validator and rules tests

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-30-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5040">CALCITE-5040</a>]
  `SqlTypeFactoryTest.testUnknownCreateWithNullabilityTypeConsistency` fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5019">CALCITE-5019</a>]
  Avoid multiple scans when table is `ProjectableFilterableTable` and projections and filters act on different columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5011">CALCITE-5011</a>]
  `CassandraAdapterDataTypesTest` fails with initialization error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5008">CALCITE-5008</a>]
  Ignore synthetic and static methods in `MetadataDef`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4997">CALCITE-4997</a>]
  Keep `APPROX_COUNT_DISTINCT` in some `SqlDialect`s
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4996">CALCITE-4996</a>]
  In `RelJson`, add a `readExpression` method that converts JSON to a `RexNode` expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4995">CALCITE-4995</a>]
  `AssertionError` caused by `RelFieldTrimmer` on `SEMI/ANTI` join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4994">CALCITE-4994</a>]
  SQL-to-RelNode conversion is slow if table contains hundreds of fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4991">CALCITE-4991</a>]
  Improve `RuleEventLogger` to also print input rels in `FULL_PLAN` mode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4988">CALCITE-4988</a>]
  `((A IS NOT NULL OR B) AND A IS NOT NULL)` can't be simplify to `(A IS NOT NULL)` When `A` is deterministic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4986">CALCITE-4986</a>]
  Make `HepProgram` thread-safe
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4968">CALCITE-4968</a>]
  Use `TOP N` for MsSQL instead of `FETCH` without `OFFSET`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4965">CALCITE-4965</a>]
  `IS NOT NULL` failed in Elasticsearch Adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4963">CALCITE-4963</a>]
  Make it easier to implement interface `SqlDialectFactory`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4953">CALCITE-4953</a>]
  Deprecate `TableAccessMap` class
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4952">CALCITE-4952</a>]
  Introduce a simplistic `RelMetadataQuery` option
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4912">CALCITE-4912</a>]
  Confusing javadoc of `RexSimplify.simplify`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4901">CALCITE-4901</a>]
  JDBC adapter incorrectly adds `ORDER BY` columns to the `SELECT` list of generated SQL query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4877">CALCITE-4877</a>]
  Support Snapshot in `RelMdColumnOrigins`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4872">CALCITE-4872</a>]
  Add `UNKNOWN` value to enum `SqlTypeName`, distinct from the `NULL` type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4702">CALCITE-4702</a>]
  Error when executing query with `GROUP BY` constant via JDBC adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4683">CALCITE-4683</a>]
  IN-list converted to JOIN throws type mismatch exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4323">CALCITE-4323</a>]
  If a view definition has an `ORDER BY` clause, retain the sort if the view is used in a query at top level
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4054">CALCITE-4054</a>]
  `RepeatUnion` containing a `Correlate` with a `transientScan` on its RHS
  causes `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3673">CALCITE-3673</a>]
  `ListTransientTable` should not leave tables in the schema
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3627">CALCITE-3627</a>]
  Incorrect null semantic for `ROW` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1794">CALCITE-1794</a>]
  Expressions with numeric comparisons are not simplified when `CAST` is present

#### Build and test suite
{: #build-1-30-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5006">CALCITE-5006</a>]
  Gradle tasks for launching JDBC integration tests are not working
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4960">CALCITE-4960</a>]
  Enable unit tests in Elasticsearch Adapter

#### Dependency version upgrade
{: #dependency-1-30-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-5030">CALCITE-5030</a>]
  Upgrade jsonpath version from 2.4.0 to 2.7.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5025">CALCITE-5025</a>]
  Upgrade commons-io version from 2.4 to 2.11.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-5007">CALCITE-5007</a>]
  Upgrade H2 database version to 2.1.210
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4973">CALCITE-4973</a>]
  Upgrade log4j2 version to 2.17.1

#### Web site and documentation
{: #site-1-30-0}

* Site: Update PMC Chair
* Site: Add external resources section in the community page
* Site: Add "calcite-clj - Use Calcite with Clojure" in talks section
* Site: Add Alessandro Solimando as committer
* Site: Change the javadoc title to Apache Calcite API
* Site: For tables that display results, center the content horizontally
* Site: Add syntax highlighting to SQL statements
* Site: Improve HTML tables display & update CSV tutorial

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.29.0">1.29.0</a> / 2021-12-26
{: #v1-29-0}

This release comes two months after [1.28.0](#v1-28-0),
contains contributions from 23 authors,
and resolves 47 issues.

This release upgrades
<a href="https://issues.apache.org/jira/browse/CALCITE-4950">log4j2 to 2.17.0</a>
to fix security vulnerabilities such as
<a href="http://cve.mitre.org/cgi-bin/cvename.cgi?name=2021-44228">CVE-2021-44228</a>
and
<a href="http://cve.mitre.org/cgi-bin/cvename.cgi?name=2021-45105">CVE-2021-45105</a>.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 17;
Guava versions 19.0 to 31.0.1-jre;
other software versions as specified in gradle.properties.

Contributors to this release:
Ada Wong,
Aleksey Plekhanov,
Alessandro Solimando,
Chunwei Lei,
Francesco Gini,
Jacques Nadeau,
Jay Narale,
Julian Hyde,
liuyanze,
Louis Kuang,
NobiGo,
Ruben Quesada Lopez,
Rui Wang (release manager),
Sergey Nuyanzin,
Stamatis Zampetakis,
Thomas Rebele,
Vladimir Sitnikov,
Will Noble,
Zhe Hu.

#### New features
{: #new-features-1-29-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4822">CALCITE-4822</a>]
  Add `ARRAY_CONCAT`, `ARRAY_REVERSE`, `ARRAY_LENGTH` functions for BigQuery dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4877">CALCITE-4877</a>]
  When a plugin class is not found, make the exception more explicit
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4841">CALCITE-4841</a>]
  Support `decimal` column type in CSV and File adapters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4925">CALCITE-4925</a>]
  `AggregateReduceFunctionsRule` should accept arbitrary predicates

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-29-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4839">CALCITE-4839</a>]
  Remove remnants of `ImmutableBeans` post 1.28 release
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4795">CALCITE-4795</a>]
  In class `SqlBasicCall`, make the `operands` field private
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4818">CALCITE-4818</a>]
  `AggregateExpandDistinctAggregatesRule` must infer correct data type for top
  aggregate calls
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4551">CALCITE-4551</a>]
  Reusing immutable metadata cache keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4131">CALCITE-4131</a>]
  The `XmlFunctions` exception handled by `System.out`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4875">CALCITE-4875</a>]
  `NVL` function incorrectly changes nullability of its operands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4844">CALCITE-4844</a>]
  `IN`-list that references columns is wrongly converted to `Values`, and gives
  incorrect results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4846">CALCITE-4846</a>]
  `IN`-list that includes `NULL` converted to `Values` throws exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4884">CALCITE-4884</a>]
  Provide a new constructor for `RelJsonWriter` to allow customized `JsonBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4876">CALCITE-4876</a>]
  JDBC adapter generates wrong SQL in Calcite dialect when `EnumerableIntersect`
  is followed by `EnumerableLimit`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4883">CALCITE-4883</a>]
  When `Exchange` is created from externalized JSON, `RelDistribution` is not
  correctly set in its `traitSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4783">CALCITE-4783</a>]
  `RelFieldTrimmer` incorrectly drops filter condition
* Log plan after physical tweaks in new line
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4927">CALCITE-4927</a>]
  Remove deprecated method `RelBuilder.groupKey(ImmutableBitSet, ImmutableList)`
  that clashes with newer API method
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4928">CALCITE-4928</a>]
  Decouple Janino from `RelMetadataQuery`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4932">CALCITE-4932</a>]
  Deprecate `JdbcCalc` and remove `JdbcCalcRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4894">CALCITE-4894</a>]
  Materialized view rewriting fails for conjunctive top expressions in `SELECT`
  clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4929">CALCITE-4929</a>]
  Add default methods for `getDef` on metadata handlers
* Improve debug message in `IterativeRuleDriver`
* Remove duplicate entries from `RelOptRules.CALC_RULES`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4906">CALCITE-4906</a>]
  Wrong result for scalar sub-query (single value aggregation) from empty input
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4941">CALCITE-4941</a>]
  `SemiJoinRule` loses hints
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4895">CALCITE-4895</a>]
  `MAP` type in user-defined function (UDF) cannot be created from externalized
  JSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4946">CALCITE-4946</a>]
  Add method `RelBuilder.size()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4704">CALCITE-4704</a>]
  Log produced plan after rule application using explain formatting
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4700">CALCITE-4700</a>]
  `AggregateUnionTransposeRule` produces wrong `groupingSets` for the top
  `Aggregate`

#### Build and test suite
{: #build-1-29-0}

* Exclude kotlin-stdlib from `:core` runtime dependencies
* Clarify why squash commits option in GitHub PR merge is disabled
* Keep backslash when autoformatting `...\n" +`
* Use GitHub Action concurrency feature to cancel stale CI executions
* Set timeout for running Druid tests in GitHub CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4917">CALCITE-4917</a>]
  Add test for `a IS NOT NULL AND a = b` simplification
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4851">CALCITE-4851</a>]
  Build gives lots of '`Execution optimizations have been disabled`' warnings

#### Dependency version upgrade
{: #dependency-1-29-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4847">CALCITE-4847</a>]
  Support Java 16 and 17
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4858">CALCITE-4858</a>]
  Use Log4j2 instead of unsupported Log4j (1.x) in tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4768">CALCITE-4768</a>]
  Upgrade DataStax Driver for Apache Cassandra® version to latest 4.x
* Bump `com.github.vlsi.vlsi-release-plugins` to 1.76
* Update Gradle to 7.3
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4937">CALCITE-4937</a>]
  Upgrade Calcite to Avatica 1.20
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4938">CALCITE-4938</a>]
  Upgrade SQLLine to 1.12.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4948">CALCITE-4948</a>]
  Upgrade Elasticsearch to 7.10.2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4950">CALCITE-4950</a>]
  Upgrade log4j2 version 2.17.0


#### Web site and documentation
{: #site-1-29-0}

* Site: Add Xiong Duan as committer
* Site: Fix typo in reference.md


## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.28.0">1.28.0</a> / 2021-10-19
{: #v1-28-0}

This release comes four months after [1.27.0](#v1-27-0),
contains contributions from 38 authors,
and resolves 76 issues.
New features include the
<a href="https://issues.apache.org/jira/browse/CALCITE-4486">UNIQUE</a>
sub-query predicate, the
<a href="https://issues.apache.org/jira/browse/CALCITE-4661">MODE</a> aggregate function,
<a href="https://issues.apache.org/jira/browse/CALCITE-4644">PERCENTILE_CONT and PERCENTILE_DISC</a>
inverse distribution functions, an
<a href="https://issues.apache.org/jira/browse/CALCITE-4614">Exasol dialect</a>
for the JDBC adapter, and improvements to
<a href="https://issues.apache.org/jira/browse/CALCITE-4779">materialized</a>
<a href="https://issues.apache.org/jira/browse/CALCITE-3935">view</a>
<a href="https://issues.apache.org/jira/browse/CALCITE-4774">recognition</a>.

This release contains some breaking changes due to the
[replacement of ImmutableBeans with Immutables](https://issues.apache.org/jira/browse/CALCITE-4787);
the changes concern custom planner rule configurations, in particular
`interface RelRule.Config`, and are fully described in the
[news item]({{ site.baseurl }}/news/2021/10/19/release-1.28.0).
Two APIs are deprecated and will be [removed in release 1.29](#to-be-removed-in-1-29-0).

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 15;
Guava versions 19.0 to 31.0.1-jre;
other software versions as specified in gradle.properties.

Contributors to this release:
Alessandro Solimando,
Alon Eldar,
Amir Gajst,
Bruce Irschick,
dz,
Evgeniy Stanilovskiy,
Feng Zhu,
Grzegorz Gierlach,
Haisheng Yuan,
Jack Scott,
Jacky Yin,
Jacques Nadeau,
James Starr,
Jesus Camacho Rodriguez,
Jianhui Dong,
Jiasen Sheng,
Julian Hyde (release manager),
Liu Enze,
Michael Mior,
Narayanan Venkateswaran,
Nick Riasanovsky,
NobiGo,
Rafay Qureshi,
Ruben Quesada Lopez,
Sergey Nuyanzin,
Stamatis Zampetakis,
Taras Ledkov,
Thomas Rebele,
TJ Banghart,
Ulrich Kramer,
Vladimir Ozerov,
Vladimir Sitnikov,
Will Noble,
Xurenhe,
Yanjing Wang,
Yingyu Wang,
YuKong.

#### Deprecated for removal next release
{: #to-be-removed-in-1-29-0}

* In 1.28,
  [<a href="https://issues.apache.org/jira/browse/CALCITE-4787">CALCITE-4787</a>]
  added `class  Immutables` and deprecated `ImmutableBeans`; in 1.29,
  [<a href="https://issues.apache.org/jira/browse/CALCITE-4839">CALCITE-4839</a>]
  will remove `ImmutableBeans`
* In 1.28,
  [<a href="https://issues.apache.org/jira/browse/CALCITE-4795">CALCITE-4795</a>]
  deprecated the `operands` field of `SqlBasicCall`. Before 1.29, we will make
  that field private.

#### New features
{: #new-features-1-28-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4719">CALCITE-4719</a>]
  Add variants of `RexSubQuery` that collect sub-queries into `MULTISET`, `ARRAY`
  and `MAP` collections
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3524">CALCITE-3524</a>]
  In `RelBuilder`, add methods for creating various kinds of sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2736">CALCITE-2736</a>]
  `ReduceExpressionsRule` never reduces dynamic expressions but this should be
  configurable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4847">CALCITE-4847</a>]
  Parse SQL with BigQuery-style quoted identifiers and character literals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4805">CALCITE-4805</a>]
  Calcite should convert a small `IN`-list as if the user had written `OR`, even
  if the `IN`-list contains `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4779">CALCITE-4779</a>]
  If `GROUP BY` clause contains literal, materialized view recognition fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4486">CALCITE-4486</a>]
  `UNIQUE` sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3935">CALCITE-3935</a>]
  Enhance join materialization, support to pull-up filters under join of left or
  right
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4767">CALCITE-4767</a>]
  JDBC adapter wrongly quotes backticks inside BigQuery identifiers
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4774">CALCITE-4774</a>]
  Materialized view recognition fails for equivalent predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4742">CALCITE-4742</a>]
  Implement `SOME <>` sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4726">CALCITE-4726</a>]
  Support aggregate calls with a `FILTER` clause in
  `AggregateExpandWithinDistinctRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4748">CALCITE-4748</a>]
  If there are duplicate `GROUPING SETS`, Calcite should return duplicate rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4665">CALCITE-4665</a>]
  Allow `Aggregate.groupKey` to be a strict superset of `Aggregate.groupKeys`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4724">CALCITE-4724</a>]
  In JDBC adapter for ClickHouse, implement `Values` by generating `SELECT`
  without `FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4673">CALCITE-4673</a>]
  If arguments to a table function are correlation variables, `SqlToRelConverter`
  should eliminate duplicate variables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4642">CALCITE-4642</a>]
  Use `RelDataTypeSystem` from `Config` in `Planner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4661">CALCITE-4661</a>]
  Add `MODE` aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4420">CALCITE-4420</a>]
  Some simple arithmetic operations can be simplified
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4640">CALCITE-4640</a>]
  Propagate table scan hints to JDBC
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4668">CALCITE-4668</a>]
  `RelBuilder.join` should convert `Correlate` to `Join` if correlation variable
  is unused
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4644">CALCITE-4644</a>]
  Add `PERCENTILE_CONT` and `PERCENTILE_DISC` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4614">CALCITE-4614</a>]
  Exasol dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4158">CALCITE-4158</a>]
  In generated SQL, "`*`" should be followed by space
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4606">CALCITE-4606</a>]
  In Elasticsearch adapter, translate `SEARCH` call to `termsQuery`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4499">CALCITE-4499</a>]
  `FilterJoinRule` misses opportunity to push `Filter` to `SemiJoin` input

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-28-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4848">CALCITE-4848</a>]
  Adding a `HAVING` condition to a query with a dynamic parameter makes the result
  always empty
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4550">CALCITE-4550</a>]
  Simplify `JaninoRelMetadataProvider` API for binding methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4740">CALCITE-4740</a>]
  JDBC adapter generates incorrect `HAVING` clause in BigQuery dialect
* Refactor: Introduce field `SqlUtil.GENERATED_EXPR_ALIAS_PREFIX`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4616">CALCITE-4616</a>]
  `AggregateUnionTransposeRule` causes row type mismatch when some inputs have
  unique grouping key
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4795">CALCITE-4795</a>]
  In class `SqlBasicCall`, deprecated the `operands` field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4628">CALCITE-4628</a>]
  If `SqlImplementor` fails, include the `RelNode` in the exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4757">CALCITE-4757</a>]
  In Avatica, support columns of type `NULL` in query results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4602">CALCITE-4602</a>]
  `ClassCastException` retrieving from `ARRAY` that has mixed `INTEGER` and
  `DECIMAL` elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4600">CALCITE-4600</a>]
  `ClassCastException` retrieving from an `ARRAY` that has `DATE`, `TIME` or
  `TIMESTAMP` elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3338">CALCITE-3338</a>]
  Error with `executeBatch` and `preparedStatement` when using `RemoteMeta`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4811">CALCITE-4811</a>]
  `Coalesce(null, row)` fails with `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3583">CALCITE-3583</a>]
  `Exchange` operator deserialize fails when the `RexInput` has no `RelCollation`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3745">CALCITE-3745</a>]
  `CompileException` in `UnitCompiler` when using multiple class loaders
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4834">CALCITE-4834</a>]
  `JaninoRelMetadataProvider` uses hardcoded class name
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4819">CALCITE-4819</a>]
  `SemiJoin` operator is not skipped in materialized view-based rewriting
  algorithm
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4546">CALCITE-4546</a>]
  Change metadata dispatch to avoid registration of all `RelNode` subtypes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4787">CALCITE-4787</a>]
  Replace `ImmutableBeans` with `Immutables` in `core` module
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-4830">CALCITE-4830</a>]
    Remove remaining uses of `ImmutableBeans` and deprecate
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-4825">CALCITE-4825</a>]
    Move remaining core/main off of `ImmutableBeans`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4532">CALCITE-4532</a>]
  Correct code generated for primitive-object `ConstantExpression`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3409">CALCITE-3409</a>]
  Add a method in `RelOptMaterializations` to allow registering `UnifyRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4773">CALCITE-4773</a>]
  `RelDecorrelator`'s `RemoveSingleAggregateRule` can produce result with wrong
  row type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4544">CALCITE-4544</a>]
  Deprecate `Metadata` API backed by Java Reflection
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4772">CALCITE-4772</a>]
  `PushProjector` should retain alias when handling `RexCall`
* Remove obsolete/misleading comments in `RelOptUtil#classifyFilters`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4784">CALCITE-4784</a>]
  Ensure `Correlate#requiredColumns` is subset of columns in left relation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4177">CALCITE-4177</a>]
  `RelJson` should throw if asked to deserialize a call to an unknown operator
* Add `RelBuilder.lessThan`, and use `RelBuilder` shorthands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4766">CALCITE-4766</a>]
  Remove unreachable code from `SqlValidatorImpl#performUnconditionalRewrites`
  for `Values` node
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4747">CALCITE-4747</a>]
  In `HepPlanner`, remove outdated graph edges
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4760">CALCITE-4760</a>]
  `RelBuilder` creation fails with error '`No suitable driver found for
  jdbc:calcite:`' in shaded Calcite
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4584">CALCITE-4584</a>]
  Using function in `PARTITION BY` list of `OVER` window causes conversion
  exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4734">CALCITE-4734</a>]
  If there are duplicate `RexNode` in `MutableCalc`, `SubstitutionVisitor` should
  return right rebuild `RexNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4741">CALCITE-4741</a>]
  `AbstractRelNode#getId` can overflow into a negative value, causing
  `CompileException` in the `implement` methods of certain `Enumerable`
  sub-classes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4652">CALCITE-4652</a>]
  `AggregateExpandDistinctAggregatesRule` must cast top aggregates to original
  type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4716">CALCITE-4716</a>]
  `ClassCastException` converting Sarg in `RelNode` to SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4706">CALCITE-4706</a>]
  JDBC adapter generates casts exceeding Redshift's data types bounds
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4485">CALCITE-4485</a>]
  JDBC adapter generates invalid SQL when one of the joins is `INNER JOIN ... ON
  TRUE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4623">CALCITE-4623</a>]
  `SemiJoinRule` should not match semi-join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4692">CALCITE-4692</a>]
  Redshift does not support `DOUBLE` or `TINYINT` datatypes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4690">CALCITE-4690</a>]
  Error when executing query with `CHARACTER SET` in Redshift
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4675">CALCITE-4675</a>]
  Error executing query with SUM and multiplication via JDBC adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4674">CALCITE-4674</a>]
  Excess quotes in generated SQL when "`*`" is a column alias
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3775">CALCITE-3775</a>]
  Implicit lookup methods in `SimpleCalciteSchema` ignore case sensitivity
  parameter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4638">CALCITE-4638</a>]
  `VolcanoPlanner` fails to recognize transformation rule correctly in the
  top-down mode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4655">CALCITE-4655</a>]
  `JdbcTable.scan` throws `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4636">CALCITE-4636</a>]
  Switch out of agg mode when constructing `RelCollation` for aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4619">CALCITE-4619</a>]
  `FULL JOIN` plan cannot be executed in MySQL

#### Build and test suite
{: #build-1-28-0}

* Bump JDK from 15 to 17 in seed build cache CI jobs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4798">CALCITE-4798</a>]
  Gradle build fails due to deprecated metadata APIs
* Use jdk16 instead of jdk17 since jdk17 is not yet available at AppVeyor
* Fix string reference to `HrSchema` in `MaterializationTest` with
  `HrSchema.class.getName()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4829">CALCITE-4829</a>]
  Bump Gradle to 7.2 and test with Java 17 at GitHub Actions
* Fix `ErrorProne` violations in `testkit`
* Add missing `@Override` annotations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4821">CALCITE-4821</a>]
  Move utility test classes into `calcite-testkit` and unpublish `-test.jar`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4823">CALCITE-4823</a>]
  Suppress warnings for `java.security.AccessController` deprecation
* Skip `EqualsHashCode` verification in `ErrorProne`: it is already verified with
  `Checkstyle`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4790">CALCITE-4790</a>]
  Make Gradle pass the `user.timezone` property to the test JVM
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4793">CALCITE-4793</a>]
  `CassandraAdapterDataTypesTest.testCollectionsInnerValues` fails depending on
  the user timezone
* Replace deprecated `com.google.common.io.Files.createTempDir()` with
  `java.nio.file.Files.createTempDirectory()` in ElasticSearch tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4789">CALCITE-4789</a>]
  Build is broken on Guava versions &lt; 21
* Enable `JdbcTest#testBushy` and update expected plan
* `RelOptRulesTest` improvements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4312">CALCITE-4312</a>]
  Improve content of `prepareVote` draft email

#### Dependency version upgrade
{: #dependency-1-28-0}

* Bump Guava maximum version up to 31.0.1-jre
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4762">CALCITE-4762</a>]
  Upgrade Calcite to Avatica 1.19
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4836">CALCITE-4836</a>]
  Upgrade protobuf-java 3.6.1 &rarr; 3.17.1
* Bump JUnit5 to 5.8.1

#### Web site and documentation
{: #site-1-28-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4835">CALCITE-4835</a>]
  Release Calcite 1.28.0
* Site: Pronouns, talks
* Site: Add Zhaohui Xu as committer
* Site: Update fengzhu's organization and add pronouns
* Site: Remove vote email from release instructions, and minor improvements
* Site: Add upcoming talk about Morel and update past talks section
* Site: Remove contributors name from commit summary
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4656">CALCITE-4656</a>]
  Broken CI links on develop web page
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4796">CALCITE-4796</a>]
  Travis links in `README.md` should point to `app.travis-ci.com` instead of
  `travis-ci.org`
* Site: HTTP to HTTPS redirection is not working
* Site: Add zabetak's pronouns
* Site: Add michaelmior's pronouns
* Site: Update jhyde's organization and add pronouns
* Site is not published due to bad yaml file suffix
* Site: Add upcoming talk at ApacheCon'21 and info about tutorial at BOSS21
* Site: Sort table of aggregate functions
* Site: Deploy using `.asf.yml`
* Site: Add Vladimir Ozerov as committer
* Site: Remove nowadays redundant minified javascript files

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.27.0">1.27.0</a> / 2021-06-03
{: #v1-27-0}

This release comes eight months after [1.26.0](#v1-26-0). It includes more than 150 resolved
issues, comprising a few new features, three minor breaking changes, many bug-fixes and small
improvements, as well as code quality enhancements and better test coverage.

Among others, it is worth highlighting the following:

* [InnoDB adapter](https://issues.apache.org/jira/browse/CALCITE-4034)
* [Three-valued logic for SEARCH operator](https://issues.apache.org/jira/browse/CALCITE-4446)
* [MergeUnion operator in Enumerable convention](https://issues.apache.org/jira/browse/CALCITE-3221)
* [Explain plan with DOT format](https://issues.apache.org/jira/browse/CALCITE-4260)
* [ErrorProne code quality checks](https://issues.apache.org/jira/browse/CALCITE-4314)

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 15;
Guava versions 19.0 to 29.0-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-27-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4521">CALCITE-4251</a>]
  Get the origin column, even if it is derived
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4570">CALCITE-4570</a>]
  Always validate preconditions in Filter/Correlate/Snapshot expressions when
  assertions are enabled
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4427">CALCITE-4427</a>]
  Make `SUBSTRING` operator comply with ISO standard SQL

#### New features
{: #new-features-1-27-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4564">CALCITE-4564</a>]
  Initialization context for non-static user-defined functions (UDFs)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4477">CALCITE-4477</a>]
  In `Interpreter`, support table-valued functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4418">CALCITE-4418</a>]
  Allow Interpreter to read from JDBC input
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3574">CALCITE-3574</a>]
  Add `RLIKE` operator (similar to `LIKE`, but Hive- and Spark-specific)
  (Shradha Ambekar)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4483">CALCITE-4483</a>]
  `WITHIN DISTINCT` clause for aggregate functions (experimental)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3221">CALCITE-3221</a>]
  Add `MergeUnion` operator in `Enumerable` convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4349">CALCITE-4349</a>]
  `GROUP_CONCAT` aggregate function (MySQL's equivalent of `LISTAGG`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4443">CALCITE-4443</a>]
  Add `ILIKE` operator (as `LIKE`, but case-insensitive and Postgres-specific)
  (Ondřej Štumpf)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4456">CALCITE-4456</a>]
  Allows all value expressions in `ROW`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4433">CALCITE-4433</a>]
  Add `UNPIVOT` operator to SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4408">CALCITE-4408</a>]
  Implement Oracle `SUBSTR` function (James Starr)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4374">CALCITE-4374</a>]
  Support materialized view recognition when query distinct aggregate on target
  `GROUP BY` columns (xzh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4369">CALCITE-4369</a>]
  Support `COUNTIF` aggregate function for BigQuery (Aryeh Hillman)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4354">CALCITE-4354</a>]
  Allow `ITEM` operator on `ROW/STRUCT` data types (Alessandro Solimando)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4335">CALCITE-4335</a>]
  `ARRAY_AGG`, `ARRAY_CONCAT_AGG`, `STRING_AGG` aggregate functions for BigQuery
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2935">CALCITE-2935</a>]
  Support `BOOL_AND`, `BOOL_OR`, `LOGICAL_AND`, `LOGICAL_OR` aggregate functions
  (ShuMingLi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3731">CALCITE-3731</a>]
  Add `IF` function for BigQuery, Hive and Spark dialects (Vaibhav Jain)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4260">CALCITE-4260</a>]
  Support plan explain with `DOT` format (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4297">CALCITE-4297</a>]
  Allow BigQuery to parse and validate niladic functions (Mr. Swett)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4034">CALCITE-4034</a>]
  `InnoDB` adapter (neoremind)

#### Bug fixes, API changes and minor enhancements
{: #fixes-1-27-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4497">CALCITE-4497</a>]
  In `RelBuilder`, support windowed aggregate functions (OVER)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4620">CALCITE-4620</a>]
  Join on `CASE` causes `AssertionError` in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4446">CALCITE-4446</a>]
  Implement three-valued logic for SEARCH operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4621">CALCITE-4621</a>]
  `SemiJoinRule` throws `AssertionError` on `ANTI` join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4610">CALCITE-4610</a>]
  Join on range causes `AssertionError` in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4609">CALCITE-4609</a>]
  `AggregateRemoveRule` throws while handling `AVG`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4603">CALCITE-4603</a>]
  Least restrictive type considers only the last element in collections of collections
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4548">CALCITE-4548</a>]
  `SqlToRelConverter#convertExpression` cannot convert `SqlNode` with sub query (jibiyr)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2317">CALCITE-2317</a>]
  Support JDBC `DatabaseMetaData#getFunctions` (Malte Bellmann)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4594">CALCITE-4594</a>]
  Interpreter returns wrong result when `VALUES` has zero fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4510">CALCITE-4510</a>]
  `RexLiteral` can produce wrong digest for some user defined types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4560">CALCITE-4560</a>]
  Wrong plan when decorrelating `EXISTS` subquery with `COALESCE` in the predicate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4574">CALCITE-4574</a>]
  Wrong/Invalid plans when using `RelBuilder#join` with correlations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4591">CALCITE-4591</a>]
  `RelRunner` should throw SQLException if prepare fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4585">CALCITE-4585</a>]
  Improve error message from `RelRunner` (NobiGo)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4586">CALCITE-4586</a>]
  In piglet, allow creating a `PigRelBuilder` with custom `config.simplify()`
  (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4583">CALCITE-4583</a>]
  Control simplification in `RelBuilder#filter` with `config.simplify()` (Jiatao
  Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4571">CALCITE-4571</a>]
  In piglet, a Pig Latin script with multiple `STORE` commands causes the merging
  of multiple SQL statements (Mahesh Kumar Behera)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4569">CALCITE-4569</a>]
  In piglet, allow creating a `PigConverter` with custom properties (Mahesh Kumar
  Behera)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4572">CALCITE-4572</a>]
  Piglet fails if Pig Latin script contains `RANK` or `FILTER` operators (Mahesh
  Kumar Behera)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4579">CALCITE-4579</a>]
  Piglet throws `ClassCastException` if Pig Latin script contains `FLATTEN` or
  `STRSPLIT` operators (Mahesh Kumar Behera)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4515">CALCITE-4515</a>]
  Do not generate the new join tree from commute/associate rules if there are
  "always TRUE" conditions (Vladimir Ozerov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4535">CALCITE-4535</a>]
  `ServerDdlExecutor` cannot execute `DROP` commands with qualified object names
  (Vladimir Ozerov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4511">CALCITE-4511</a>]
  Distinct row count and population size for constant columns should be 1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4562">CALCITE-4562</a>]
  Improve simplification of "x IS TRUE" and "x LIKE '%'"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4556">CALCITE-4556</a>]
  `CalciteMetaImpl#createEmptyResultSet` should not pass class to
  `CursorFactory#deduce` (Alessandro Solimando)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4522">CALCITE-4522</a>]
  CPU cost of `Sort` should be lower if sort keys are empty (huangqixiang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4552">CALCITE-4552</a>]
  `Interpreter` does not close resources held by its nodes on close
* Add method RelJsonReader.readType
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4524">CALCITE-4524</a>]
  Make some fields non-nullable (`SqlSelect.selectList`,
  `DataContext.getTypeFactory`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4533">CALCITE-4533</a>]
  Incorrect semantics of `REPLACE` and `IF NOT EXISTS` keywords in
  `CREATE TABLE/SCHEMA` commands (Vladimir Ozerov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4342">CALCITE-4342</a>]
  More aggregate functions should be marked as splittable and ignore distinct
  optionality (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4526">CALCITE-4526</a>]
  `SqlSnapshot#unparse` loses the `AS` keyword when the table has alias (jibiyr)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4276">CALCITE-4276</a>]
  `MaterializedViewOnlyAggregateRule` performs invalid rewrite on query that
  contains join and time-rollup function (`FLOOR`) (Justin Swett)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2000">CALCITE-2000</a>]
  `UNNEST` a collection that has a field with nested data generates an `Exception`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4514">CALCITE-4514</a>]
  When merging `RelSets`, fine-tune which set is merged into which, for efficiency
  (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4437">CALCITE-4437</a>]
  `Sort` should be decorrelated even though it has fetch or limit when it
  is not inside a `Correlate` (Thomas Rebele)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4265">CALCITE-4265</a>]
  Improve error message when `CAST` to unknown type (Louis Kuang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4494">CALCITE-4494</a>]
  Improve performance of checking `RelNode` presence in `RelSubset` (Igor Lozynskyi)
* In `RelBuilder`, remove not-null arguments to `COUNT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4199">CALCITE-4199</a>]
  `RelBuilder` throws `NullPointerException` while implementing `GROUP_ID()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4491">CALCITE-4491</a>]
  Aggregation of window function produces invalid SQL for Postgres (Dominik
  Labuda)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4426">CALCITE-4426</a>]
  Short-circuit evaluating when comparing two `RelTraitSets` (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4482">CALCITE-4482</a>]
  Extract the default `SqlWriterConfig` in `SqlPrettyWriter`, reduce the overhead of
  `ImmutableBeans#create` (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4461">CALCITE-4461</a>]
  Do not use `Logical` nodes inside `Enumerable` rules (Vladimir Ozerov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4479">CALCITE-4479</a>]
  `vFloat in (1.0, 2.0)` throws `UnsupportedOperationException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4474">CALCITE-4474</a>]
  `SqlSimpleParser` inner Tokenizer should not recognize the sql of TokenType.ID
   or some keywords in some case (wangjie)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4431">CALCITE-4431</a>]
  Use `requireNonNull(var, "var")` instead of `requireNonNull(var)` for better error
  messages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4466">CALCITE-4466</a>]
  Do not invoke `RelTraitDef#convert` when the source trait satisfies the target
  trait (Vladimir Ozerov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4463">CALCITE-4463</a>]
  JDBC adapter for Spark generates incorrect `ORDER BY` syntax (Yanjing Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4453">CALCITE-4453</a>]
  `RexExecutorImpl#compile` should use `RexBuilder`'s type factory if possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4450">CALCITE-4450</a>]
  ElasticSearch query with `VARCHAR` literal projection fails with
  `JsonParseException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4449">CALCITE-4449</a>]
  Generate nicer SQL for Sarg `x IS NULL OR x NOT IN (1, 2)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4434">CALCITE-4434</a>]
  Cannot implement `CASE row WHEN row`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4425">CALCITE-4425</a>]
  Class `DefaultEdge` lacks a proper `toString` implementation (Liya Fan)
* Change return type of `RelBuilder#literal` from `RexNode` to `RexLiteral`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4435">CALCITE-4435</a>]
  Incorrect logic for validating `RexFieldAccess`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4436">CALCITE-4436</a>]
  Use the fields order from the struct type for `ITEM(STRUCT, INDEX)` access
  (Alessandro Solimando)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4429">CALCITE-4429</a>]
  `RelOptUtil#createCastRel` should throw if source and target row types have
  different number of fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4419">CALCITE-4419</a>]
  POSIX regex operators cannot be used within `RelBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4411">CALCITE-4411</a>]
  `RelNode` to SQL loses `DISTINCT` on window aggregation (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4284">CALCITE-4284</a>]
  `ImmutableBeans`: make reference properties non-nullable by default
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4199">CALCITE-4199</a>]
  Add nullability annotations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4199">CALCITE-4199</a>]
  Add package-level NonNull annotations to calcite packages
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4214">CALCITE-4214</a>]
  Make `RelDataType#getSqlTypeName` non-nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4251">CALCITE-4251</a>]
  `NullPointerException` in `LoptMultiJoin` when `mq#getColumnOrigin(left, i)`
  returns `null`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4415">CALCITE-4415</a>]
  `SqlStdOperatorTable.NOT_LIKE` has a wrong implementor
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4317">CALCITE-4317</a>]
  `RelFieldTrimmer` after trimming all the fields in an aggregate should not
  return a zero field Aggregate (Rafay)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4414">CALCITE-4414</a>]
  `RelMdSelectivity#getSelectivity` for `Calc` propagates predicate with wrong
  references
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4409">CALCITE-4409</a>]
  Improve exception when `RelBuilder` tries to create a field on a non-struct
  expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4393">CALCITE-4393</a>]
  `ExceptionInInitializerError` due to `NullPointerException` in `SqlCallBinding`
  caused by circular dependency
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4251">CALCITE-4251</a>]
  Support `Calc` and `SetOp` operator in `RelMdAllPredicates` (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4402">CALCITE-4402</a>]
  `SqlCall#equalsDeep` does not take into account the function quantifier (Huang
  Qixiang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4251">CALCITE-4251</a>]
  Get the origin column, even if it is derived (xzh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4406">CALCITE-4406</a>]
  `SqlTableRef` operator should create a `SqlTableRef` as the call
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4277">CALCITE-4277</a>]
  When `RelNode` has been removed from its subset, skip the origin rule match (Jiatao
  Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4392">CALCITE-4392</a>]
  The operation of checking types equal ignoring null can be more efficient
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4383">CALCITE-4383</a>]
  In `RelBuilder`, optimize `VALUES ... UNION ALL ... VALUES` to a single `VALUES`
  with multiple rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4394">CALCITE-4394</a>]
  When generating code for a function call, take the inferred types of the
  operands into account
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4389">CALCITE-4389</a>]
  Calls to `ROW` and implicit row constructor sometimes print too many spaces
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4380">CALCITE-4380</a>]
  Make class `SqlNodeList` implement `List<SqlNode>`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4390">CALCITE-4390</a>]
  `SqlMatchRecognize` returns wrong operand list (Dawid Wysakowicz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4364">CALCITE-4364</a>]
  `a IN (1, 2) AND a = 1` should be simplified to `a = 1`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4273">CALCITE-4273</a>]
  Support get expression lineage for Calc
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4350">CALCITE-4350</a>]
  The reverse operation of collation direction is overly relaxed (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4345">CALCITE-4345</a>]
  `AggregateCaseToFilterRule` throws `NullPointerException` when converting `CASE`
  without `ELSE` (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4233">CALCITE-4233</a>]
  In Elasticsearch adapter, support generating disjunction max (dis_max) queries
  (shlok7296)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4106">CALCITE-4106</a>]
  Consider `listCoerced` in `TypeCoercionImpl#inOperationCoercion` (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4352">CALCITE-4352</a>]
  `RexSimplify` incorrectly drops `IS NULL` and `IS NOT NULL` from `SEARCH`
  expressions
* BigQuery dialect should allow `GROUP BY` ordinal
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4332">CALCITE-4332</a>]
  Improve error when planning rule produces a relational expression with wrong
  row type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4225">CALCITE-4225</a>]
  Make `RelDecorrelator` pluggable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4305">CALCITE-4305</a>]
  Implicit column alias for single-column `VALUES`, and `UNNEST` of `ARRAY` and
  `MULTISET` constructors
* Add an overloaded `SqlOperator#createCall`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4321">CALCITE-4321</a>]
  JDBC adapter omits `FILTER (WHERE ...)` expressions when generating SQL
  (Jeremiah Rhoads Hall)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4325">CALCITE-4325</a>]
  `RexSimplify` incorrectly simplifies complex expressions that contain Sarg and
  `IS NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4240">CALCITE-4240</a>]
  `SqlTypeUtil#getMaxPrecisionScaleDecimal` returns a decimal with same
  precision and scale (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4333">CALCITE-4333</a>]
  `Sort` rel should be decorrelated even though it has fetch or limit when its
  parent is not a `Correlate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4302">CALCITE-4302</a>]
  Avoid cost re-propagation in `VolcanoPlanner` (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4324">CALCITE-4324</a>]
  Avoid sqlline classpath caching by default, add sqlline and sqlsh tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4315">CALCITE-4315</a>]
  `NPE` in `RelMdUtil#checkInputForCollationAndLimit`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4316">CALCITE-4316</a>]
  `NPE` when division includes nulls
* Add method RelBuilder.isDistinctFrom()
* Add class SqlBasicAggFunction
* Add generic info to `Map` & `Array` annotation
* Refactor: Add method SqlOperator.reverse()
* Refactor: Make HintStrategyTable immutable
* Refactor: move CassandraRules.reverseDirection into Direction
* Remove the insecure, unused `TrustAllSslSocketFactory` class (intrigus-lgtm)
* Remove multiple blank lines after package statements
* Remove multiple blank lines after import statements
* Cleanup code after errorprone upgrade: `IdentityHashMapUsage`, `JdkObsolete`
  &rarr; `JavaUtilDate`

#### Build and test suite
{: #build-1-27-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4613">CALCITE-4613</a>]
  OWASP dependency-check tasks fail due to missing resources
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4576">CALCITE-4576</a>]
  Release process should not overwrite LICENSE file
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4575">CALCITE-4575</a>]
  Remove Gradle wrapper from source distribution
* Remove `System.out.println` from `DiffRepository`
* `DiffRepository` should write a test's resource file only when it is modified
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4593">CALCITE-4593</a>]
  `DiffRepository` tests should fail if new XML resources are not in alphabetical
  order
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4587">CALCITE-4587</a>]
  Set `spark.driver.bindAddress` explicitly to avoid `BindException` thrown by
  Spark (Jiatao Tao)
* Add Matcher#matches to ForbiddenApis to avoid its accidental use
* Apply com.autonomousapps.dependency-analysis plugin only when
  -PenableDependencyAnalysis is provided on a command line
* Fuzz testing for SEARCH operator, and refactor RexSimplify
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4344">CALCITE-4344</a>]
  Run `Redis` tests using Docker containers
* Make sure FmppTask re-executes in case default_config.fmpp changes
* Use max-parallel=3 to reduce the usage of the shared GitHub Actions executors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4140">CALCITE-4140</a>]
  Use Wasabi S3 for remote build cache
* Use Sonatype OSSRH repository instead of JCenter in build plugins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4459">CALCITE-4459</a>]
  Verify the bytecode with Jandex by default
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4470">CALCITE-4470</a>]
  Add optional bytecode verification with Jandex
* Cancel stale workflows in GitHub Actions CI
* Add ErrorProne and the Checker Framework verifications to Travis CI
* Test case for [<a href="https://issues.apache.org/jira/browse/CALCITE-1382">CALCITE-1382</a>]
  `ClassCastException` in JDBC Adapter
* Require Java 1.8.0u202 or later for the build
* Make sure compileJava is re-executed in case of the minor javac version changes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4422">CALCITE-4422</a>]
  Add `MethodCanBeStatic` check via ErrorProne
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4199">CALCITE-4199</a>]
  Add CheckerFramework to GitHub Actions CI
* Add OpenJ9 1.8 CI job at GitHub Actions
* Add markdown to .gitattributes
* Set diff pattern for CSS files in .gitattributes
* Remove files that change often from Travis cache, remove broken files
  automatically
* Make buildSrc jars reproducible for better caching
* Refactor `SqlToRelTestBase` to allow custom `Context` in tests
* Exclude root project from javadoc aggregate tasks
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4301">CALCITE-4301</a>]
  Unit test `testCollectionsInnerValues()` for Cassandra adapter is wrong
  (Alessandro Solimando)
* Refactor `ResultSetEnumerable` to avoid nested lambdas
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4314">CALCITE-4314</a>]
  Enable ErrorProne checking and resolve identified problems

#### Dependency version upgrade
{: #dependency-1-27-0}

* Bump commons-codec from 1.12 to 1.13 (Jaromir Hamala)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4528">CALCITE-4528</a>]
  Upgrade Avatica version to 1.18.0
* Bump Gradle 6.8.1 -> 6.8.3
* Update dependency declarations: adjust api vs implementation, remove unused
  ones
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4506">CALCITE-4506</a>]
  Upgrade SQLLine to 1.11.0
* Bump checkerframework 3.9.1 -> 3.10.0, errorprone 2.4.0 -> 2.5.1
* Bump checkerframework 3.7 -> 3.9.1
* Bump Gradle 6.7 -> 6.8.1
* Bump AppVeyor image from 2017 to 2019 to test with newer Java: 1.8u162 ->
  1.8u221, 13 -> 15
* Bump de.thetaphi.forbiddenapis from 2.7 to 3.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4343">CALCITE-4343</a>]
  Bump Jedis from 2.9.0 to 3.3.0 (Tugdual Grall)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4339">CALCITE-4339</a>]
  Update Gradle: 6.6 -> 6.7
* Use jackson-bom to specify Jackson versions

#### Web site and documentation
{: #site-1-27-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4625">CALCITE-4625</a>]
  Update version in NOTICE, README, and howto.md
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4601">CALCITE-4601</a>]
  Invalid Javadoc URL in `SchemaFactory` of CSV adapter
* Update release instructions

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.26.0">1.26.0</a> / 2020-10-06
{: #v1-26-0}

This release comes about two months after [1.25.0](#v1-25-0). It includes more than 70 resolved
issues, comprising a lot of new features and bug-fixes. Among others, it is worth highlighting the following.

* [SEARCH operator and Sarg literal](https://issues.apache.org/jira/browse/CALCITE-4173)
* [PIVOT operator in SQL](https://issues.apache.org/jira/browse/CALCITE-3752)
* [Spatial index based on Hilbert space-filling curve](https://issues.apache.org/jira/browse/CALCITE-1861)
* [Provide utility to visualize RelNode](https://issues.apache.org/jira/browse/CALCITE-4197)
* [Support JDK 15 and Guava version 29.0-jre](https://issues.apache.org/jira/browse/CALCITE-4259)

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using JDK/OpenJDK versions 8 to 15;
Guava versions 19.0 to 29.0-jre;
other software versions as specified in gradle.properties.

#### Breaking Changes
{: #breaking-1-26-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2082">CALCITE-2082</a>]
  Do not store types or type factories inside operators

#### New features
{: #new-features-1-26-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4173">CALCITE-4173</a>]
Add internal `SEARCH` operator and `Sarg` literal that represents a set of values or ranges
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3752">CALCITE-3752</a>]
Add `PIVOT` operator to SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1861">CALCITE-1861</a>]
Spatial index, based on Hilbert space-filling curve
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3920">CALCITE-3920</a>]
Improve `ORDER BY` computation in Enumerable convention by exploiting `LIMIT` (Thomas Rebele)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4015">CALCITE-4015</a>]
Pass through parent collation request on subset or superset of join keys for `EnumerableMergeJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3782">CALCITE-3782</a>]
Bitwise functions `BIT_AND`, `BIT_OR` and `BIT_XOR` support binary and varbinary type (Hailong Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4197">CALCITE-4197</a>]
Provide utility to visualize `RelNode` plans (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4113">CALCITE-4113</a>]
Support `LEFT JOIN` in `EnumerableMergeJoin`

#### Bug fixes, API changes and minor enhancements
{: #fixes-1-26-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2833">CALCITE-2833</a>]
In JDBC adapter for Hive and BigQuery, implement `Values` by generating `SELECT` without `FROM` (Stuti Gupta)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4160">CALCITE-4160</a>]
Add configuration (`SqlToRelConverter.Config`) to retain `ORDER BY` in sub-query (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3399">CALCITE-3399</a>]
Field-pruning for set operators (except `UNION ALL`) changes query semantics (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4182">CALCITE-4182</a>]
Support materialized view recognition when query has constant filter for missing columns in `GROUP BY` list of materialized view (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4171">CALCITE-4171</a>]
Support named parameters for table window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4167">CALCITE-4167</a>]
Group by `COALESCE IN` throws `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4172">CALCITE-4172</a>]
Expand columnar identifiers before resolving (James Starr)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4180">CALCITE-4180</a>]
Support for Elasticsearch basic authentication (fageiguanbing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4241">CALCITE-4241</a>]
Some improvements to metadata query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4170">CALCITE-4170</a>]
Improve simplification of `<>` predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4159">CALCITE-4159</a>]
Simplify always-true expressions (such as `LIKE '%'`) to `TRUE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4192">CALCITE-4192</a>]
`RelMdColumnOrigins` gets the wrong index of group by columns after `RelNode` was optimized by `AggregateProjectMergeRule` rule (FangZheng Li)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4203">CALCITE-4203</a>]
`RelMdUniqueKeys` should not return empty when meeting `Intersect` and `Minus` if its input has unique keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4207">CALCITE-4207</a>]
Validation fails for positional aggregate with `CURRENT_DATE` in `CASE` expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4206">CALCITE-4206</a>]
`RelDecorrelator` outputs wrong plan for correlate sort with fetch limit
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4209">CALCITE-4209</a>]
In `RelBuilder`, add an option to not simplify `LIMIT 0` to an empty relation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4208">CALCITE-4208</a>]
Improve metadata row count for `Join`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4210">CALCITE-4210</a>]
Replaying subqueries in `ON` clauses (James Starr)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4214">CALCITE-4214</a>]
Make `RelDataType.getSqlTypeName` non-nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4217">CALCITE-4217</a>]
Unlock `RelCrossType#getFieldCount()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4220">CALCITE-4220</a>]
In `SqlToRelConverter`, use `RelBuilder` for creating `Aggregate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4226">CALCITE-4226</a>]
Add `Mappings#asListNonNull` as a null-safe alternative for `Mappings#asList`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4237">CALCITE-4237</a>]
`AssertionError` in `SqlTypeFactoryImpl.leastRestrictive` when running slow tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4254">CALCITE-4254</a>]
`ImmutableBeans` should make an immutable copy of property values of type `List`, `Set`, or `Map`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4249">CALCITE-4249</a>]
JDBC adapter cannot translate `NOT LIKE` in join condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4266">CALCITE-4266</a>]
JDBC adapter throws `UnsupportedOperationException` if query contains range predicate on columns from sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4176">CALCITE-4176</a>]
Key descriptor can be optional in `SESSION` table function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4279">CALCITE-4279</a>]
`SEARCH` operator cannot be pushed into Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4280">CALCITE-4280</a>]
Replace Guava's `Lists.transform` and `Iterables.transform` with `Util.transform`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4282">CALCITE-4282</a>]
Promote the window table functions window attribute data type with precision 3
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4287">CALCITE-4287</a>]
`AggregateJoinRemoveRule` and `ProjectJoinRemoveRule` are not fired if the last column of the join's left input is referenced (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4238">CALCITE-4238</a>]
Create a default parser configuration, to reduce redundant information in sub-parsers
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4289">CALCITE-4289</a>]
Wrong signature for `SqlTumbleTableFunction`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4295">CALCITE-4295</a>]
Composite of two checkers with `SqlOperandCountRange` throws `IllegalArgumentException` (Zhenghua Gao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4190">CALCITE-4190</a>]
`OR` simplification incorrectly loses term
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4195">CALCITE-4195</a>]
Cast between types with different collators must be evaluated as not monotonic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4200">CALCITE-4200</a>]
`ExceptionInInitializerError` when initializing DruidRules
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4201">CALCITE-4201</a>]
`AssertionError` when registering Druid rules due to conflict in description
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4221">CALCITE-4221</a>]
Update stale integration tests in Druid adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4239">CALCITE-4239</a>]
`RelMdUniqueKeys` returns wrong unique keys for `Aggregate` with grouping sets
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4271">CALCITE-4271</a>]
`RelBuilder.in` should allow duplicate values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4258">CALCITE-4258</a>]
`SqlToRelConverter`: `SELECT 1 IS DISTINCT FROM NULL` fails with `AssertionError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4246">CALCITE-4246</a>]
When parsing SQL in BigQuery dialect, allow unquoted table names to contain hyphens
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4230">CALCITE-4230</a>]
When parsing SQL in BigQuery dialect, split quoted table names that contain dots
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4247">CALCITE-4247</a>]
When parsing SQL in BigQuery dialect, character literals may be enclosed in single- or double-quotes, and use backslashes as escapes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4215">CALCITE-4215</a>]
Ensure `org.apache.calcite.schema.Statistic` uses `null` vs `emptyList` appropriately
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4227">CALCITE-4227</a>]
`ImmutableIntList#toArray(Integer[])` should support arguments larger than the collection itself
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4228">CALCITE-4228</a>]
`FlatLists.Flat6List#append` should not throw NPE if there are null elements in the list
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4229">CALCITE-4229</a>]
`Add Util.throwAsRuntime` and `Util.causeOrSelf` to simplify exception re-throwing
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4269">CALCITE-4269</a>]
Improvement on enumerable implementation for `HOP` and `SESSION`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4275">CALCITE-4275</a>]
`EnumerableMergeJoin#create` does not set `EnumerableConvention` in the trait set
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4283">CALCITE-4283</a>]
Do not force implement `SqlTableFunction` when creating table function scan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4261">CALCITE-4261</a>]
Join with three tables causes `IllegalArgumentException` in `EnumerableBatchNestedLoopJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4288">CALCITE-4288</a>]
Create `SqlTypeUtil#deriveType(SqlCallBinding)` to make type computation simpler
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4216">CALCITE-4216</a>]
Make `org.apache.calcite.rel.type.RelDataType#getFamily` non-nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4298">CALCITE-4298</a>]
Avoid disabling hostname verification on HTTPS connections
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4300">CALCITE-4300</a>]
`EnumerableBatchNestedLoopJoin` dynamic code generation can lead to variable name issues if two EBNLJ are nested
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4224">CALCITE-4224</a>]
Add a method for `RelNode` to output its relational expression string (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4248">CALCITE-4248</a>]
Deprecate `SqlParser.ConfigBuilder`
* Remove `ArrayList` allocation from `Mappings#bijection`, and add helpful message in case NPE is thrown
* Improve positions in SQL validator error messages
* Simplify `Pair.left(Iterable)` and `Pair.right(Iterable)` implementation
* Refactor `Pair` comparison to use `Comparator.nullsFirst` and `.naturalOrder`
* Obsolete `SqlToRelConverter.ConfigBuilder`, and refactor `SqlToRelConverterTest`
* Refactor `SqlParserTest`
* Minor refactoring of `DruidAdapterIT` and `DruidAdapter2IT`

#### Build and test suite
{: #build-1-26-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4278">CALCITE-4278</a>]
Add Druid adapter tests in GitHub CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4259">CALCITE-4259</a>]
Support JDK 15 and Guava version 29.0-jre
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4184">CALCITE-4184</a>]
Update Gradle: 6.3 -> 6.6
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4168">CALCITE-4168</a>]
Configure Gradle Local Build Cache
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4185">CALCITE-4185</a>]
Remove dependency between checkstyle and compilation tasks
* Add `MaxMetaspaceSize=512m` to avoid metaspace issues when building Calcite
* Make project buildable from folders that include special characters
* Use `merge=union` strategy to avoid false merge conflicts on `CalciteResource.properties`
* Add GC options to GitHub and Travis CI so they fail on low memory condition faster
* Update Checkstyle from 8.27 to 8.28 to support `package-info` files with imports
* Update `org.nosphere.apache.rat` plugin from 0.5.2 to 0.7.0, and print files with unapproved licenses to console

#### Web site and documentation
{: #site-1-26-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3841">CALCITE-3841</a>]
Change downloads page to use downloads.apache.org
* Fix documentation errors
* Site: Add Rui Wang as committer, Ruben Quesada Lopez as PMC

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.25.0">1.25.0</a> / 2020-08-22
{: #v1-25-0}

This release comes shortly after [1.24.0](#v1-24-0) and removes methods
which were deprecated in the previous version. It also introduces other breaking changes so
make sure to consult corresponding section. Notable improvements in this release are:

* [Interval Expressions](https://issues.apache.org/jira/browse/CALCITE-4134)
(e.g. `INTERVAL '1' HOUR`, `INTERVAL -'1:2' HOUR TO MINUTE`)
* [Character Literals as Aliases](https://issues.apache.org/jira/browse/CALCITE-4080)
* [Refactor How Planner Rules are Parameterized](https://issues.apache.org/jira/browse/CALCITE-3923)
* [Spacial Functions](https://issues.apache.org/jira/browse/CALCITE-2160)

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12, 13, 14 and OpenJDK 8, 9, 10, 11, 12, 13, 14;
Guava versions 19.0 to 28.2-jre; other software versions as specified in
gradle.properties.

#### Breaking Changes
{: #breaking-1-25-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2569">CALCITE-2569</a>]
UDFs that are table functions must implement `SqlTableFunction` and have `CURSOR` as their return type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3923">CALCITE-3923</a>]
Refactor how planner rules are parameterized
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4079">CALCITE-4079</a>]
Dialect constants in `SqlDialect` can cause class initialization deadlock
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4128">CALCITE-4128</a>]
Remove dependency of File adapter on Example CSV adapter

#### New features
{: #new-features-1-25-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2160">CALCITE-2160</a>]
Spatial: Add functions `ST_MakeGrid` and `ST_MakeGridPoints`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4134">CALCITE-4134</a>]
Interval expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4154">CALCITE-4154</a>]
Add a rule, `ProjectAggregateMergeRule`, to merge a `Project` onto an `Aggregate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4080">CALCITE-4080</a>]
Allow character literals as column aliases, if `SqlConformance.allowCharLiteralAlias()`

#### Bug fixes, API changes and minor enhancements
{: #fixes-1-25-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4139">CALCITE-4139</a>]
Prevent NPE in `ListTransientTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2854">CALCITE-2854</a>]
Codegen compile error when implementing unary minus function with data type `BigDecimal` (Qi Yu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3957">CALCITE-3957</a>]
`AggregateMergeRule` should merge `SUM0` into `COUNT` even if `GROUP BY` is empty
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4150">CALCITE-4150</a>]
JDBC adapter throws `UnsupportedOperationException` when generating SQL for untyped `NULL` literal (Anton Haidai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4118">CALCITE-4118</a>]
RexSimplify might remove `CAST` from RexNode incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4145">CALCITE-4145</a>]
Exception when query from UDF field with structured type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4081">CALCITE-4081</a>]
Round-tripping a DECIMAL literal throws validation error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4132">CALCITE-4132</a>]
Estimate the number of distinct values more accurately (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4102">CALCITE-4102</a>]
Some improvements to aggregate related operations (Liya Fan)

#### Build and test suite
{: #build-1-25-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4141">CALCITE-4141</a>]
Make checkstyle tasks relocatable to support Gradle build cache
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4137">CALCITE-4137</a>]
Checkstyle should ensure that every class has a Javadoc comment
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4156">CALCITE-4156</a>]
`ReflectiveRelMetadataProvider` constructor should throw an exception (instead of assertion) when called with an empty map
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4022">CALCITE-4022</a>]
Support unparse special syntax for `INSERT` (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4115">CALCITE-4115</a>]
Improve the prompt of using SQL keywords for sql parses (part2)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4129">CALCITE-4129</a>]
Support deep equality check for `RelNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4111">CALCITE-4111</a>]
Remove `VolcanoPlannerPhase` in Planner (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4114">CALCITE-4114</a>]
Remove method `CalciteAssert.forceDecorrelate` (Jiatao Tao)

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.24.0">1.24.0</a> / 2020-07-24
{: #v1-24-0}

This release comes about two months after 1.23.0. It includes more than 80 resolved
issues, comprising a lot of new features as well as performance improvements
and bug-fixes. Among others, it is worth highlighting the following.

* Support [top-down rule applying and upper bound space pruning](https://issues.apache.org/jira/browse/CALCITE-3916)
* Support [OFFSET](https://issues.apache.org/jira/browse/CALCITE-4000) parameter in `TUMBLE/HOP`
table functions
* A new [Presto dialect implementation](https://issues.apache.org/jira/browse/CALCITE-3724)
* [Hoist](https://issues.apache.org/jira/browse/CALCITE-4087), a utility to replace literals in a
SQL string with placeholders

In this release, quite a few instance variables are deprecated and will be
removed before 1.25, such as `EnumerableToBindableConverterRule.INSTANCE`,
`CassandraToEnumerableConverterRule.INSTANCE` and so on. Besides, some methods
in `RelNode` are changed from 'to removed before 2.0' to 'to be removed before 1.25',
including `isDistinct()`, `isKey(ImmutableBitSet)`, `getQuery()`, `getRows()`,
`getVariablesStopped()`, `computeSelfCost()`, `isValid(boolean)`, `getCollationList()`,
`getChildExps()`. All deprecated APIs are strongly recommended to be replaced by their
replacements as soon as possible(<a href="https://issues.apache.org/jira/browse/CALCITE-3896">CALCITE-3923</a>,
<a href="https://issues.apache.org/jira/browse/CALCITE-3896">CALCITE-4079</a>).

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12, 13, 14 and OpenJDK 8, 9, 10, 11, 12, 13, 14;
Guava versions 19.0 to 28.2-jre; other software versions as specified in
gradle.properties.

#### Breaking Changes
{: #breaking-1-24-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4032">CALCITE-4032</a>]
  Mark `CalcMergeRule` as `TransformationRule`. With this change, the `CalcMergeRule`
  won't match `PhysicalNode`(including `EnumerableCalc`) in `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4003">CALCITE-4003</a>]
  Disallow cross convention matching and `PhysicalNode` generation in `TransformationRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3786">CALCITE-3786</a>]
  Change `RelNode#recomputeDigest()` return type from `String` to `void`

#### New features
{: #new-features-1-24-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4000">CALCITE-4000</a>]
Support `OFFSET` parameter in `TUMBLE/HOP` table functions (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3916">CALCITE-3916</a>]
Support top-down rule applying and upper bound space pruning
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3941">CALCITE-3941</a>]
Add the default strict mode to the path in the Json functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3724">CALCITE-3724</a>]
Presto dialect implementation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3946">CALCITE-3946</a>]
Add parser support for `MULTISET/SET` and `VOLATILE` modifiers in `CREATE TABLE` statements (Drew Schmitt)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4089">CALCITE-4089</a>]
In Babel, allow `CAST(integer AS DATE)` even though it is illegal in Calcite SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4087">CALCITE-4087</a>]
`Hoist`, a utility to replace literals in a SQL string with placeholders

#### Bug fixes, API changes and minor enhancements
{: #fixes-1-24-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4073">CALCITE-4073</a>]
Add a new component `RexNormalize` for more effect rex nodes normalization
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3224">CALCITE-3224</a>]
New implementation of `RexNode-to-Expression` code generation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4056">CALCITE-4056</a>]
Remove `Digest` from `RelNode` and `RexCall`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4008">CALCITE-4008</a>]
Implement Code generation for `EnumerableSortedAggregate` (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3972">CALCITE-3972</a>]
Allow `RelBuilder` to create `RelNode` with convention (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4060">CALCITE-4060</a>]
Supports implicit type coercion for `NOT IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4127">CALCITE-4127</a>]
Remove final from `AbstractRelNode#getRelTypeName`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4124">CALCITE-4124</a>]
Stop invalidating metadata cache in `VolcanoRuleCall`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4123">CALCITE-4123</a>]
Make `EnumerableMergeJoin` constructor protected
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4085">CALCITE-4085</a>]
Improve return type nullability for `SqlDotOperator` & `SqlItemOperator` (Dawid Wysakowicz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3936">CALCITE-3936</a>]
JDBC adapter, when generating SQL, changes target of ambiguous `HAVING` clause with a `Project` on `Filter` on `Aggregate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4112">CALCITE-4112</a>]
Refine the usage of `CalciteConnectionConfig` in `DecorrelateProgram` & some minor code refactoring (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4116">CALCITE-4116</a>]
Remove unused code for tracking `RexNode`'s nullable state in codegen
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4105">CALCITE-4105</a>]
Replace `Pair` with `Flat2List` in `RelDigestWriter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4092">CALCITE-4092</a>]
`NPE` using `WITH` clause without a corresponding `SELECT FROM` (James Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4115">CALCITE-4115</a>]
Improve the prompt of using SQL keywords for sql parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4094">CALCITE-4094</a>]
Allow `SqlOperator` of `SqlKind#OTHER_FUNCTION` to define a `Strong.Policy`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3834">CALCITE-3834</a>]
Support `AntiJoin` in `EnumerableMergeJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4098">CALCITE-4098</a>]
Remove redundant code in `RelJson.toJson(RelDistribution)` (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4066">CALCITE-4066</a>]
`SqlTypeUtil#convertTypeToSpec` cover `Array/Multiset/Row` types (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4059">CALCITE-4059</a>]
`SqlTypeUtil#equalSansNullability` consider `Array/Map` type (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4026">CALCITE-4026</a>]
`CassandraFilter` has generated wrong condition expression for filter with non string literal (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4077">CALCITE-4077</a>]
Exception when joined with built-in table functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4097">CALCITE-4097</a>]
Avoid requesting unnecessary trait request when deriving traits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4033">CALCITE-4033</a>]
Does not produce parenthesized table expressions for `UNNEST` (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4049">CALCITE-4049</a>]
Improve the implementation of the shortest-path algorithm
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3929">CALCITE-3929</a>]
When deserialize UDAF aggregate call from json string, throws `NPE` (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4062">CALCITE-4062</a>]
Support deserialize UDF array type from json string (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4090">CALCITE-4090</a>]
When generating SQL for DB2, a complex `SELECT` above a sub-query generates a bad table alias (Steven Talbot)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4083">CALCITE-4083</a>]
`RelTraitSet` failed to canonize traits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4019">CALCITE-4019</a>]
Visit `SqlInsert` with `SqlShuttle` cause `NullPointerException` (Xu ZhaoHui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4063">CALCITE-4063</a>]
Unnest an array of single-item structs causes `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3907">CALCITE-3907</a>]
Use username and password parameters on delegation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3951">CALCITE-3951</a>]
Support different string comparison based on `SqlCollation`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4020">CALCITE-4020</a>]
Support `Calc` operator in `RelFieldTrimmer` (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4057">CALCITE-4057</a>]
Support trait propagation for `EnumerableBatchNestedLoopJoin` (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4016">CALCITE-4016</a>]
Support trait propagation for `EnumerableCalc`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4055">CALCITE-4055</a>]
`RelFieldTrimmer` loses hints
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3975">CALCITE-3975</a>]
Add options to `ProjectFilterTransposeRule` to push down project and filter expressions whole, not just field references
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4038">CALCITE-4038</a>]
Refactor `RexVisitor`, `RexBiVisitor`, `RelOptUtil.InputFinder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4053">CALCITE-4053</a>]
`RexSimplify` should not pass exprs containing non-const subExprs to `RexExecutor` (Shuo Cheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4018">CALCITE-4018</a>]
Support trait propagation for `EnumerableValues`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4049">CALCITE-4049</a>]
Reduce the time complexity of getting shortest distances
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4041">CALCITE-4041</a>]
Support trait propagation for `EnumerableCorrelate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4007">CALCITE-4007</a>]
`MergeJoin` collation check should not be limited to join key's order
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4012">CALCITE-4012</a>]
Support trait propagation for `EnumerableHashJoin` and `EnumerableNestedLoopJoin` (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4040">CALCITE-4040</a>]
An aggregate function that does not support roll up throws an exception when it is rolled up (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4030">CALCITE-4030</a>]
Reinstate assertion check for trait derivation in `OptimizeTask`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4042">CALCITE-4042</a>]
`JoinCommuteRule` must not match `SEMI` / `ANTI` join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4043">CALCITE-4043</a>]
Improve `IllegalArgumentException` message in `RelBuilder#field`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3991">CALCITE-3991</a>]
The required should always be provided in `RelSet.getOrCreateSubset()` (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3981">CALCITE-3981</a>]
`Volcano.register` should not return stale subset (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2997">CALCITE-2997</a>]
In `SqlToRelConverter` and `RelBuilder`, add option to avoid pushing down join condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4023">CALCITE-4023</a>]
Deprecate `ProjectSortTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4031">CALCITE-4031</a>]
Remove code to be removed before 1.24
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3993">CALCITE-3993</a>]
Add utility methods to `RelTrait`, `RelTraitSet` and `RelCollation`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4011">CALCITE-4011</a>]
Support trait propagation for `EnumerableProject` and `EnumerableFilter` (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4019">CALCITE-4019</a>]
Visit `SqlInsert` with `SqlShuttle` cause `NullPointerException` (Xu ZhaoHui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4004">CALCITE-4004</a>]
Show `RelOptRuleOperand` description in debugger to facilitate debugging
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4009">CALCITE-4009</a>]
Remove traitset remapping in `ProjectJoinTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3999">CALCITE-3999</a>]
Simplify `DialectPool` implementation using Guava cache
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3910">CALCITE-3910</a>]
Enhance `ProjectJoinTransposeRule` to support `SemiJoin` and `AntiJoin` (Liya Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3988">CALCITE-3988</a>]
Intersect in `RelMdRowCount` doesn't take into account `intersect all` (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3985">CALCITE-3985</a>]
Simplify grouped window function in parser (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4086">CALCITE-4086</a>]
Upgrade Avatica version to 1.17.0

#### Build and test suite
{: #build-1-24-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-4075">CALCITE-4075</a>]
Mock table 'EMPNULLABLES' should allow nulls in all non-pk columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4101">CALCITE-4101</a>]
Calcite PR CI often failed due to `elasticsearch:test`, disable the related tests first (Jiatao Tao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4061">CALCITE-4061</a>]
Build should fail if Calcite code uses deprecated APIs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-4104">CALCITE-4104</a>]
Add automatically link to GitHub PR and 'pull-request-available' label to issues
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3478">CALCITE-3478</a>]
Restructure tests for materialized views (Jin Xing)

#### Web site and documentation
{: #site-1-24-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3950">CALCITE-3950</a>]
Doc of `SqlGroupingFunction` contradicts its behavior
* Site: Remove '(for Calcite committers)' suffix from headers in section dedicated to committers
* Site: Add instructions for managing Calcite repos through GitHub
* Site: Add Tencent and TBDS logo in powered-by image


## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.23.0">1.23.0</a> / 2020-05-23
{: #v1-23-0}

This release comes two months after 1.22.0. It includes more than 100 resolved
issues, comprising a lot of new features as well as performance improvements
and bug-fixes. For some complex queries, the planning speed can be 50x or more
faster than previous versions with built-in default rule set. It is also worth
highlighting the following.

* `VolcanoPlanner` supports top down trait request and trait enforcement without
  abstract converter
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3896">CALCITE-3896</a>)
* Improve `VolcanoPlanner` performance by removing rule match and subset importance
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3753">CALCITE-3753</a>)
* Improve `VolcanoPlanner` performance when abstract converter is enabled
  (<a href="https://issues.apache.org/jira/browse/CALCITE-2970">CALCITE-2970</a>)
* Support ClickHouse dialect
  (<a href="https://issues.apache.org/jira/browse/CALCITE-2157">CALCITE-2157</a>)
* Support `SESSION` and `HOP` Table function
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3780">CALCITE-3780</a>,
  <a href="https://issues.apache.org/jira/browse/CALCITE-3737">CALCITE-3737</a>)

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12, 13, 14 and OpenJDK 8, 9, 10, 11, 12, 13, 14;
Guava versions 19.0 to 28.2-jre; other software versions as specified in
gradle.properties.

#### Breaking Changes
{: #breaking-1-23-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3877">CALCITE-3877</a>]
  In `RexWindow`, make fields `upperBound` and `lowerBound` not-nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3868">CALCITE-3868</a>]
  Remove redundant `ruleSet`(protected）and `ruleNames`(private) in `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3753">CALCITE-3753</a>]
  `VolcanoPlanner` flags `impatient` and `ambitious` are removed, alternatively
  use `checkCancel()` to achieve `impatient` mode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3997">CALCITE-3997</a>]
  In `VolcanoPlanner`, transformation rules won't match with Enumerable physical
  operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3825">CALCITE-3825</a>]
  Split `AbstractMaterializedViewRule` into multiple classes (addendum)

#### New features
{: #new-features-1-23-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3896">CALCITE-3896</a>]
  `VolcanoPlanner` supports top down trait request and trait enforcement without
  abstract converter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3780">CALCITE-3780</a>]
  Support `SESSION` Table function (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3737">CALCITE-3737</a>]
  Support `HOP` Table function (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3789">CALCITE-3789</a>]
  Support Presto style `unnest` with items alias (Will Yu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2157">CALCITE-2157</a>]
  Support ClickHouse dialect (Chris Baynes)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3833">CALCITE-3833</a>]
  Support `SemiJoin` in `EnumerableMergeJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3684">CALCITE-3684</a>]
  Support `CONCAT` for variable arguments (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3285">CALCITE-3285</a>]
  `EnumerableMergeJoin` support non-equi join conditions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3694">CALCITE-3694</a>]
  Implement `SINH` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3647">CALCITE-3647</a>]
  Support MySQL `COMPRESS` function (ritesh-kapoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3726">CALCITE-3726</a>]
  Allow declaring type objects (ritesh-kapoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3815">CALCITE-3815</a>]
  Support SQL standard aggregate functions: `EVERY`, `SOME`, `INTERSECTION`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3704">CALCITE-3704</a>]
  Implement `STRCMP` function

#### Bug fixes, API changes and minor enhancements
{: #fixes-1-23-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3984">CALCITE-3984</a>]
  Support `Exchange` operator in `RelFieldTrimmer` (Xu Zhaohui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3971">CALCITE-3971</a>]
  Support `Calc` in `RelMdColumnOrigins` (Xu ZhaoHui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3921">CALCITE-3921</a>]
  Support `TableModify` json serialization and deserialization (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3938">CALCITE-3938</a>]
  Support `LogicalCalc` in `RelShuttle` (dz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3880">CALCITE-3880</a>]
  Add `SortExchange` support to `RelFieldTrimmer` (Krisztian Kasa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3867">CALCITE-3867</a>]
  Support `RelDistribution` json serialization (Krisztian Kasa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3634">CALCITE-3634</a>]
  Add `IntersectOnCalcsToIntersectUnifyRule` for materialized view recognition
  (dz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3934">CALCITE-3934</a>]
  Allow type-coercion in `CONCAT` operator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3889">CALCITE-3889</a>]
  Add `apply(Mappings.Mapping)` to `RelTrait` and `RelTraitSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3838">CALCITE-3838</a>]
  Support `Calc` in `RelMdSize`, `RelMdSelectivity`, `RelMdMaxRowCount`,
  `RelMdMinRowCount`, `RelMdTableReferences`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3718">CALCITE-3718</a>]
  Support `Intersect` and `Minus` in `Bindables` (xzh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3997">CALCITE-3997</a>]
  Logical rules matched with physical operators but failed to handle traits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3979">CALCITE-3979</a>]
  Simplification might have removed CAST expression(s) incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3968">CALCITE-3968</a>]
  TPC-H queries take forever for planning
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3877">CALCITE-3877</a>]
  In `RexWindow`, make fields `upperBound` and `lowerBound` not-nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3969">CALCITE-3969</a>]
  Trait keys remapping may throw exception when some trait key is not mapped
  (Roman Kondakov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3982">CALCITE-3982</a>]
  Simplify `FilterMergeRule` to rely on `RelBuilder` instead of `RexProgram`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3983">CALCITE-3983</a>]
  Add utility methods to `RelTraitSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3980">CALCITE-3980</a>]
  Redis-adapter redis connection is not reused when `RedisTable` is created (Xu
  Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3961">CALCITE-3961</a>]
  `VolcanoPlanner.prunedNodes` info is lost when duplicate `RelNode` is discarded
  (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3866">CALCITE-3866</a>]
  "numeric field overflow" when running the generated SQL in Postgres (Wenhui
  Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3926">CALCITE-3926</a>]
  `CannotPlanException` when an empty LogicalValues requires a certain collation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3973">CALCITE-3973</a>]
  Hints should not unparse as enclosed in parentheses (Alex Baden)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3887">CALCITE-3887</a>]
  `Filter` and `Join` conditions may not need to retain nullability during
  simplifications
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3966">CALCITE-3966</a>]
  Trigger rules for existing `RelSubset` when it becomes delivered
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3928">CALCITE-3928</a>]
  Trim unused fields before materialized view matching (dz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3962">CALCITE-3962</a>]
  Make `JSON_VALUE` operands varadic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3827">CALCITE-3827</a>]
  Reduce the time complexity of finding in-edges of a vertex in the graph (Liya
  Fan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3878">CALCITE-3878</a>]
  Create `ArrayList` with initial capacity when size is known (Xu Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3949">CALCITE-3949</a>]
  `RelDistributions.of()` and `RelCollations.of()` should canonize trait instance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3954">CALCITE-3954</a>]
  Always compare types using equals
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3955">CALCITE-3955</a>]
  Remove the first operand of `RexCall` from `SqlWindowTableFunction`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3915">CALCITE-3915</a>]
  Add rule listener to report rule attempts and time at `DEBUG` log level
  (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3948">CALCITE-3948</a>]
  `RelSubset` matching is not properly handled in `VolcanoRuleCall` (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3758">CALCITE-3758</a>]
  `FilterTableScanRule` generate wrong mapping for filter condition when
  underlying is `BindableTableScan` (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3942">CALCITE-3942</a>]
  Move type-coercion configurations into `SqlValidator.Config`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3939">CALCITE-3939</a>]
  Change `UnionEliminatorRule` and `ProjectRemoveRule` to auto pruning
  `SubstitutionRule` (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3944">CALCITE-3944</a>]
  Move `dumpSets` and `dumpGraphviz` out of `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3927">CALCITE-3927</a>]
  `RelSubset` is not fired for rule when set gets merged (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3868">CALCITE-3868</a>]
  Remove redundant `ruleSet`(protected）and `ruleNames`(private) in VolcanoPlanner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3940">CALCITE-3940</a>]
  `Hint` item can not parse correctly if the name is right after token /*+
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3447">CALCITE-3447</a>]
  MutableScans with the same qualified name are not equivalent (Dai Min,Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3931">CALCITE-3931</a>]
  Add LOOKAHEAD(2) for methods defined in `createStatementParserMethods`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3790">CALCITE-3790</a>]
  Make the url() of Sources.of(file) available
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3894">CALCITE-3894</a>]
  SET operation between `DATE` and `TIMESTAMP` returns a wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3881">CALCITE-3881</a>]
  `SqlFunctions#addMonths` yields incorrect results in some corner case
  (Zhenghua Gao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3324">CALCITE-3324</a>]
  Set `updateCount` when creating `MetaResultSet` (Robert Yokota)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3733">CALCITE-3733</a>]
  In JDBC adapter, when generating SQL for MySQL, generate `TIMESTAMP` type as
  `DATETIME` for `CAST` (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3909">CALCITE-3909</a>]
  `RelMdMinRowCount` doesn't take into account `UNION` `DISTINCT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3576">CALCITE-3576</a>]
  Remove enumerable convention check in `FilterIntoJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2593">CALCITE-2593</a>]
  Plan error when transforming multiple collations to single collation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2010">CALCITE-2010</a>]
  Cannot plan query that is `UNION ALL` applied to `VALUES`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3865">CALCITE-3865</a>]
  `RelCollationTraitDef.canConvert` should always return true
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2970">CALCITE-2970</a>]
  Improve `VolcanoPlanner` performance when enabling abstract converter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3914">CALCITE-3914</a>]
  Improve `SubstitutionVisitor` to consider `RexCall` of type `PLUS` and `TIMES`
  for canonicalization (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3912">CALCITE-3912</a>]
  Incorrect mapping parsing when properties have same name as reserved keywords
  in ElasticSearch
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3900">CALCITE-3900</a>]
  Add `Config` for `SqlValidator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3908">CALCITE-3908</a>]
  `JoinCommuteRule` should update all input references in join condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3898">CALCITE-3898</a>]
  `RelOptPredicateList` may generate incorrect map of constant values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3835">CALCITE-3835</a>]
  Overloaded table functions fail with an assertion error if param types differ
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3851">CALCITE-3851</a>]
  Replace the node importance map with a set for pruned nodes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3872">CALCITE-3872</a>]
  Simplify expressions with unary minus
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3814">CALCITE-3814</a>]
  Support JDK 14 and guava 28.2-jre
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3876">CALCITE-3876</a>]
  `RelToSqlConverter` should not merge a `Project` that contains a window function
  that references a window function in input `Project`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3891">CALCITE-3891</a>]
  Remove use of Pair.zip in `RelTraitSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3885">CALCITE-3885</a>]
  Restore trace logging for rules queue and Volcano planner's internal state
  (Roman Kondakov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3886">CALCITE-3886</a>]
  Execute substitution rule according to the order they get matched
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3882">CALCITE-3882</a>]
  Remove duplicated code from `SqlTypeAssignmentRule` (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3846">CALCITE-3846</a>]
  `EnumerableMergeJoin`: wrong comparison of composite key with null values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3829">CALCITE-3829</a>]
  `MergeJoinEnumerator` should not use inputs enumerators until it is really
  required
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3840">CALCITE-3840</a>]
  Re-aliasing of `VALUES` that has column aliases produces wrong SQL in the JDBC
  adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3810">CALCITE-3810</a>]
  Render `ANTI` and `SEMI` join to `NOT EXISTS` and `EXISTS` in the JDBC adapter.
  Also add forgotten `IS_DISTINCT_FROM` translation support
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3852">CALCITE-3852</a>]
  `RexSimplify` doesn't simplify NOT EQUAL predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3862">CALCITE-3862</a>]
  Materialized view rewriting algorithm throws `IndexOutOfBoundsException`
  (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3856">CALCITE-3856</a>]
  Remove code to be removed before 1.23
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3855">CALCITE-3855</a>]
  Supports snapshot on table with virtual columns during sql-to-rel conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3853">CALCITE-3853</a>]
  Minor improvements in `SortJoinCopyRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3848">CALCITE-3848</a>]
  Rewriting for materialized view consisting of group by on join keys fails with
  `Mappings$NoElementException` (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3845">CALCITE-3845</a>]
  `CASE WHEN` expression with nullability `CAST` is considered as reduced wrongly in
  `ReduceExpressionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3847">CALCITE-3847</a>]
  Decorrelation for join with lateral table outputs wrong plan if the join
  condition contains correlation variables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3753">CALCITE-3753</a>]
  Boost `VolcanoPlanner` performance by removing rule match and subset importance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3823">CALCITE-3823</a>]
  Do not use `String.replaceAll`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3412">CALCITE-3412</a>]
  FLOOR(timestamp TO WEEK) gives wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3839">CALCITE-3839</a>]
  After calling `RelBuilder.aggregate`, cannot lookup field by name
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3819">CALCITE-3819</a>]
  Prune parent `RelNode` when merging child `RelSet` with parent `RelSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3809">CALCITE-3809</a>]
  `RexSimplify` simplifies nondeterministic function incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3828">CALCITE-3828</a>]
  MergeJoin throws NPE in case of null keys
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3820">CALCITE-3820</a>]
  `EnumerableDefaults#orderBy` should be lazily computed + support enumerator
  re-initialization
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3837">CALCITE-3837</a>]
  AntiJoin with empty right input can always be transformed as its left input
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3821">CALCITE-3821</a>]
  `RelOptUtil::containsMultisetOrWindowedAgg` doesn't really check multiset
  (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3825">CALCITE-3825</a>]
  Split `AbstractMaterializedViewRule` into multiple classes (addendum)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3824">CALCITE-3824</a>]
  `JoinProjectTransposeRule` should skip Projects containing windowing expression
  (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3734">CALCITE-3734</a>]
  MySQL JDBC rewrite is producing queries with CHAR with range beyond 255 (Vineet
  Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3817">CALCITE-3817</a>]
  `VolcanoPlanner` does not remove the entry in ruleNames when removing a rule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2592">CALCITE-2592</a>]
  `EnumerableMergeJoin` is never taken

#### Build and test suite
{: #build-1-23-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3965">CALCITE-3965</a>]
  Avoid `DiffRepository` lock contention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3924">CALCITE-3924</a>]
  Fix flakey test to handle `TIMESTAMP` and `TIMESTAMP(0)` correctly (neoReMinD)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3888">CALCITE-3888</a>]
  Switch avatica-server to be test dependency for core
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3660">CALCITE-3660</a>]
  Disable flaky test `PigRelBuilderStyleTest` since it fails too often for no reason
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3892">CALCITE-3892</a>]
  Make junit test classes and methods non-public where possible
* Update release-plugins: 1.65 -> 1.70
* Avoid failures in SourceTest when filesystem does not support unicode paths
* Add AvoidStarImport Checkstyle rule
* The release tag should be 'calcite-N.N' not 'vN.N'

#### Web site and documentation
{: #site-1-23-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3958">CALCITE-3958</a>]
  Revise documentation of gradle.properties in Cassandra/Piglet and
  `SubstitutionVisitor` (xzh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3726">CALCITE-3726</a>]
  Documentation for Declaring Objects For Types Defined In Schema (ritesh-kapoor)
* Site: Add Ant Financial logo in powered-by image (Wang Yanlin)
* Site: Change affiliation of Stamatis Zampetakis
* Site: Add Forward Xu, Jin Xing, Wang Yanlin, as committers
* Site: Add Vineet Garg as committer
* Site: Add Feng Zhu as committer

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.22.0">1.22.0</a> / 2020-03-05
{: #v1-22-0}

This release comes five months after 1.21.0. It includes more than 250
resolved issues, comprising a large number of new features as well as
general improvements and bug-fixes. Among others, it is worth
highlighting the following.

* Support
  <a href="https://issues.apache.org/jira/browse/CALCITE-482">SQL hints</a>
  for different kind of relational expressions
* A new
  <a href="https://issues.apache.org/jira/browse/CALCITE-3510">Redis adapter</a>
* Support Oracle
  <a href="https://issues.apache.org/jira/browse/CALCITE-3579">XML</a>
  <a href="https://issues.apache.org/jira/browse/CALCITE-3580">functions</a>
  and
  <a href="https://issues.apache.org/jira/browse/CALCITE-3684">MySQL</a>
  <a href="https://issues.apache.org/jira/browse/CALCITE-3695">math</a>
  <a href="https://issues.apache.org/jira/browse/CALCITE-3707">functions</a>

We have also fixed some important bugs:
* Merging `RelSet` sometimes gave
  [inconsistent state](https://issues.apache.org/jira/browse/CALCITE-2018),
* The `GROUP_ID` function gave
  [incorrect results](https://issues.apache.org/jira/browse/CALCITE-1824),
* Improve row count estimate for
  [Correlate](https://issues.apache.org/jira/browse/CALCITE-3711)
  relational expression,
* When applying the
  [MOD operation to DECIMAL values](https://issues.apache.org/jira/browse/CALCITE-3435)
  the inferred type was incorrrect.

Compatibility: This release is tested on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12, 13 and OpenJDK 8, 9, 10, 11, 12, 13;
Guava versions 19.0 to 27.1-jre; Apache Flink 1.10.0;
other software versions as specified in gradle.properties.

#### Breaking Changes

* Constructors for `Project`, `TableScan`, `Calc`, `Aggregate` and `Join` introduce new parameter named `hints` (<a href="https://issues.apache.org/jira/browse/CALCITE-482">CALCITE-482</a>)
* Logical `RelNode`'s `create` method need to pass in hints explicitly (<a href="https://issues.apache.org/jira/browse/CALCITE-3723">CALCITE-3723</a>)
* `Project` names will not represent in `RelNode` digest anymore (<a href="https://issues.apache.org/jira/browse/CALCITE-3713">CALCITE-3713</a>)
* `RexCall`s are default to be normalized in the `RelNode` digest (<a href="https://issues.apache.org/jira/browse/CALCITE-2450">CALCITE-2450</a>)
* `RelBuilder.aggregate` now would prune the unused fields from the input, thus the plan may change (<a href="https://issues.apache.org/jira/browse/CALCITE-3763">CALCITE-3763</a>)
* `RelBuilder.scan` and sql-to-rel conversion always invoke `RelOptTable.toRel` now, so there may be some plan changes for the `TableScan` node if your `RelOptTable.toRel` returns a physical rel before

#### New features
{: #new-features-1-22-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3771">CALCITE-3771</a>] `TRIM` Support for HIVE/SPARK Dialect (Dhirenda Gautam)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3707">CALCITE-3707</a>] Implement `COSH` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3695">CALCITE-3695</a>] Implement `TANH` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3640">CALCITE-3640</a>] Oracle `EXISTSNODE` Function Support (ritesh-kapoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3382">CALCITE-3382</a>] Support `TUMBLE` as Table Value Function (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3510">CALCITE-3510</a>] Implement Redis adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3684">CALCITE-3684</a>] Implement `CBRT` function (Qianjin Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3663">CALCITE-3663</a>] Support for `TRIM` function in BigQuery Dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3580">CALCITE-3580</a>] Oracle `EXTRACT(XML)` Function Support (ritesh-kapoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3579">CALCITE-3579</a>] Oracle `XMLTRANSFORM` Function Support (ritesh-kapoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3591">CALCITE-3591</a>] Add bit_xor aggregate operator (wangxlong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3552">CALCITE-3552</a>] Support MySQL `ExtractValue` function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3542">CALCITE-3542</a>] Implement `RepeatUnion` All=false
* [<a href="https://issues.apache.org/jira/browse/CALCITE-482">CALCITE-482</a>] Implement sql and planner hints
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3781">CALCITE-3781</a>] `HintStrategy` can specify excluded rules for planner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3730">CALCITE-3730</a>] Add hints to `RelBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3719">CALCITE-3719</a>] Add hint option checker to customize the option
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3631">CALCITE-3631</a>] Support SQL hints for `Calc`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3590">CALCITE-3590</a>] Support SQL hints for `Aggregate` (Shuo Cheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3584">CALCITE-3584</a>] Propagate hints when decorrelating a query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3736">CALCITE-3736</a>] Add an interface in `RelOptRuleCall` to customize the propagation of hints before registering into planner rule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3496">CALCITE-3496</a>] Hive dialect and MS SQL dialect support with cube and with rollup (dz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3465">CALCITE-3465</a>] Add support for missing Cassandra 3.x data types (Alessandro Solimando)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3442">CALCITE-3442</a>] In ElasticSearch adapter, set `stored_fields = _none_` to prohibit FetchPhase get involved (Yunfeng,Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3437">CALCITE-3437</a>] Support `MatchQuery` in ElasticSearch adapter (Shlok Srivastava)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3434">CALCITE-3434</a>] ElasticSearch schema with pathPrefix (Jeffery Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3405">CALCITE-3405</a>] Prune columns for `ProjectableFilterableTable` when `Project` is not simple mapping (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3349">CALCITE-3349</a>] Add `CREATE FUNCTION` and `DROP FUNCTION` ddl (Zhenqiu Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3323">CALCITE-3323</a>] Add mode to `SqlValidator` that treats statements as valid if they contain unknown functions (Ryan Fu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3302">CALCITE-3302</a>] Implement `CLASSIFIER` and `LAST` functions for `MATCH_RECOGNIZE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3112">CALCITE-3112</a>] Support `Window` in `RelToSqlConverter` (Wenhui Tang)

#### Bug fixes, API changes and minor enhancements
{: #fixes-1-22-0}

* Following CALCITE-3769: Add BindableTableScanRule into the default ruleset
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3826">CALCITE-3826</a>] `UPDATE` assigns wrong type to bind variables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3830">CALCITE-3830</a>] The ‘approximate’ field should be considered when computing the digest of `AggregateCall`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3807">CALCITE-3807</a>] checkForSatisfiedConverters() is unnecessary
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3803">CALCITE-3803</a>] Enhance `RexSimplify` to simplify 'a>1 or (a<3 and b)' to 'a>1 or b' if column a is not nullable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2707">CALCITE-2707</a>] Information about distinct aggregation is lost in `MATCH_RECOGNIZE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3801">CALCITE-3801</a>] Deprecate `SqlToRelConverter.Config#isConvertTableAccess`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3791">CALCITE-3791</a>] `HepPlanner` does not clear metadata cache for the ancestors of discarded node when a transformation happens
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3794">CALCITE-3794</a>] `RexSimplify` should return early if there is no pulled up predicate when simplifying using predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3798">CALCITE-3798</a>] Make `RelBuilder` view expander pluggable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3769">CALCITE-3769</a>] Deprecate `TableScanRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3774">CALCITE-3774</a>] In `RelBuilder` and `ProjectMergeRule`, prevent merges when it would increase expression complexity
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3763">CALCITE-3763</a>] `RelBuilder.aggregate` should prune unused fields from the input, if the input is a `Project`
* Add `RelBuilder.transform`, which allows you to clone a `RelBuilder` with slightly different Config
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3785">CALCITE-3785</a>] `HepPlanner.belongToDag()` doesn't have to use mapDigestToVertex (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3783">CALCITE-3783</a>] `PruneEmptyRules#JOIN_RIGHT_INSTANCE` wrong behavior for `JoinRelType.ANTI`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3773">CALCITE-3773</a>] Wrong parameter in `EnumerableMergeJoin::create` `method
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3768">CALCITE-3768</a>] `VolcanoPlanner.changeTraitsUsingConverters()` has parameter that's never used
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3766">CALCITE-3766</a>] Add a Builder to `RelHint`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3765">CALCITE-3765</a>] Returns early when there is an existing operand when assigning operands solve order
* Switch `RelBuilder.Config` to an interface, and deprecate `RelBuilder.ConfigBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3764">CALCITE-3764</a>] `AggregateCaseToFilterRule` handles `NULL` values incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1824">CALCITE-1824</a>] `GROUP_ID` returns wrong result (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3756">CALCITE-3756</a>] `RelSubset` should not match `operand(RelNode.class)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3738">CALCITE-3738</a>] Missing order by logical plan for `INSERT` statement
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3676">CALCITE-3676</a>] `VolcanoPlanner.dumpGraphviz` should handle exception gracefully (Qianjin Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3653">CALCITE-3653</a>] Support `TableModify` in `ToLogicalConverter` (dz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3668">CALCITE-3668</a>] `VolcanoPlanner` does not match all the `RelSubSet` in matchRecursive
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3744">CALCITE-3744</a>] Duplicate rule matches when `RelSet` gets merged
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3747">CALCITE-3747</a>] Constructing `BETWEEN` with `RelBuilder` throws class cast exception
* Add HSQLDB data sets (scott, foodmart and chinook) to SQLLine's path
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3735">CALCITE-3735</a>] In `ImmutableBeans`, allow interfaces to have default methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3736">CALCITE-3736</a>] Add an interface in `RelOptRuleCall` to customize the propagation of hints before registering into planner rule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3721">CALCITE-3721</a>] `Filter` of distinct aggregate call is lost after applying `AggregateExpandDistinctAggregatesRule` (Shuo Cheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3644">CALCITE-3644</a>] Add `ProjectSetOpTransposeRule` to normalize materialized view (xy2953396112)
* Add method `Pair.forEach(Iterable, Iterable, BiConsumer)`
* Really deprecate `RelBuilder.groupKey(ImmutableBitSet, ImmutableList<ImmutableBitSet>)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3729">CALCITE-3729</a>] Filters failed to be pushed down when it's identical to join condition (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3725">CALCITE-3725</a>] `RelMetadataTest` fails with NPE due to unsafe `RelMetadataQuery.instance` call (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3675">CALCITE-3675</a>] SQL to Rel conversion is broken for coalesce on nullable field (DonnyZone)
* Refine rules so they produce less no-op matches
* Refine logging dependencies: keep slf4j bridges in runtime classpath only
* Refine `RuleQueue#addMatch`: skip the match if it is not required for the phase
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3364">CALCITE-3364</a>] `ClassCastException` if group by is used on the result of scalar valued table function (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3722">CALCITE-3722</a>] Add `Hook#PLAN_BEFORE_IMPLEMENTATION` to capture the plan after optimization
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3713">CALCITE-3713</a>] Remove column names from `Project#digest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2450">CALCITE-2450</a>] Reorder `RexCall` predicates to a canonical form
validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3677">CALCITE-3677</a>] Add assertion to `EnumerableTableScan` constructor to validate if the table is suitable for enumerable scan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3715">CALCITE-3715</a>] Add an interface to pass the table hints to `RelOptTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3714">CALCITE-3714</a>] `BitString.createFromBytes` reverses order of the bits in each byte
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3712">CALCITE-3712</a>] Optimize lossless casts in `RexSimplify`: CAST(CAST(intExpr as BIGINT) as INT) => intExpr
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3587">CALCITE-3587</a>] `RexBuilder` may lose decimal fraction for creating literal with `DECIMAL` type (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3658">CALCITE-3658</a>] `TableModify` of `Update` contains correlated variable by mistake (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3711">CALCITE-3711</a>] `Correlate` should override `estimateRowCount`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3606">CALCITE-3606</a>] Derive target table column list by mistake when convert `TableModify` to Sql string (JinXing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3526">CALCITE-3526</a>] `SqlPrettyWriter` should have options to fold/chop long lines, print leading commas
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3328">CALCITE-3328</a>] Immutable beans, powered by reflection
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3672">CALCITE-3672</a>] Support implicit type coercion for insert and update
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3651">CALCITE-3651</a>] NPE when convert relational algebra that correlates `TableFunctionScan` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3666">CALCITE-3666</a>] Refine `RelMdColumnUniqueness` and `RelMdUniqueKeys` for `Calc`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3655">CALCITE-3655</a>] `SortJoinTransposeRule` must not push sort into `Project` that contains `OVER` expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3649">CALCITE-3649</a>] Hints should be propagated correctly in planner rules if original node is transformed to different kind
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3563">CALCITE-3563</a>] When resolving method call in calcite runtime, add type check and match mechanism for input arguments (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3621">CALCITE-3621</a>] Push down sort to DB, SQL of `Sort` rel contains explicit field name instead of * (Lei Jiang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3652">CALCITE-3652</a>] Add org.apiguardian:apiguardian-api to specify API status
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3632">CALCITE-3632</a>] Add IntersectToIntersectUnify Rule in SubstitutionVisitor (xy2953396112)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3643">CALCITE-3643</a>] Prevent matching `JoinCommuteRule` when both inputs are the same
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3630">CALCITE-3630</a>] Improve `ReduceExpressionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3607">CALCITE-3607</a>] Support `LogicalTableModify` in RelShuttle (xy2953396112)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3618">CALCITE-3618</a>] ProjectToWindowRule - correct isDependent checking (lxian2shell)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3635">CALCITE-3635</a>] Supports hint option as string or numeric literal
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3525">CALCITE-3525</a>] `RexSimplify`: eliminate redundant rex calls in OR
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3620">CALCITE-3620</a>] Remove implicit lateral operator for temporal table join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3387">CALCITE-3387</a>] Query with GROUP BY and JOIN ... USING wrongly fails with "Column DEPTNO is ambiguous" error
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3604">CALCITE-3604</a>] Fixing `SqlXmlFunctionsTest` locale (ritesh-kapoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3608">CALCITE-3608</a>] Promote `RelOptUtil.createCastRel` to not create new projection if the input rel is already a project
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3603">CALCITE-3603</a>] `SqlLateralOperator`'s unparse add additional keyword `LATERAL` when the inner operator is `SqlSnapshot`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3599">CALCITE-3599</a>] Override toString() of `RexRangeRef` to avoid null string
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3598">CALCITE-3598</a>] `EnumerableTableScan`: wrong `JavaRowFormat` for elementType String
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3575">CALCITE-3575</a>] IndexOutOfBoundsException when converting sql to rel
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3462">CALCITE-3462</a>] Add projectExcept method in `RelBuilder` for projecting out expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3535">CALCITE-3535</a>] `EnumerableJoinRule`: remove unnecessary `Filter` on top of `INNER` Join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3520">CALCITE-3520</a>] Type cast from primitive to box is not correct (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3481">CALCITE-3481</a>] Support convert `TableFunctionScan` to `SqlNode` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3565">CALCITE-3565</a>] Explicitly cast assignable operand types to decimal for udf (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3547">CALCITE-3547</a>] SqlValidatorException because Planner cannot find UDFs added to schema (Chenxiao Mao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3246">CALCITE-3246</a>] NullPointerException while deserializing udf operator (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3429">CALCITE-3429</a>] AssertionError for user-defined table function with map argument (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3560">CALCITE-3560</a>] Additional calcite.util.Source implementation for generic text source (eg. CharSource)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3550">CALCITE-3550</a>] Make `SqlTypeAssignmentRules` conversion mapping pluggable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3546">CALCITE-3546</a>] Improve `EnumerableDefaults` nested loop join
Provide a new implementation of nested loop join that, unlike the existing one, does not
require to build the complete result as a list before returning it. Instead, it iterates
through the outer and inner enumerables and returns the results step by step.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3281">CALCITE-3281</a>] Support mixed Primitive types for `BinaryExpression` evaluate method (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3561">CALCITE-3561</a>] Support using unnest in `Interpreter` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3566">CALCITE-3566</a>] `EnumerableIntersect` and `EnumerableMinus` convert to Logical (xzh_dz)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3567">CALCITE-3567</a>] Unnest support Map wrapped with `RecordType` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3569">CALCITE-3569</a>] IndexOutOfBoundsException when pushing simplified filter to view
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3536">CALCITE-3536</a>] NPE when executing plan with `Coalesce` due to wrong NullAs strategy (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3355">CALCITE-3355</a>] Deduce whether `CASE` and `COALESCE` may produce NULL values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3473">CALCITE-3473</a>] Getting unique result for table scan should contain key column(s) (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3544">CALCITE-3544</a>] `RexSimplify` does not exploit all known predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3353">CALCITE-3353</a>] `ProjectJoinTransposeRule` caused AssertionError when creating a new Join (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3539">CALCITE-3539</a>] `EnumerableDefaults#nestedLoopJoin` returns duplicates for JoinType.SEMI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3521">CALCITE-3521</a>] `CalciteSystemProperty` failed to load config file
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3512">CALCITE-3512</a>] Query fails when comparing Time/TimeStamp types (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3534">CALCITE-3534</a>] Support parse(unparse) alien system non-standard data type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3454">CALCITE-3454</a>] Support `Exchange`, `SetOp` and `TableModify` for builtin metadata query (xy2953396112)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3527">CALCITE-3527</a>] Enrich tests for SQL hints in `SqlHintsConverterTest` (Shuo Cheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3245">CALCITE-3245</a>] `CompileException` in Janino when a query contains a division between a `Double` and a `BigDecimal` (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3492">CALCITE-3492</a>] `RexUtil.simplifyOrs()` throws exception if terms has 1 RexNode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3519">CALCITE-3519</a>] Use List instead of `BitSet` to keep inheritPath in RelHint (Shuo Cheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3491">CALCITE-3491</a>] Remove unused method `VolcanoPlanner.completeConversion()` (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3498">CALCITE-3498</a>] Unnest operation's ordinality should be deterministic (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3494">CALCITE-3494</a>] Support decimal type aggregate in Interpreter (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3503">CALCITE-3503</a>] NPE at `VolcanoPlanner#isValid` when DEBUG is enabled (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3448">CALCITE-3448</a>] `AggregateOnCalcToAggUnifyRule` may ignore Project incorrectly (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3476">CALCITE-3476</a>] `ParameterScope` should override resolveColumn interface (Jark Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3474">CALCITE-3474</a>] NullPointerException in `SqlSimpleParser` toke.s.equals() (Xiucheng Qu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3469">CALCITE-3469</a>] Wrong rel used in `SubstitutionVisitor#rowTypesAreEquivalent` (Min Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3487">CALCITE-3487</a>] Should not hard code `RelMetadataQuery` class in VolcanoPlanner.isValid() (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3482">CALCITE-3482</a>] Equality of nested `ROW`s returns false for identical literal value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3479">CALCITE-3479</a>] Stack overflow error thrown when running join query (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3435">CALCITE-3435</a>] Enable decimal modulus operation to allow numeric with non-zero scale (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3456">CALCITE-3456</a>] AssertionError throws for aggregation with same digest `IN` subqueries in same scope
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3408">CALCITE-3408</a>] Add support for enumerable intersect/minus all (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3423">CALCITE-3423</a>] Support using `CAST` operation and `BOOLEAN` type value in table macro (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3458">CALCITE-3458</a>] Remove desc in `AbstractRelNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3400">CALCITE-3400</a>] Implement left/right/semi/anti/full join in interpreter (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3254">CALCITE-3254</a>] Exception while deserializing with interval type or with empty partition/order key for `RexOver` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3457">CALCITE-3457</a>] `RexSimplify` incorrectly simplifies `IS NOT NULL` operator with `ITEM` call
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3433">CALCITE-3433</a>] `EQUALS` operator between date/timestamp types returns false if the type is nullable (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3449">CALCITE-3449</a>] Sync the table name logic from `TableScan` into the `TableModify` (dy.Zhuang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3376">CALCITE-3376</a>] `VolcanoPlanner` CannotPlanException: best rel is null
even though there is an option with non-infinite cost Problem
solved via <a href="https://issues.apache.org/jira/browse/CALCITE-2018">CALCITE-2018</a>,
just add a unit test for this specific scenario
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3454">CALCITE-3454</a>] Support `Exchange` in `RelMdMaxRowCount`,`RelMdMinRowCount`,`RelMdRowCount` (xy2953396112)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2018">CALCITE-2018</a>] Queries failed with AssertionError: rel has lower cost than best cost of subset
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3446">CALCITE-3446</a>] Make `RelMetadataQuery` extensible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3390">CALCITE-3390</a>] Add `ITEM` expression to `SqlKind` and include it in the policy map for Strong (Aman Sinha)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3334">CALCITE-3334</a>] Refinement for Substitution-Based MV Matching (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3439">CALCITE-3439</a>] Support `Intersect` and `Minus` in `RelMdPredicates` (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3451">CALCITE-3451</a>] Support `TableModify` in `RelMdNodeTypes` (xy2953396113)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3444">CALCITE-3444</a>] Upgrade SQLLine to 1.9.0, and solve "Class path contains multiple SLF4J bindings" problem
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3436">CALCITE-3436</a>] In `CalciteConnectionConfigImpl`, add isSet and unset methods (Ryan Fu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3440">CALCITE-3440</a>] `RelToSqlConverter` does not properly alias ambiguous `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3441">CALCITE-3441</a>] Remove `SqlTypeExplicitPrecedenceList.COMPACT_NUMERIC_TYPES` because the NULL delimiters are useless
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3428">CALCITE-3428</a>] Refine `RelMdColumnUniqueness` for `Filter` by considering constant columns (Jin Xing)
* Add `RelBuilder.fields(ImmutableBitSet)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3424">CALCITE-3424</a>] AssertionError thrown for user-defined table function with array argument (Igor Guzenko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3414">CALCITE-3414</a>] In calcite-core, use RexToLixTranslator.convert for type conversion code generation uniformly (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3416">CALCITE-3416</a>] SQL Dialects DEFAULTs should be more extensible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3393">CALCITE-3393</a>] `RelStructuredTypeFlattener`: improve support for functions with struct input (Igor Guzenko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3318">CALCITE-3318</a>] Preserving `CAST` of `STRING` operand in binary comparison for BigQuery (soma-mondal)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2792">CALCITE-2792</a>] Stackoverflow while evaluating filter with large number of OR conditions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3407">CALCITE-3407</a>] Implement `MINUS` and `INTERSECT` in interpreter (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3420">CALCITE-3420</a>] `NullPointerException` throws for implicit type coercion of nested `SET` operations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3403">CALCITE-3403</a>] `RelMetadataQuery` reuse (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3411">CALCITE-3411</a>] Incorrect code generated for BigDecimal ConstantExpression (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3410">CALCITE-3410</a>] Simplify `RelOptRulesTest` and `HepPlannerTest` by making test methods fluent
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3404">CALCITE-3404</a>] In `AggregateExpandDistinctAggregatesRule`, treat all the agg expressions as distinct
if they have the same arguments
and the non-distinct expressions distinct constraints can be ignored
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3382">CALCITE-3382</a>] Hard-wire the `TUMBLE` grouping function into SQL parser (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3396">CALCITE-3396</a>] Materialized view matches unexpectedly for `UNION` with different 'all' property (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3379">CALCITE-3379</a>] Support expand `STRING` column expression of table during sql-to-rel conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3397">CALCITE-3397</a>] AssertionError for interpretering multiset value (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3383">CALCITE-3383</a>] Plural time units
* Re-format and re-organize config.fmpp files that customize the SQL parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3392">CALCITE-3392</a>] Column expression in DDL should be validated before converting to RexNode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3330">CALCITE-3330</a>] Use breadth first approach for propagating cost improvements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3386">CALCITE-3386</a>] CyclicMetadataException singleton instance causes confusion when debugging (Zuozhi Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3389">CALCITE-3389</a>] Test may fail if HashSet iterates in different order (contextshuffling)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3361">CALCITE-3361</a>] Add 'lenientOperatorLookup' connection property
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3347">CALCITE-3347</a>] IndexOutOfBoundsException in `FixNullabilityShuttle` when using `FilterIntoJoinRule` (Wang Yanlin, Shuming Li)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3374">CALCITE-3374</a>] Error format check result for explain plan as json (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3363">CALCITE-3363</a>] `JoinUnionTransposeRule.RIGHT_UNION` should not match `SEMI`/`ANTI` Join (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3369">CALCITE-3369</a>] In `LatticeSuggester`, recommend lattices based on `UNION` queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3365">CALCITE-3365</a>] Don't require use of `JdbcSchema` in `QuerySqlStatisticProvider` (Lindsey Meyer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3239">CALCITE-3239</a>] `Calc#accept(RexShuttle shuttle)` does not update rowType. (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3288">CALCITE-3288</a>] In `ConstantExpression` support `SET` literals (xy2953396112)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1178">CALCITE-1178</a>] Allow `SqlBetweenOperator` to compare `DATE` and `TIMESTAMP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3348">CALCITE-3348</a>] AssertionError while determining distribution of Calc (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3287">CALCITE-3287</a>] `Union` in `RelMdRowCount.java` doesn't take into account 'union all' (Hong Shen)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3357">CALCITE-3357</a>] `Trivial` null checking in `RelSet#addAbstractConverters` (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3286">CALCITE-3286</a>] In `LatticeSuggester`, allow join conditions that use expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3360">CALCITE-3360</a>] `SqlValidator` throws NPE for unregistered function without implicit type coercion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3316">CALCITE-3316</a>] Exception while deserializing `LogicalCorrelate` from json string (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3317">CALCITE-3317</a>] Add a public constructor for `LogicalCalc` with RelInput type parameter (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3319">CALCITE-3319</a>] AssertionError when reducing decimals (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3331">CALCITE-3331</a>] Support implicit type cast for operators that use single operand family checker

##### Adapters
{: #adapters-1-22-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3751">CALCITE-3751</a>] JDBC adapter generates SQL with wrong aliases in `GROUP BY` ... `ORDER BY` query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3593">CALCITE-3593</a>] JDBC adapter generates incorrect `HAVING` clause for BigQuery (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3466">CALCITE-3466</a>] JDBC adapter incorrectly drops `GROUP BY` clause of sub-query (Wang Weidong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3154">CALCITE-3154</a>] `RelToSqlConverter` generates `NULLS LAST` and `NULLS FIRST` wrongly
when using `MysqlSqlDialect` to convert `RexOver` to sql (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2672">CALCITE-2672</a>] Qualifying the common column should not be allowed in Oracle dialect and SQL standard
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3568">CALCITE-3568</a>] BigQuery, Hive, Spark SQL dialects do not support nested aggregates (Divyanshu Srivastava)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3381">CALCITE-3381</a>] In JDBC adapter, when using BigQuery dialect, converts SQL types to BigQuery types correctly(Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3381">CALCITE-3381</a>] Unparse to correct BigQuery integral syntax: `INTERVAL` int64 time_unit.
Range time unit is not supported yet by BigQuery (amaliujia)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3486">CALCITE-3486</a>] In JDBC adapter, when generating `ROW `value expression,
generates the `ROW` keyword only if the dialect allows it (quxiucheng)
* Use proper ClassLoader in SparkHandlerImpl
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3381">CALCITE-3381</a>] When using BigQuery dialect, Rel2SQL converter converts SQL types to BigQuery types (part2) (Rui Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3475">CALCITE-3475</a>] JDBC adapter generates invalid SQL for `UNION ALL` on BigQuery (Steven Talbot)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3370">CALCITE-3370</a>] In JDBC adapter for Microsoft SQL Server, emulate `NULLS FIRST` using `CASE` expression (Justin Swett)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3344">CALCITE-3344</a>] In JDBC adapter, generate `SELECT TOP(n)` for MSSQL 2008 and earlier, and for `Sybase` ASE
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3300">CALCITE-3300</a>] In JDBC adapter, when generating SQL for count star, generates the star argument of the call (Wang Weidong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3247">CALCITE-3247</a>] In JDBC adapter, when generating SQL for Hive, transform `SUBSTRING` function to correct format (Jacky Woo)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3282">CALCITE-3282</a>] In JDBC adapter, when generating SQL for Hive, generate `INTEGER` type as `INT` (huangfeng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3335">CALCITE-3335</a>] In ElasticSearch adapter, introduce configuration parameter "hosts" which deprecates previous "coordinates" (Shikha Somani)

#### Build and test suite
{: #build-1-22-0}

* Stop building zip archives when building using gradle
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2442">CALCITE-2442</a>] Remove .toDelete cassandra temp folder on Windows after tests
* Update Gradle test output formatting
* Color test results in Gradle output
* In JDBC adapter tests that check generated SQL, extract SQL from string literals in generated Java
* Refactor MaterializationTest to use a fluent API
* Allow `CREATE TABLE ... AS SELECT ...` in Quidem tests
* Increase test coverage for regular CI jobs: move @Tag(slow) annotations to test methods
* Use concurrent test execution by default
* Add gradle task 'aggregateJavadocIncludingTests' that builds javadoc for both main and test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3654">CALCITE-3654</a>] Use single Elasticsearch instance for all elasticsearch tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3637">CALCITE-3637</a>] Update linq4j tests upgrade from junit4 to junit5 (Qianjin Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3623">CALCITE-3623</a>] Replace Spotless with Autostyle
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3622">CALCITE-3622</a>] Update geode tests upgrade from junit4 to junit5 (Qianjin Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3601">CALCITE-3601</a>] Update elasticsearch tests upgrade from junit4 to junit5 (Qianjin Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3625">CALCITE-3625</a>] Update mongo tests upgrade from junit4 to junit5 (Qianjin Xu)
* Move PGP signing to com.github.vlsi.stage-vote-release Gradle plugin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3595">CALCITE-3595</a>] Test infrastructure overwrites reference log with wrong results (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3559">CALCITE-3559</a>] Drop `HydromaticFileSetCheck`, upgrade Checkstyle 7.8.2 &rarr; 8.27
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3540">CALCITE-3540</a>] FoodmartTest produces many warnings due to incorrect use of CalciteAssert.pooled()
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3548">CALCITE-3548</a>] unlock ./gradlew :ubenchmark:jmh to run benchmarks
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3327">CALCITE-3327</a>] Simplify `SqlValidatorTest` and `SqlParserTest` by making test methods fluent
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2905">CALCITE-2905</a>] Migrate build scripts to Gradle
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2457">CALCITE-2457</a>] JUnit 4 &rarr; 5: trivial renames
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2457">CALCITE-2457</a>] Configure build to automatically replace common JUnit4 classes with JUnit5
* Build script: instantiate sqllineClasspath only when buildSqllineClasspath is used
* GitHub Actions: actions/checkout@master &rarr; v1.1.0 to avoid unexpected failures
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3141">CALCITE-3141</a>] Slow tests are not run in continuous integration
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3140">CALCITE-3140</a>] Multiple failures when executing slow tests
* Reduce FoodmartQuery heap consumption by ignoring rows/columns as they are never used in tests
* Add './gradlew style' task to apply code format and report violations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2905">CALCITE-2905</a>] Migrate build scripts to Gradle
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2905">CALCITE-2905</a>] Add hydromatic-resource as plain source file
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3457">CALCITE-3457</a>] Ignore fuzzer tests due to known unsolved issue
* Improve folder detection logic in DocumentationTest
* Ignore `TpcdsLatticeSuggesterTest` because it does not work
* Use `Class#getResource` in FileReaderTest instead of hard-coding file name
* Simplify `RexProgramTest#reproducerFor3457` test
* Add shrinker for `RexProgramFuzzy` so the results are simpler to reason about
* Refactor `SqlPrettyWriterTest`, using a fluent API for invoking tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3362">CALCITE-3362</a>] Add some tests for empty Lattice (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3421">CALCITE-3421</a>] Reuse `RelMetadataQuery` in test suites

#### Dependency version upgrade
{: #dependency-1-22-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3818">CALCITE-3818</a>] Upgrade Avatica version to 1.16.0
* Update Gradle: 6.1 &rarr; 6.1.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3742">CALCITE-3742</a>] Update Gradle: 6.0.1 &rarr; 6.1
* Bump spark-core_2.10 from 2.2.0 to 2.2.2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3516">CALCITE-3516</a>] Bump net.java.dev.jna:jna to 5.5.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2457">CALCITE-2457</a>] Druid: JUnit4 &rarr; JUnit5
* Bump geode-core from 1.9.2 to 1.10.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3502">CALCITE-3502</a>] Upgrade Geode dependency 1.6.0 &rarr; 1.9.2
* Bump jackson-databind from 2.9.9.3 to 2.9.10.1

#### Web site and documentation
{: #site-1-22-0}

* Site: Update IntelliJ instructions with suggested and problematic versions
* Site: Switch PMC Chair to Stamatis Zampetakis
* Site: Add two links with useful information about Gradle (Rui Wang)
* Site: Update homepage of Stamatis Zampetakis
* Site: Move "Fast federated SQL with Apache Calcite" in talks section and add video link
* Site: Add Haisheng Yuan as PMC
* Site: Append '(FirstName LastName)' to commit message example in contributing section
* Site: Add Danny Chan as PMC
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3445">CALCITE-3445</a>] In web site, automatically redirect http to https
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3391">CALCITE-3391</a>] Insecure pages warning on Chrome
* Site: Update upcoming talks section for ApacheCon Europe 2019
* Site: Change GitHub avatar links to https

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.21.0">1.21.0</a> / 2019-09-11
{: #v1-21-0}

This release comes two months after 1.20.0. It includes more than 100 resolved
issues, comprising a large number of new features as well as general improvements
and bug-fixes.

It is worth highlighting that Calcite now:
* supports implicit type coercion in various contexts
  (<a href="https://issues.apache.org/jira/browse/CALCITE-2302">CALCITE-2302</a>);
* allows transformations of Pig Latin scripts into algebraic plans
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3122">CALCITE-3122</a>);
* provides an implementation for the main features of `MATCH_RECOGNIZE` in the
  `Enumerable` convention
  (<a href="https://issues.apache.org/jira/browse/CALCITE-1935">CALCITE-1935</a>);
* supports correlated `ANY`/`SOME`/`ALL` sub-queries
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3031">CALCITE-3031</a>);
* introduces anonymous types based on `ROW`, `ARRAY`, and nested collection
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3233">CALCITE-3233</a>,
  <a href="https://issues.apache.org/jira/browse/CALCITE-3231">CALCITE-3231</a>,
  <a href="https://issues.apache.org/jira/browse/CALCITE-3250">CALCITE-3250</a>);
* brings new join algorithms for the `Enumerable` convention
  (<a href="https://issues.apache.org/jira/browse/CALCITE-2979">CALCITE-2979</a>,
  <a href="https://issues.apache.org/jira/browse/CALCITE-2973">CALCITE-2973</a>,
  <a href="https://issues.apache.org/jira/browse/CALCITE-3284">CALCITE-3284</a>).

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12, 13 and OpenJDK 8, 9, 10, 11, 12, 13;
Guava versions 19.0 to 27.1-jre;
Apache Druid version 0.14.0-incubating;
other software versions as specified in `pom.xml`.

#### Breaking Changes
{: #breaking-1-21-0}

* Core parser config.fmpp#dataTypeParserMethods should return `SqlTypeNameSpec`
  instead of `SqlIdentifier`.
* The description of converter rules has slightly changed
  (<a href="https://issues.apache.org/jira/browse/CALCITE-3115">CALCITE-3115</a>).
  In some rare cases this may lead to a `Rule description ... is not valid`
  exception. The exception can easily disappear by changing the name of the
  `Convention` which causes the problem.

#### New features
{: #new-features-1-21-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2973">CALCITE-2973</a>]
  [<a href="https://issues.apache.org/jira/browse/CALCITE-3284">CALCITE-3284</a>]
  Allow joins (hash, semi, anti) that have equi conditions to be executed using a
  hash join algorithm (Lai Zhou)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2302">CALCITE-2302</a>]
  Implicit type cast support
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3122">CALCITE-3122</a>]
  Convert Pig Latin scripts into Calcite relational algebra and Calcite SQL
  (Khai Tran)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2979">CALCITE-2979</a>]
  Add a block-based nested loop join algorithm (Khawla Mouhoubi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3263">CALCITE-3263</a>]
  Add `MD5`, `SHA1` SQL functions (Shuming Li)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3204">CALCITE-3204</a>]
  Implement `jps` command for OS adapter (Qianjin Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3260">CALCITE-3260</a>]
  Add Expressions.evaluate(Node), a public API for evaluating linq4j expressions
  (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3280">CALCITE-3280</a>]
  Add `REGEXP_REPLACE` function in Oracle, MySQL libraries (Shuming Li)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3111">CALCITE-3111</a>]
  Add `RelBuilder.correlate` method, and allow custom implementations of
  `Correlate` in `RelDecorrelator` (Juhwan Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3252">CALCITE-3252</a>]
  Add `CONVERT_TIMEZONE`, `TO_DATE` and `TO_TIMESTAMP` non-standard SQL functions
  (Lindsey Meyer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3235">CALCITE-3235</a>]
  Add `CONCAT` function for Redshift (Ryan Fu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3250">CALCITE-3250</a>]
  Support nested collection type for `SqlDataTypeSpec`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1935">CALCITE-1935</a>]
  Implement `MATCH_RECOGNIZE` (Julian Feinauer, Zhiqiang-He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2843">CALCITE-2843</a>]
  Support Postgres cast operator (`::`) (Muhammad Gelbana)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3233">CALCITE-3233</a>]
  Support `ROW` type for `SqlDataTypeSpec`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3231">CALCITE-3231</a>]
  Support `ARRAY` type for `SqlDataTypeSpec`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2624">CALCITE-2624</a>]
  Add a rule to copy a sort below a join operator (Khawla Mouhoubi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3031">CALCITE-3031</a>]
  Support for correlated `ANY`/`SOME`/`ALL` sub-query (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2510">CALCITE-2510</a>]
  Implement `CHR` function (Sergey Tsvetkov, Chunwei Lei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3176">CALCITE-3176</a>]
  File adapter for parsing JSON files
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3144">CALCITE-3144</a>]
  Add rule, `AggregateCaseToFilterRule`, that converts `SUM(CASE WHEN b THEN x
  END)` to `SUM(x) FILTER (WHERE b)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2995">CALCITE-2995</a>]
  Implement `DAYNAME`，`MONTHNAME` functions; add `locale` connection property
  (xuqianjin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2460">CALCITE-2460</a>]
  [CALCITE-2459] Add `TO_BASE64`, `FROM_BASE64` SQL functions (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3063">CALCITE-3063</a>]
  Parse and process Postgres posix regular expressions

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-21-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3321">CALCITE-3321</a>]
  Set casing rules for BigQuery SQL dialect (Lindsey Meyer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3115">CALCITE-3115</a>]
  Cannot add `JdbcRule` instances that have different `JdbcConvention` to same
  `VolcanoPlanner`'s `RuleSet` (Wenhui Tang, Igor Guzenko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3309">CALCITE-3309</a>]
  Refactor `generatePredicate` method from `EnumerableNestedLoopJoin`,
  `EnumerableHashJoin`, and `EnumerableBatchNestedLoopJoin` into a single location
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3310">CALCITE-3310</a>]
  Approximate and exact aggregate calls are recognized as the same during
  SQL-to-RelNode conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3292">CALCITE-3292</a>]
  SqlToRelConverter#substituteSubQuery fails with NullPointerException when
  converting `SqlUpdate` (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3297">CALCITE-3297</a>]
  `PigToSqlAggregateRule` should be applied on multi-set projection to produce an
  optimal plan (Igor Guzenko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3295">CALCITE-3295</a>]
  Add aggregate call name in serialized json string for `RelNode` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3296">CALCITE-3296</a>]
  Decorrelator shouldn't give empty value when fetch and offset values are null
  in `Sort` rel (Juhwan Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3283">CALCITE-3283</a>]
  `RelSubset` does not contain its best `RelNode` (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3210">CALCITE-3210</a>]
  JDBC adapter should generate `CAST(NULL AS type)` rather than `NULL`
  conditionally (Wang Weidong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3220">CALCITE-3220</a>]
  JDBC adapter now transforms `TRIM` to `TRIM`, `LTRIM` or `RTRIM` when target
  is Hive (Jacky Woo)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3228">CALCITE-3228</a>]
  Error while applying rule `ProjectScanRule`: interpreter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3223">CALCITE-3223</a>]
  Materialized view fails to match when there is non-`RexInputRef` in the
  projects (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3257">CALCITE-3257</a>]
  `RelMetadataQuery` cache is not invalidated when log trace is enabled
  (Xiening Dai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3138">CALCITE-3138</a>]
  `RelStructuredTypeFlattener` doesn't restructure `ROW` type fields (Igor Guzenko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3251">CALCITE-3251</a>]
  `BinaryExpression` evaluate method support full numeric types in `Primitive`
  (xy2953396112)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3259">CALCITE-3259</a>]
  Align 'Property' in the serialized XML string of `RelXmlWriter` (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3167">CALCITE-3167</a>]
  Make `equals` and `hashCode` methods final in `AbstractRelNode`, and remove
  overriding methods in `EnumerableTableScan` (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3089">CALCITE-3089</a>]
  Deprecate `EquiJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3267">CALCITE-3267</a>]
  Remove method `SqlDataTypeSpec#deriveType(RelDataTypefactory)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3214">CALCITE-3214</a>]
  Add `UnionToUnionRule` for materialization matching (refine rule name) (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3214">CALCITE-3214</a>]
  Add `UnionToUnionRule` for materialization matching (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3249">CALCITE-3249</a>]
  `Substitution#getRexShuttle does not consider RexLiteral (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3229">CALCITE-3229</a>]
  `UnsupportedOperationException` for `UPDATE` with `IN` query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3236">CALCITE-3236</a>]
  Handle issues found in static code analysis (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3238">CALCITE-3238</a>]
  Support Time Zone suffix of DateTime types for `SqlDataTypeSpec`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3159">CALCITE-3159</a>]
  Remove `DISTINCT` flag from calls to `MIN`, `MAX`, `BIT_OR`, `BIT_AND`
  aggregate functions (xuqianjin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3237">CALCITE-3237</a>]
  `IndexOutOfBoundsException` when generating deeply nested Java code from linq4j
  (Sahith Nallapareddy)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3234">CALCITE-3234</a>]
  For boolean properties, empty string should mean "true"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3226">CALCITE-3226</a>]
  `RelBuilder` doesn't keep the alias when `scan` from an expanded view (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3198">CALCITE-3198</a>]
  Enhance `RexSimplify` to handle `(x <> a or x <> b)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3101">CALCITE-3101</a>]
  Don't push non-equi join conditions into `Project` below `Join`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3227">CALCITE-3227</a>]
  `IndexOutOfBoundsException` when checking candidate parent match's input
  ordinal in `VolcanoRuleCall`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3177">CALCITE-3177</a>]
  Ensure correct deserialization of relational algebra
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3218">CALCITE-3218</a>]
  Syntax error while parsing `DATEADD` function (which is valid on Redshift)
  (Lindsey Meyer)
* Deprecate `RexBuilder.constantNull()`, because it produces untyped `NULL`
  literals that make planning difficult
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3191">CALCITE-3191</a>]
  In JDBC adapter for MySQL, implement `Values` by generating `SELECT` without
  `FROM`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3147">CALCITE-3147</a>]
  In JDBC adapter, accommodate the idiosyncrasies of how BigQuery (standard SQL)
  quotes character literals and identifiers
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3131">CALCITE-3131</a>]
  In `LatticeSuggester`, record whether columns are used as "dimensions" or
  "measures"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3175">CALCITE-3175</a>]
  `AssertionError` while serializing to JSON a `RexLiteral` with `Enum` type
  (Wang Yanlin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3225">CALCITE-3225</a>]
  `JoinToMultiJoinRule` should not match semi- or anti-LogicalJoin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3215">CALCITE-3215</a>]
  Simplification may have not fully simplified IS `NOT NULL` expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3192">CALCITE-3192</a>]
  Simplification may weaken OR conditions containing inequalities
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3211">CALCITE-3211</a>]
  List of `MutableRel` may fail to be identified by `SubstitutionVisitor` during
  matching (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3207">CALCITE-3207</a>]
  Fail to convert `Join` with `LIKE` condition to SQL statement (wojustme)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2496">CALCITE-2496</a>]
  Return 0 in case of `EXTRACT(MILLI/MICRO/NANOSECOND FROM date)`
  (Sergey Nuyanzin, Chunwei Lei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3109">CALCITE-3109</a>]
  Improvements on algebraic operators to express recursive queries (`RepeatUnion`
  and `TableSpool`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3209">CALCITE-3209</a>]
  When calling `MutableMultiRel.setInput`, exception thrown (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3195">CALCITE-3195</a>]
  Handle a UDF that throws checked exceptions in the Enumerable code generator
  (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3118">CALCITE-3118</a>]
  `VolcanoRuleCall` should look at `RelSubset` rather than `RelSet` when checking
  child ordinal of a parent operand (Botong Huang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3201">CALCITE-3201</a>]
  `SqlValidator` throws exception for SQL insert target table with virtual columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3182">CALCITE-3182</a>]
  Trim unused fields for plan of materialized-view before matching (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3174">CALCITE-3174</a>]
  `IS NOT DISTINCT FROM` condition pushed from `Filter` to `Join` is not
  collapsed (Bohdan Kazydub)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3166">CALCITE-3166</a>]
  Make `RelBuilder` configurable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3113">CALCITE-3113</a>]
  Equivalent `MutableAggregate`s with different row types should match with each
  other (Jin Xing)
* <a href="https://issues.apache.org/jira/browse/CALCITE-3187">CALCITE-3187</a>:
  Make decimal type inference overridable (Praveen Kumar)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3145">CALCITE-3145</a>]
  `RelBuilder.aggregate` throws `IndexOutOfBoundsException` if `groupKey` is
  non-empty and there are duplicate aggregate functions
* Change type of `SqlStdOperatorTable.GROUPING` field to public class
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3196">CALCITE-3196</a>]
  In `Frameworks`, add `interface BasePrepareAction` (a functional interface) and
  deprecate `abstract class PrepareAction`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3183">CALCITE-3183</a>]
  During field trimming, `Filter` is copied with wrong traitSet (Juhwan Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3189">CALCITE-3189</a>]
  Multiple fixes for Oracle SQL dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3165">CALCITE-3165</a>]
  `Project#accept`(`RexShuttle` shuttle) does not update rowType
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3188">CALCITE-3188</a>]
  `IndexOutOfBoundsException` in `ProjectFilterTransposeRule` when executing
  `SELECT COUNT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3160">CALCITE-3160</a>]
  Failed to materialize when the aggregate function uses group key (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3170">CALCITE-3170</a>]
  ANTI join on conditions push down generates wrong plan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3169">CALCITE-3169</a>]
  decorrelateRel method should return when meeting `SEMI`/`ANTI` join in
  `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3171">CALCITE-3171</a>]
  `SemiJoin` on conditions push down throws `IndexOutOfBoundsException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3172">CALCITE-3172</a>]
  `RelBuilder#empty` does not keep aliases
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3121">CALCITE-3121</a>]
  `VolcanoPlanner` hangs due to sub-query with dynamic star
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3152">CALCITE-3152</a>]
  Unify throws in SQL parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3125">CALCITE-3125</a>]
  Remove completely `class CorrelateJoinType`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3133">CALCITE-3133</a>]
  Remove completely `class SemiJoinType`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3126">CALCITE-3126</a>]
  Remove deprecated `SemiJoin` usage completely
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3146">CALCITE-3146</a>]
  Support the detection of nested aggregations for `JdbcAggregate` in
  `SqlImplementor` (Wenhui Tang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3155">CALCITE-3155</a>]
  Empty `LogicalValues` can not be converted to `UNION ALL` without operands which
  can not be unparsed (Musbah EL FIL)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3151">CALCITE-3151</a>]
  RexCall's Monotonicity is not considered in determining a Calc's collation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2801">CALCITE-2801</a>]
  Check input type in `AggregateUnionAggregateRule` when remove the bottom
  `Aggregate` (Hequn Cheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3149">CALCITE-3149</a>]
  `RelDataType` CACHE in `RelDataTypeFactoryImpl` can't be garbage collected
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3060">CALCITE-3060</a>]
  `MutableProject` should be generated based on INVERSE_SURJECTION mapping
  (DonnyZone)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3148">CALCITE-3148</a>]
  Validator throws `IndexOutOfBoundsException` for `SqlInsert` when source and
  sink have non-equal number of fields

#### Build and test suite
{: #build-1-21-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3322">CALCITE-3322</a>]
  Remove duplicate test case in `RelMetadataTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3314">CALCITE-3314</a>]
  CVSS dependency-check-maven fails for calcite-pig, calcite-piglet,
  calcite-spark
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3315">CALCITE-3315</a>]
  Multiple failures in Druid IT tests due to implicit casts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3307">CALCITE-3307</a>]
  `PigRelExTest`, `PigRelOpTest` and `PigScriptTest` fail on Windows
* In `SqlFunctionsTest`, replace `assertEquals` and `assertNull` with `assertThat`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3258">CALCITE-3258</a>]
  Upgrade jackson-databind from 2.9.9 to 2.9.9.3, and kafka-clients from 2.0.0
  to 2.1.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3222">CALCITE-3222</a>]
  Fix code style issues introduced by [CALCITE-3031] (Vineet Garg)
* More compiler fixes, and cosmetic changes
* Fix compiler warnings
* Update stale tests in DruidAdapter
* Following
  [<a href="https://issues.apache.org/jira/browse/CALCITE-2804">CALCITE-2804</a>],
  fix incorrect expected Druid query in test case
  `DruidAdapterIT#testCastToTimestamp` (Justin Szeluga)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3153">CALCITE-3153</a>]
  Improve testing in `TpcdsTest` using `assertEqual` instead of printing results
* Fix javadoc error
* Fix compilation warnings after Mongo java driver upgrade
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3179">CALCITE-3179</a>]
  Bump Jackson from 2.9.8 to 2.9.9 (Fokko Driesprong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3157">CALCITE-3157</a>]
  Mongo java driver upgrade: 3.5.0 &rarr; 3.10.2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3156">CALCITE-3156</a>]
  Mongo adapter. Replace fongo with Mongo Java Server for tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3168">CALCITE-3168</a>]
  Add test for invalid literal of SQL parser

#### Web site and documentation
{: #site-1-21-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-3303">CALCITE-3303</a>]
  Release Calcite 1.21.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3311">CALCITE-3311</a>]
  Add doc to site for implicit type coercion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3262">CALCITE-3262</a>]
  Refine doc of `SubstitutionVisitor` (Jin Xing)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2835">CALCITE-2835</a>]
  Markdown errors on the Geode adapter page
* Site: Update Apache links on homepage to HTTPS
* Update favicon for new logo
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3136">CALCITE-3136</a>]
  Fix the default rule description of `ConverterRule` (TANG Wen-hui)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-3184">CALCITE-3184</a>]
  Add the new logo to the website
* Update example announcement
* Add committer names to 1.20.0 release notes
* Add 1.20.0 release date
* Add 1.20.0 release announcement

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.20.0">1.20.0</a> / 2019-06-24
{: #v1-20-0}

This release comes three months after 1.19.0. It includes a large number of bug  fixes,
and additional SQL functions. There is now also explicit support for anti-joins.
Several new operators have been added to the algebra to allow support for recursive queries.
An adapter has also been added for [Apache Kafka](https://kafka.apache.org/).

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12, 13 and OpenJDK 8, 9, 10, 11, 12, 13;
Guava versions 19.0 to 27.1-jre;
Apache Druid version 0.14.0-incubating;
other software versions as specified in `pom.xml`.


#### Breaking Changes
{: #breaking-1-20-0}

* Make `EnumerableMergeJoin` extend `Join` instead of `EquiJoin`
* `Correlate` use `JoinRelType` instead of `SemiJoinType`
* Rename `EnumerableThetaJoin` to `EnumerableNestedLoopJoin`
* Rename `EnumerableJoin` to `EnumerableHashJoin`
* Remove `SemiJoinFactory` from `RelBuilder`, method `semiJoin` now returns a `LogicalJoin`
  with join type `JoinRelType.SEMI` instead of a `SemiJoin`
* Rules: `SemiJoinFilterTransposeRule`, `SemiJoinJoinTransposeRule`, `SemiJoinProjectTransposeRule`
  and `SemiJoinRemoveRule` match `LogicalJoin` with join type `SEMI` instead of `SemiJoin`.
* `SemiJoin`, `EnumerableSemiJoin`, `SemiJoinType` and `CorrelateJoinType`, and methods that use them,
  are deprecated for quick removal in 1.21
* The Elasticsearch adapter no longer supports [Elasticsearch types](
    https://www.elastic.co/guide/en/elasticsearch/reference/7.0/removal-of-types.html).
  Calcite table names will reflect index names in Elasticsearch (as opposed to types).
  We recommend use of Elasticsearch 6.2 (or later) with Calcite.

#### New features
{: #new-features-1-20-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-2822'>CALCITE-2822</a>] Allow `MultiJoin` rules with any project/filter (Siddharth Teotia)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2968'>CALCITE-2968</a>] New `AntiJoin` relational expression
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2721'>CALCITE-2721</a>] Support parsing record-type [DOT] member-functions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3005'>CALCITE-3005</a>] Implement string functions: `LEFT`, `RIGHT` (xuqianjin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2812'>CALCITE-2812</a>] Add algebraic operators to allow expressing recursive queries
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2913'>CALCITE-2913</a>] Adapter for Apache Kafka (Mingmin Xu)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3084'>CALCITE-3084</a>] Implement JDBC string functions: `ASCII`, `REPEAT`, `SPACE`, `SOUNDEX`, `DIFFERENC` (pingle wang)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2985'>CALCITE-2985</a>] Implement `JSON_STORAGE_SIZE` function (xuqianjin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2601'>CALCITE-2601</a>] Add `REVERSE` function (pingle wang)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2712'>CALCITE-2712</a>] Add rule to remove null-generating side of a Join
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2965'>CALCITE-2965</a>] Implement string functions: `REPEAT`, `SPACE`, `SOUNDEX`, `DIFFERENCE`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2975'>CALCITE-2975</a>] Implement `JSON_REMOVE` function (xuqianjin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2933'>CALCITE-2933</a>] Add timestamp extract for casts from timestamp type to other types
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3011'>CALCITE-3011</a>] Support left and right outer joins with `AggregateJoinTransposeRule` (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2427'>CALCITE-2427</a>] Allow sub-queries in DML statements (Pressenna Sockalingasamy)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2914'>CALCITE-2914</a>] Add a new statistic provider, to improve how `LatticeSuggester` deduces foreign keys
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2754'>CALCITE-2754</a>] Implement `LISTAGG` function (Sergey Nuyanzin, Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1172'>CALCITE-1172</a>] Add rule to flatten two Aggregate operators into one
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2892'>CALCITE-2892</a>] Add the `JSON_KEYS` function (xuqianjin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-883'>CALCITE-883</a>] Support `RESPECT NULLS`, `IGNORE NULLS` option for `LEAD`, `LAG`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` functions (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2920'>CALCITE-2920</a>] In `RelBuilder`, add `antiJoin` method (Ruben Quesada Lopez)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1515'>CALCITE-1515</a>] In `RelBuilder`, add `functionScan` method to create `TableFunctionScan` (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2658'>CALCITE-2658</a>] Add `ExchangeRemoveConstantKeysRule` that removes constant keys from `Exchange` or `SortExchange` (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2729'>CALCITE-2729</a>] Introducing `WindowReduceExpressionsRule` (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2808'>CALCITE-2808</a>] Add the `JSON_LENGTH` function (xuqianjin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-589'>CALCITE-589</a>] Extend `unifyAggregates` method to work with Grouping Sets
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2908'>CALCITE-2908</a>] Implement SQL `LAST_DAY` function (Chunwei Lei)

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-20-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-3119'>CALCITE-3119</a>] Deprecate Linq4j `CorrelateJoinType` (in favor of `JoinType`)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3087'>CALCITE-3087</a>] `AggregateOnProjectToAggregateUnifyRule` ignores Project incorrectly when its Mapping breaks ordering (DonnyZone)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2744'>CALCITE-2744</a>] Remove usage of deprecated API in `MockSqlOperatorTable`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3123'>CALCITE-3123</a>] In `RelBuilder`, eliminate duplicate aggregate calls
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3116'>CALCITE-3116</a>] Upgrade to Avatica 1.15
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2744'>CALCITE-2744</a>] `RelDecorrelator` use wrong output map for `LogicalAggregate` decorrelate (godfreyhe and Danny Chan)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2804'>CALCITE-2804</a>] Fix casting to timestamps in Druid
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3107'>CALCITE-3107</a>] Upgrade commons-dbcp2 from 2.5.0 to 2.6.0 (Fokko Driesprong)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3106'>CALCITE-3106</a>] Upgrade commons-pool2 from 2.6.0 to 2.6.2 (Fokko Driesprong)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2944'>CALCITE-2944</a>] Deprecate Aggregate indicator and remove fields where possible
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3098'>CALCITE-3098</a>] Upgrade SQLLine to 1.8.0
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2742'>CALCITE-2742</a>] Read values of `USER` and `SYSTEM_USER` variables from `DataContext` (Siddharth Teotia, Jacques Nadeau)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3082'>CALCITE-3082</a>] Fix NPE in `SqlUtil#getSelectListItem`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3093'>CALCITE-3093</a>] Remove JDBC connection calls from `PlannerImpl`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3095'>CALCITE-3095</a>] Add several system properties to control enabling/disabling of rules and traits
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2696'>CALCITE-2696</a>] Improve design of join-like relational expressions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3097'>CALCITE-3097</a>] GROUPING SETS breaks on sets of size > 1 due to precedence issues (Steven Talbot)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3022'>CALCITE-3022</a>] Babel: Various SQL parsing issues
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3047'>CALCITE-3047</a>] In JDBC adapter, expose multiple schemas of the back-end database
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3048'>CALCITE-3048</a>] Improve how JDBC adapter deduces current schema on Redshift
* Javadoc typos (Wenhui Tang, Muhammad Gelbana)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3096'>CALCITE-3096</a>] In `RelBuilder`, make alias method idempotent
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3055'>CALCITE-3055</a>] Use pair of `relNode`'s `rowType` and digest as unique key for cache in `RelOptPlanner` (KazydubB)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3077'>CALCITE-3077</a>] Rewrite `CUBE`&`ROLLUP` queries in `SparkSqlDialect` (DonnyZone)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3090'>CALCITE-3090</a>] Remove Central configuration
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2807'>CALCITE-2807</a>] Fix `IS NOT DISTINCT FROM` expression identification in `RelOptUtil#pushDownJoinConditions`()
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3050'>CALCITE-3050</a>] Integrate `SqlDialect` and `SqlParser.Config`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3023'>CALCITE-3023</a>] Upgrade elastic search to 7.x (Takako Shimamoto)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3067'>CALCITE-3067</a>] Splunk adapter cannot parse right session keys from Splunk 7.2 (Shawn Chen)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3076'>CALCITE-3076</a>] `AggregateJoinTransposeRule` throws error for unique under aggregate keys when generating merged calls
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3068'>CALCITE-3068</a>] `testSubprogram()` does not test whether subprogram gets re-executed
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3072'>CALCITE-3072</a>] Generate right SQL for `FLOOR&SUBSTRING` functions in `SparkSqlDialect` (DonnyZone)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3074'>CALCITE-3074</a>] Move MySQL's JSON operators to `SqlLibraryOperators`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3062'>CALCITE-3062</a>] Do not populate `provenanceMap` if not debug
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2282'>CALCITE-2282</a>] Remove sql operator table from parser
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3052'>CALCITE-3052</a>] Error while applying rule `MaterializedViewAggregateRule`(Project-Aggregate): `ArrayIndexOutOfBoundsException`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3066'>CALCITE-3066</a>] `RelToSqlConverter` may incorrectly throw an `AssertionError` for some decimal literals
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3028'>CALCITE-3028</a>] Support FULL OUTER JOIN with `AggregateJoinTransposeRule` (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3017'>CALCITE-3017</a>] Improve null handling of `JsonValueExpressionOperator`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2936'>CALCITE-2936</a>] Simplify EXISTS or NOT EXISTS sub-query that has "GROUP BY ()"
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2803'>CALCITE-2803</a>] `ProjectTransposeJoinRule` messes INDF expressions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3061'>CALCITE-3061</a>] Query with WITH clause fails when alias is the same as the table with rolled up column
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3017'>CALCITE-3017</a>] Re-organize how we represent built-in operators that are not in the standard operator table
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3056'>CALCITE-3056</a>] Elasticsearch adapter. Invalid result with cast function on raw queries
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3046'>CALCITE-3046</a>] `CompileException` when inserting casted value of composited user defined type into table
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3054'>CALCITE-3054</a>] Elasticsearch adapter. Avoid scripting for simple projections
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3039'>CALCITE-3039</a>] In Interpreter, min() incorrectly returns maximum double value (dijkspicy)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3049'>CALCITE-3049</a>] When simplifying "IS NULL" and "IS NOT NULL", simplify the operand first
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3003'>CALCITE-3003</a>] `AssertionError` when GROUP BY nested field (Will Yu)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3012'>CALCITE-3012</a>] Column uniqueness metadata provider may return wrong result for `FULL OUTER JOIN` operator (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3045'>CALCITE-3045</a>] `NullPointerException` when casting null literal to composite user defined type
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3030'>CALCITE-3030</a>] `SqlParseException` when using component identifier for setting in merge statements (Danny Chan)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3029'>CALCITE-3029</a>] Java-oriented field type is wrongly forced to be NOT NULL after being converted to SQL-oriented
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2292'>CALCITE-2292</a>] Query result is wrong when table is implemented with `FilterableTable` and the sql has multiple where conditions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2998'>CALCITE-2998</a>] `RexCopier` should support all rex types (Chunwei Lei, Alexander Shilov)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2982'>CALCITE-2982</a>] `SqlItemOperator` should throw understandable exception message for incorrect operand type (pengzhiwei)
* Revert "[<a href='https://issues.apache.org/jira/browse/CALCITE-3021'>CALCITE-3021</a>] `ArrayEqualityComparer` should use `Arrays#deepEquals`/`deepHashCode` instead of `Arrays#equals`/`hashCode` (Ruben Quesada Lopez)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3021'>CALCITE-3021</a>] `ArrayEqualityComparer` should use `Arrays#deepEquals`/`deepHashCode` instead of `Arrays#equals`/`hashCode`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2453'>CALCITE-2453</a>] Parse list of SQL statements separated with a semicolon (Chunwei Lei, charbel yazbeck)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3004'>CALCITE-3004</a>] `RexOver` is incorrectly pushed down in `ProjectSetOpTransposeRule` and `ProjectCorrelateTransposeRule` (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3001'>CALCITE-3001</a>] Upgrade to Apache Druid 0.14.0-incubating
* Following [<a href='https://issues.apache.org/jira/browse/CALCITE-3010'>CALCITE-3010</a>], remove redundant non-reserved keyword definitions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2993'>CALCITE-2993</a>] `ParseException` may be thrown for legal SQL queries due to incorrect "LOOKAHEAD(1)" hints
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3010'>CALCITE-3010</a>] In SQL parser, move `JsonValueExpression` into Expression
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3009'>CALCITE-3009</a>] `DiffRepository` should ensure that XML resource file does not contain duplicate test names
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2986'>CALCITE-2986</a>] Wrong results with `= ANY` sub-query (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2962'>CALCITE-2962</a>] `RelStructuredTypeFlattener` generates wrong types for nested column when `flattenProjection` (Will Yu)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3007'>CALCITE-3007</a>] Type mismatch for `ANY` sub-query in project (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2865'>CALCITE-2865</a>] `FilterProjectTransposeRule` generates wrong `traitSet` when `copyFilter`/`Project` is true (Ruben Quesada Lopez)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2343'>CALCITE-2343</a>] `PushProjector` with OVER expression causes infinite loop (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2994'>CALCITE-2994</a>] Least restrictive type among structs does not consider nullability
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2991'>CALCITE-2991</a>] `getMaxRowCount` should return 1 for an Aggregate with constant keys (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1338'>CALCITE-1338</a>] `JoinProjectTransposeRule` should not pull a literal up through the null-generating side of a join (Chunwei Lei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2977'>CALCITE-2977</a>] Exception is not thrown when there are ambiguous field in select list
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2739'>CALCITE-2739</a>] NPE is thrown if the DEFINE statement contains IN in `MATCH_RECOGNIZE`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-896'>CALCITE-896</a>] Remove Aggregate if grouping columns are unique and all functions are splittable
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2456'>CALCITE-2456</a>] `VolcanoRuleCall` doesn't match unordered child operand when the operand is not the first operand. `PruneEmptyRules` `UNION` and `MINUS` with empty inputs cause infinite cycle. (Zuozhi Wang)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2847'>CALCITE-2847</a>] Optimize global LOOKAHEAD for SQL parsers
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2976'>CALCITE-2976</a>] Improve materialized view rewriting coverage with disjunctive predicates
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2954'>CALCITE-2954</a>] `SubQueryJoinRemoveRule` and `SubQueryProjectRemoveRule` passing on empty set instead of set of correlation id (Vineet Garg)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2930'>CALCITE-2930</a>] `IllegalStateException` when `FilterCorrelateRule` matches a SEMI or ANTI Correlate (Ruben Quesada Lopez)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2004'>CALCITE-2004</a>] Push join predicate down into inner relation for lateral join
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2820'>CALCITE-2820</a>] Avoid reducing certain aggregate functions when it is not necessary (Siddharth Teotia)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2928'>CALCITE-2928</a>] When resolving user-defined functions (UDFs), use the case-sensitivity of the current connection (Danny Chan)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2900'>CALCITE-2900</a>] `RelStructuredTypeFlattener` generates wrong types on nested columns (Will Yu)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2941'>CALCITE-2941</a>] `EnumerableLimitRule` on Sort with no collation creates `EnumerableLimit` with wrong `traitSet` and `cluster` (Ruben Quesada Lopez)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2909'>CALCITE-2909</a>] Optimize Enumerable `SemiJoin` with lazy computation of `innerLookup` (Ruben Quesada Lopez)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2903'>CALCITE-2903</a>] Exception thrown when decorrelating query with `TEMPORAL TABLE`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2958'>CALCITE-2958</a>] Upgrade SQLLine to 1.7.0
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2796'>CALCITE-2796</a>] JDBC adapter fix for `ROLLUP` on MySQL 5
* In `RelFieldCollation`, add a `withX` copy method
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2953'>CALCITE-2953</a>] `LatticeTest.testTileAlgorithm2` and `LatticeTest.testTileAlgorithm3` fail intermittently
* [<a href='https://issues.apache.org/jira/browse/CALCITE-574'>CALCITE-574</a>] Remove `org.apache.calcite.util.Bug.CALCITE_461_FIXED`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2951'>CALCITE-2951</a>] Support decorrelating a sub-query that has aggregate with grouping sets (Haisheng Yuan)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2946'>CALCITE-2946</a>] `RelBuilder` wrongly skips creation of Aggregate that prunes columns if input produces one row at most
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2942'>CALCITE-2943</a>] Materialized view rewriting logic calls `getApplicableMaterializations` each time the rule is triggered
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2942'>CALCITE-2942</a>] Materialized view rewriting logic instantiates `RelMetadataQuery` each time the rule is triggered

#### Build and test suite
{: #build-1-20-0}

* Fix test exception caused by slightly different error message from regex in JDK 13
* Following [<a href='https://issues.apache.org/jira/browse/CALCITE-2812'>CALCITE-2812</a>] Disable parallel execution of parameterized test to avoid hanging
* [<a href='https://issues.apache.org/jira/browse/CALCITE-35'>CALCITE-35</a>] More test cases to guard against providing a broken fix for parenthesized join (Muhammad Gelbana)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3034'>CALCITE-3034</a>] CSV test case description does not match it's code logic (FaxianZhao)
* Mongo adapter. Mongo checker validates only first line of the Bson query in tests
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3053'>CALCITE-3053</a>] Add a test to ensure that all functions are documented in the SQL reference
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2961'>CALCITE-2961</a>] Enable Travis to test against JDK 13

#### Web site and documentation
{: #site-1-20-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-2952'>CALCITE-2952</a>] Document JDK 12 support
* Site: Add Danny Chan as committer
* Site: Improve contribution guidelines for JIRA
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2846'>CALCITE-2846</a>] Document Oracle-specific functions, such as `NVL` and `LTRIM`, in the SQL reference
* Site: Add new committers and PMC (Chunwei Lei, Ruben Quesada Lopez, Zhiwei Peng and Stamatis Zampetakis)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-3006'>CALCITE-3006</a>] Example code on site cannot compile (Chunwei Lei)
* Site: Add guidelines for JIRA's fix version field
* Site: Update content of "Not implemented" since JSON_LENGH has already been added
* Site: Improve documentation for MySQL-specific JSON operators
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2927'>CALCITE-2927</a>] The Javadoc and implement of `RuleQueue.computeImportance()` is inconsistent (Meng Wang)
* Update instructions for publishing site; we previously used subversion, now we use git
* Site: Add Alibaba MaxCompute to powered-by page
* Site: Add new committers (Haisheng Yuan, Hongze Zhang and Stamatis Zampetakis)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2952'>CALCITE-2952</a>] Add JDK 12 as tested to 1.19.0 history

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.19.0">1.19.0</a> / 2019-03-25
{: #v1-19-0}

This release comes three months after 1.18.0. It includes more than 80 resolved
issues, comprising of a few new features as well as general improvements
and bug-fixes. Among others, there have been significant improvements in JSON
query support.

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11, 12 and OpenJDK 8, 9, 10, 11, 12;
Guava versions 19.0 to 27.1-jre;
Druid version 0.11.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-19-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-1912'>CALCITE-1912</a>]
  Support `FOR SYSTEM_TIME AS OF` in regular queries
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2786'>CALCITE-2786</a>]
  Add order by clause support for `JSON_ARRAYAGG`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2791'>CALCITE-2791</a>]
  Add the `JSON_TYPE` function
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2864'>CALCITE-2864</a>]
  Add the `JSON_DEPTH` function
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2881'>CALCITE-2881</a>]
  Add the `JSON_PRETTY` function
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2770'>CALCITE-2770</a>]
  Add bitwise aggregate functions `BIT_AND`, `BIT_OR`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2799'>CALCITE-2799</a>]
  Allow alias in `HAVING` clause for aggregate functions

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-19-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-1513'>CALCITE-1513</a>]
  Correlated `NOT IN` query throws `AssertionError`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1726'>CALCITE-1726</a>]
  Sub-query in `FILTER` is left untransformed
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2249'>CALCITE-2249</a>]
  `AggregateJoinTransposeRule` generates non-equivalent nodes if `Aggregate`
  contains a `DISTINCT` aggregate function
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2288'>CALCITE-2288</a>]
  Type assertion error when reducing partially-constant expression
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2290'>CALCITE-2290</a>]
  Type mismatch during flattening
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2301'>CALCITE-2301</a>]
  JDBC adapter: use query timeout from the top-level statement
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2338'>CALCITE-2338</a>]
  Make simplification API more conservative
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2344'>CALCITE-2344</a>]
  Avoid inferring `$0 = null` predicate from `$0 IS NULL` when `$0` is not
  nullable
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2375'>CALCITE-2375</a>]
  `EnumerableDefaults.join_()` leaks connections
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2437'>CALCITE-2437</a>]
  `FilterMultiJoinMergeRule` doesn't combine postFilterCondition
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2454'>CALCITE-2454</a>]
  Avoid treating `Project(x=1)` and `Project(x=1)` equal when the type of `1` is
  `int` in the first rel and `long` in the second
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2463'>CALCITE-2463</a>]
  Silence ERROR logs from `CalciteException`, `SqlValidatorException`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2464'>CALCITE-2464</a>]
  Allow to set nullability for columns of structured types
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2471'>CALCITE-2471</a>]
  `RelNode` description includes all tree when recomputed
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2554'>CALCITE-2554</a>]
  Enrich enumerable join operators with order-preserving information
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2582'>CALCITE-2582</a>]
  `FilterProjectTransposeRule` does not always simplify the new filter condition
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2599'>CALCITE-2599</a>]
  Support `ASCII(string)` in `SqlFunctions`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2621'>CALCITE-2621</a>]
  Add rule to execute semi-joins with correlation
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2623'>CALCITE-2623</a>]
  Add specific translation for `POSITION`, `MOD` and set operators in BigQuery
  and Hive SQL dialects
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2625'>CALCITE-2625</a>]
  `ROW_NUMBER`, `RANK` generating invalid SQL
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2629'>CALCITE-2629</a>]
  Unnecessary call to `CatalogReader#getAllSchemaObjects` in `CatalogScope`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2635'>CALCITE-2635</a>]
  `getMonotonocity` is slow on wide tables
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2674'>CALCITE-2674</a>]
  `SqlIdentifier` same name with built-in function but with escape character
  should be still resolved as an identifier
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2677'>CALCITE-2677</a>]
  Struct types with one field are not mapped correctly to Java classes
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2703'>CALCITE-2703</a>]
  Reduce code generation and class loading overhead when executing queries in
  `EnumerableConvention`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2722'>CALCITE-2722</a>]
  `SqlImplementor.createLeftCall` method throws `StackOverflowError`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2727'>CALCITE-2727</a>]
  Materialized view rewriting bails out incorrectly when a view does not contain
  any table reference
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2733'>CALCITE-2733</a>]
  Use `catalog` and `schema` from JDBC connect string to retrieve tables if specified
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2750'>CALCITE-2750</a>]
  `PI` operator is incorrectly identified as dynamic function
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2755'>CALCITE-2755</a>]
  Expose document `_id` field when querying ElasticSearch
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2762'>CALCITE-2762</a>]
  Quidem env variable is always false if its name is separated by dot(".")
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2778'>CALCITE-2778</a>]
  Remove `ClosableAllocation`, `ClosableAllocationOwner`,
  `CompoundClosableAllocation`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2782'>CALCITE-2782</a>]
  Use server time zone by default if time zone is not specified in the user connection string
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2783'>CALCITE-2783</a>]
  "COALESCE(s, TRUE) = TRUE" and "(s OR s IS UNKNOWN) = TRUE" causes
  `NullPointerException`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2785'>CALCITE-2785</a>]
  In `EnumerableAggregate`, wrong result produced If there are sorted aggregates
  and non-sorted aggregates at the same time
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2787'>CALCITE-2787</a>]
  JSON aggregate calls with different null clause get incorrectly merged while
  converting from SQL to relational algebra
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2790'>CALCITE-2790</a>]
  `AggregateJoinTransposeRule` incorrectly pushes down distinct count into join
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2797'>CALCITE-2797</a>]
  Support `APPROX_COUNT_DISTINCT` aggregate function in ElasticSearch
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2798'>CALCITE-2798</a>]
  Optimizer should remove `ORDER BY` in sub-query, provided it has no `LIMIT` or
  `OFFSET`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2802'>CALCITE-2802</a>]
  In Druid adapter, use of range conditions like `'2010-01-01' < TIMESTAMP` leads
  to incorrect results
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2805'>CALCITE-2805</a>]
  Can't specify port with Cassandra adapter in connection string
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2806'>CALCITE-2806</a>]
  Cassandra adapter doesn't allow uppercase characters in table names
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2811'>CALCITE-2811</a>]
  Update version of Cassandra driver
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2814'>CALCITE-2814</a>]
  In ElasticSearch adapter, fix `GROUP BY` when using raw item access
  (e.g. `_MAP*` ['a.b.c'])
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2817'>CALCITE-2817</a>]
  Make `CannotPlanException` more informative
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2827'>CALCITE-2827</a>]
  Allow `CONVENTION.NONE` planning with `VolcanoPlanner`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2838'>CALCITE-2838</a>]
  Simplification: Remove redundant `IS TRUE` checks
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2839'>CALCITE-2839</a>]
  Simplify comparisons against `BOOLEAN` literals
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2840'>CALCITE-2840</a>]
  `RexNode` simplification logic should use more specific `UnknownAs` modes
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2841'>CALCITE-2841</a>]
  Simplification: push negation into Case expression
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2842'>CALCITE-2842</a>]
  Computing `RexCall` digest containing `IN` expressions leads to exceptions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2848'>CALCITE-2848</a>]
  Simplifying a CASE statement&#39;s first branch should ignore its safety
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2850'>CALCITE-2850</a>]
  Geode adapter: support `BOOLEAN` column as filter operand
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2852'>CALCITE-2852</a>]
  RexNode simplification does not traverse unknown functions
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2856'>CALCITE-2856</a>]
  Emulating `COMMA JOIN` as `CROSS JOIN` for `SparkSqlDialect`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2858'>CALCITE-2858</a>]
  Improvements in JSON writer and reader for plans
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2859'>CALCITE-2859</a>]
  Centralize Calcite system properties
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2863'>CALCITE-2863</a>]
  In ElasticSearch adapter, query fails when filtering directly on `_MAP`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2887'>CALCITE-2887</a>]
  Improve performance of `RexLiteral.toJavaString()`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2897'>CALCITE-2897</a>]
  Reduce expensive calls to `Class.getSimpleName()`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2899'>CALCITE-2899</a>]
  Deprecate `RelTraitPropagationVisitor` and remove its usages
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2890'>CALCITE-2890</a>]
  In ElasticSearch adapter, combine `any_value` with other aggregation functions
  failed
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2891'>CALCITE-2891</a>]
  Alias suggester failed to suggest name based on original name incrementally
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2894'>CALCITE-2894</a>]
  `RelMdPercentageOriginalRows` throws `NullPointerException` when explaining
  plan with all attributes
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2902'>CALCITE-2902</a>]
  Improve performance of `AbstractRelNode.computeDigest()`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2929'>CALCITE-2929</a>]
  Simplification of `IS NULL` checks are incorrectly assuming that `CAST`s are
  possible
* Improve Graphviz dump in `CannotPlanException`: make boxes shorter, print
  composite traits if they were simplified
* Make `SparkHandlerImpl` singleton thread-safe
* Remove usage of `userConfig` attribute in ElasticSearch adapter
* In ElasticSearch adapter, remove dead (or unnecessary) code

#### Build and test suite
{: #build-1-19-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-2732'>CALCITE-2732</a>]
  Upgrade Postgres driver version
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2759'>CALCITE-2759</a>]
  Update `maven-remote-resources-plugin` to 1.6.0
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2765'>CALCITE-2765</a>]
  Bump Janino compiler dependency to 3.0.11
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2768'>CALCITE-2768</a>]
  `PlannerTest` ignores top-level `ORDER BY` clause (`RootRel.collation`)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2788'>CALCITE-2788</a>]
  Building error for sub-project of calcite on `maven-checkstyle-plugin`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2779'>CALCITE-2779</a>]
  Remove references to `StringBuffer`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2875'>CALCITE-2875</a>]
  Some misspellings in `RelOptListener`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2895'>CALCITE-2895</a>]
  Some arguments are undocumented in constructor of `LogicalAggregate`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2836'>CALCITE-2836</a>]
  Remove `maven-compiler-plugin` from `calcite-plus` module `pom.xml`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2878'>CALCITE-2878</a>]
  Avoid `throw new RuntimeException(e)` in tests
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2916'>CALCITE-2916</a>]
  Upgrade jackson to 2.9.8
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2925'>CALCITE-2925</a>]
  Exclude `maven-wrapper.jar` from source distribution
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2931'>CALCITE-2931</a>]
  In Mongo adapter, compare Bson (not string) query representation in tests
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2932'>CALCITE-2932</a>]
  `DruidAdapterIT` regression after 1.17 release
* Improve messages for tests based on `CalciteAssert`
* Add JUnit category for extremely slow tests, launch them in a separate Travis job
* Fix sqlline by removing redundant slf4j dependency (`log4j-over-slf4j`) from
  `cassandra-all`

#### Web site and documentation
{: #site-1-19-0}

* Switch from `maven:alpine` to `maven` image for generating javadoc when
  building the site
* Update instructions for pushing to the git site repository
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2734'>CALCITE-2734</a>]
  Site: Update mongo documentation to reflect filename changes
* Site: Add commit message guidelines for contributors (Stamatis Zampetakis)
* Site: Add Zoltan Haindrich as committer
* Site: Elastic query example on `_MAP`
* Site: fix JSON syntax error at file adapter page (Marc Prud'hommeaux)
* Site: fix typo at the main page (Marc Prud'hommeaux)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2436'>CALCITE-2436</a>]
  Steps for building site under Windows; fix misprint in SQL Language page
* Site: News item for release 1.18
* Site: Rename MapD to OmniSci, and update logos
* Update site for new repository
* Update git URL
* Site: ElasticAdapter mention supported versions (and support schedule)
* Site: Improve documentation for ElasticSearch Adapter
* Site: Update PMC chair
* Update year in NOTICE

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.18.0">1.18.0</a> / 2018-12-21
{: #v1-18-0}

With over 200 commits from 36 contributors, this is the largest
Calcite release ever. To the SQL dialect, we added
<a href="https://issues.apache.org/jira/browse/CALCITE-2266">JSON
functions</a> and
<a href="https://issues.apache.org/jira/browse/CALCITE-2402">linear
regression functions</a>, the
<a href="https://issues.apache.org/jira/browse/CALCITE-2224">WITHIN
GROUP</a> clause for aggregate functions; there is a new
<a href="https://issues.apache.org/jira/browse/CALCITE-1870">utility
to recommend lattices based on past queries</a>,
and improvements to expression simplification, the SQL advisor,
and the Elasticsearch and Apache Geode adapters.

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10, 11 and OpenJDK 10, 11;
Guava versions 19.0 to 27.0.1-jre;
Druid version 0.11.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-18-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2662">CALCITE-2662</a>]
  In `Planner`, allow parsing a stream (`Reader`) instead of a `String`
  (Enrico Olivelli)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2699">CALCITE-2699</a>]
  `TIMESTAMPADD` function now applies to `DATE` and `TIME` as well as `TIMESTAMP`
  (xuqianjin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-563">CALCITE-563</a>]
  In JDBC adapter, push bindable parameters down to the underlying JDBC data
  source (Vladimir Sitnikov, Piotr Bojko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2663">CALCITE-2663</a>]
  In DDL parser, add `CREATE` and `DROP FUNCTION` (ambition119)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2266">CALCITE-2266</a>]
  Implement SQL:2016 JSON functions: `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY`,
  `JSON_OBJECT`, `JSON_OBJECTAGG`, `JSON_ARRAY`, `JSON_ARRAYAGG`, `x IS JSON`
  predicate (Hongze Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2224">CALCITE-2224</a>]
  Support `WITHIN GROUP` clause for aggregate functions (Hongze Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2405">CALCITE-2405</a>]
  In Babel parser, make 400 reserved keywords including `YEAR`, `SECOND`, `DESC`
  non-reserved
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1870">CALCITE-1870</a>]
  Lattice suggester
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2571">CALCITE-2571</a>]
  `TRIM` function now trims more than one character (Andrew Pilloud)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2112">CALCITE-2112</a>]
  Add Maven wrapper for Calcite (Ratandeep S. Ratti)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1026">CALCITE-1026</a>]
  Allow models in YAML format
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2402">CALCITE-2402</a>]
  Implement regression functions: `COVAR_POP`, `COVAR_SAMP`, `REGR_COUNT`,
  `REGR_SXX`, `REGR_SYY`
* SQL advisor (`SqlAdvisor`):
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2479">CALCITE-2479</a>]
    Automatically quote identifiers that look like SQL keywords
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2478">CALCITE-2478</a>]
    Purge `from_clause` when `_suggest_` token is located in one of the
    `FROM` sub-queries
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2477">CALCITE-2477</a>]
    Scalar sub-queries
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2476">CALCITE-2476</a>]
    Produce hints when sub-query with `*` is present in query
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2475">CALCITE-2475</a>]
    Support `MINUS`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2473">CALCITE-2473</a>]
    Support `--` comments
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2434">CALCITE-2434</a>]
    Hints for nested tables and schemas
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2433">CALCITE-2433</a>]
    Configurable quoting characters
* Relational algebra builder (`RelBuilder`):
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2661">CALCITE-2661</a>]
    Add methods for creating `Exchange` and `SortExchange`
    relational expressions (Chunwei Lei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2654">CALCITE-2654</a>]
    Add a fluent API for building complex aggregate calls
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2441">CALCITE-2441</a>]
    `RelBuilder.scan` should expand `TranslatableTable` and views
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2647">CALCITE-2647</a>]
    Add a `groupKey` method that assumes only one grouping set
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2470">CALCITE-2470</a>]
    `project` method should combine expressions if the underlying
    node is a `Project`
* Elasticsearch adapter:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2679">CALCITE-2679</a>]
    Implement `DISTINCT` and `GROUP BY` without aggregate functions (Siyuan Liu)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2689">CALCITE-2689</a>]
    Allow grouping on non-textual fields like `DATE` and `NUMBER`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2651">CALCITE-2651</a>]
    Enable scrolling for basic search queries
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2585">CALCITE-2585</a>]
    Support `NOT` operator
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2578">CALCITE-2578</a>]
    Support `ANY_VALUE` aggregate function
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2528">CALCITE-2528</a>]
    Support `Aggregate` (Andrei Sereda)
* Apache Geode adapter:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2709">CALCITE-2709</a>]
    Allow filtering on `DATE`, `TIME`, `TIMESTAMP` fields (Sandeep Chada)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2671">CALCITE-2671</a>]
    `GeodeFilter` now converts multiple `OR` predicates (on same attribute) into
    a single `IN SET` (Sandeep Chada)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2498">CALCITE-2498</a>]
    Geode adapter wrongly quotes `BOOLEAN` values as strings (Andrei Sereda)

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-18-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2670">CALCITE-2670</a>]
  Combine similar JSON aggregate functions in operator table
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2468">CALCITE-2468</a>]
  Validator throws `IndexOutOfBoundsException` when trying to infer operand type
  from `STRUCT` return type (Rong Rong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2596">CALCITE-2596</a>]
  When translating correlated variables in enumerable convention, convert
  not-null boxed primitive values to primitive (Stamatis Zampetakis)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2684">CALCITE-2684</a>]
  `RexBuilder` gives `AssertionError` when creating integer literal larger than
  2<sup>63</sup> (Ruben Quesada Lopez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2719">CALCITE-2719</a>]
  In JDBC adapter for MySQL, fix cast to `INTEGER` and `BIGINT` (Piotr Bojko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2713">CALCITE-2713</a>]
  JDBC adapter may generate casts on Postgres for `VARCHAR` type exceeding max
  length
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2529">CALCITE-2529</a>]
  All numbers are in the same type family (Andrew Pilloud)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2701">CALCITE-2701</a>]
  Make generated `Baz` classes immutable (Stamatis Zampetakis)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2619">CALCITE-2619</a>]
  Reduce string literal creation cost by deferring and caching charset
  conversion (Ted Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2720">CALCITE-2720</a>]
  `RelMetadataQuery.getTableOrigin` throws `IndexOutOfBoundsException` if
  `RelNode` has no columns (Zoltan Haindrich)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2717">CALCITE-2717</a>]
  Use `Interner` instead of `LoadingCache` to cache traits, and so allow traits
  to be garbage-collected (Haisheng Yuan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2542">CALCITE-2542</a>]
  In SQL parser, allow `.field` to follow any expression, not just tables and
  columns (Rong Rong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2637">CALCITE-2637</a>]
  In SQL parser, allow prefix '-' between `BETWEEN` and `AND` (Qi Yu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2632">CALCITE-2632</a>]
  Ensure that `RexNode` and its sub-classes implement `hashCode` and `equals`
  methods (Zoltan Haindrich)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2494">CALCITE-2494</a>]
  `RexFieldAccess` should implement `equals` and `hashCode` methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2715">CALCITE-2715</a>]
  In JDBC adapter, do not generate character set in data types for MS SQL Server
  (Piotr Bojko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2714">CALCITE-2714</a>]
  Make `BasicSqlType` immutable, and now `SqlTypeFactory.createWithNullability`
  can reuse existing type if possible (Ruben Quesada Lopez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2687">CALCITE-2687</a>]
  `IS DISTINCT FROM` could lead to exceptions in `ReduceExpressionsRule`
  (Zoltan Haindrich)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2673">CALCITE-2673</a>]
  `SqlDialect` supports pushing of all functions by default
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2675">CALCITE-2675</a>]
  Type validation error as `ReduceExpressionsRule` fails to preserve type
  nullability (Zoltan Haindrich)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2669">CALCITE-2669</a>]
  `RelMdTableReferences` should check whether references inferred from input are
  null for `Union`/`Join` operators
* Following
  [<a href="https://issues.apache.org/jira/browse/CALCITE-2031">CALCITE-2031</a>]
  remove incorrect "Not implemented" message
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2668">CALCITE-2668</a>]
  Support for left/right outer join in `RelMdExpressionLineage`
* Fix invocation of deprecated constructor of `SqlAggFunction` (Hongze Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2652">CALCITE-2652</a>]
  `SqlNode` to SQL conversion fails if the join condition references a `BOOLEAN`
  column (Zoltan Haindrich)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2657">CALCITE-2657</a>]
  In `RexShuttle`, use `RexCall.clone` instead of `new RexCall` (Chunwei Lei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2605">CALCITE-2605</a>]
  Support semi-join via `EnumerableCorrelate` (Ruben Quesada Lopez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2605">CALCITE-2605</a>]
  Support left outer join via `EnumerableCorrelate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1174">CALCITE-1174</a>]
  When generating SQL, translate `SUM0(x)` to `COALESCE(SUM(x), 0)`
* `RelBuilder.toString()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2617">CALCITE-2617</a>]
  Add a variant of `FilterProjectTransposeRule` that can push down a `Filter`
  that contains correlated variables (Stamatis Zampetakis)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2638">CALCITE-2638</a>]
  Constant reducer should not treat as constant an `RexInputRef` that points to a
  call to a dynamic or non-deterministic function (Danny Chan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2628">CALCITE-2628</a>]
  JDBC adapter throws `NullPointerException` while generating `GROUP BY` query
  for MySQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2404">CALCITE-2404</a>]
  Implement access to structured-types in enumerable runtime
  (Stamatis Zampetakis)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2622">CALCITE-2622</a>]
  `RexFieldCollation.toString()` method is not deterministic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2611">CALCITE-2611</a>]
  Linq4j code generation failure if one side of an `OR` contains `UNKNOWN`
  (Zoltan Haindrich)
* Canonize simple cases for composite traits in trait factory
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2591">CALCITE-2591</a>]
  `EnumerableDefaults#mergeJoin` should throw error and not return incorrect
  results when inputs are not ordered (Enrico Olivelli)
* Test case for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-2592">CALCITE-2592</a>]
  `EnumerableMergeJoin` is never taken
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2526">CALCITE-2526</a>]
  Add test for `OR` with nullable comparisons (pengzhiwei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2413">CALCITE-2413</a>]
  Use raw signatures for classes with generics when producing Java code
* In Elasticsearch adapter, remove redundant null check in
  `CompoundQueryExpression`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2562">CALCITE-2562</a>]
  Remove dead code in `StandardConvertletTable#convertDatetimeMinus`
* Avoid `NullPointerException` when `FlatList` contains null elements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2561">CALCITE-2561</a>]
  Remove dead code in `Lattice` constructor
* Apply small refactorings to Calcite codebase (Java 5, Java 7, Java 8)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2572">CALCITE-2572</a>]
  SQL standard semantics for `SUBSTRING` function (Andrew Pilloud)
* Remove dead code: `Compatible`, `CompatibleGuava11`
* Remove "Now, do something with table" from standard output when implementing
  sequences
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2444">CALCITE-2444</a>]
  Handle `IN` expressions when converting `SqlNode` to SQL (Zoltan Haindrich)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2537">CALCITE-2537</a>]
  Use litmus for `VolcanoPlanner#validate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2546">CALCITE-2546</a>]
  Reduce precision of `Profiler`'s `surprise` and `cardinality` attributes to
  avoid floating point discrepancies (Alisha Prabhu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2563">CALCITE-2563</a>]
  Materialized view rewriting may swap columns in equivalent classes incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2551">CALCITE-2551</a>]
  `SqlToRelConverter` gives `ClassCastException` while handling `IN` inside
  `WHERE NOT CASE` (pengzhiwei)
* Remove redundant `new` expression in constant array creation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2474">CALCITE-2474</a>]
  SqlAdvisor: avoid NPE in lookupFromHints where FROM is empty
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2418">CALCITE-2418</a>]
  Remove `matchRecognize` field of `SqlSelect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2514">CALCITE-2514</a>]
  Add `SqlIdentifier` conversion to `ITEM` operator for dynamic tables in
  `ExtendedExpander` (Arina Ielchiieva)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2491">CALCITE-2491</a>]
  Refactor `NameSet`, `NameMap`, and `NameMultimap`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2520">CALCITE-2520</a>]
  Make `SparkHandlerImpl#compile` silent by default, print code in
  `calcite.debug=true` mode only
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1026">CALCITE-1026</a>]
  Remove unused import
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2483">CALCITE-2483</a>]
  Druid adapter, when querying Druid segment metadata, throws when row number is
  larger than `Integer.MAX_VALUE` (Hongze Zhang)
* Support `AND`, `OR`, `COALESCE`, `IS [NOT] DISTINCT` in `RexUtil#op`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2495">CALCITE-2495</a>]
  Support encoded URLs in `org.apache.calcite.util.Source`, and use it for URL
  &rarr; File conversion in tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2271">CALCITE-2271</a>]
  Join of two views with window aggregates produces incorrect results or throws
  `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2481">CALCITE-2481</a>]
  `NameSet` assumes lower-case characters have greater codes, which does not hold
  for certain characters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2480">CALCITE-2480</a>]
  `NameSet.contains` wrongly returns `false` when element in set is upper-case
  and `seek` is lower-case
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2465">CALCITE-2465</a>]
  Enable use of materialized views for any planner
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2446">CALCITE-2446</a>]
  Lateral joins do not work when saved as custom views (Piotr Bojko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2447">CALCITE-2447</a>]
  `POWER`, `ATAN2` functions fail with `NoSuchMethodException`
* Typo in `HepPlanner` trace message (Dylan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2416">CALCITE-2416</a>]
  `AssertionError` when determining monotonicity (Alina Ipatina)
* Java 8: use `Map.computeIfAbsent` when possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2431">CALCITE-2431</a>]
  `SqlUtil.getAncestry` throws `AssertionError` when providing completion hints
  for sub-schema
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2430">CALCITE-2430</a>]
  `RelDataTypeImpl.getFieldList` throws `AssertionError` when SQL Advisor inspects
  non-struct field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2429">CALCITE-2429</a>]
  `SqlValidatorImpl.lookupFieldNamespace` throws `NullPointerException` when SQL
  Advisor observes non-existing field
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2422">CALCITE-2422</a>]
  Query with unnest of column from nested sub-query fails when dynamic table is
  used
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2417">CALCITE-2417</a>]
  `RelToSqlConverter` throws `ClassCastException` with structs (Benoit Hanotte)
* Upgrades:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2716">CALCITE-2716</a>]
    Upgrade to Avatica 1.13.0
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2711">CALCITE-2711</a>]
    Upgrade SQLLine to 1.6.0
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2570">CALCITE-2570</a>]
    Upgrade `forbiddenapis` to 2.6 for JDK 11 support
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2486">CALCITE-2486</a>]
    Upgrade Apache parent POM to version 21
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2467">CALCITE-2467</a>]
    Upgrade `owasp-dependency-check` maven plugin to 3.3.1
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2559">CALCITE-2559</a>]
    Update Checkstyle to 7.8.2
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2497">CALCITE-2497</a>]
    Update Janino version to 3.0.9
* Expression simplification (`RexSimplify`):
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2731">CALCITE-2731</a>]
    `RexProgramBuilder` makes unsafe simplifications to `CASE` expressions (Zoltan
    Haindrich)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2730">CALCITE-2730</a>]
    `RelBuilder` incorrectly simplifies a `Filter` with duplicate conjunction to
    empty (Stamatis Zampetakis)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2726">CALCITE-2726</a>]
    `ReduceExpressionRule` may oversimplify filter conditions containing `NULL`
    values
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2695">CALCITE-2695</a>]
    Simplify casts that are only widening nullability (Zoltan Haindrich)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2631">CALCITE-2631</a>]
    General improvements in simplifying `CASE`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2639">CALCITE-2639</a>]
    `FilterReduceExpressionsRule` causes `ArithmeticException` at execution time
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2620">CALCITE-2620</a>]
    Simplify `COALESCE(NULL, x)` &rarr; `x` (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1413">CALCITE-1413</a>]
    Enhance boolean case statement simplifications (Zoltan Haindrich)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2615">CALCITE-2615</a>]
    When simplifying `NOT-AND-OR`, `RexSimplify` incorrectly applies predicates
    deduced for operands to the same operands (Zoltan Haindrich)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2604">CALCITE-2604</a>]
    When simplifying an expression, say whether an `UNKNOWN` value will be
    interpreted as is, or as `TRUE` or `FALSE`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2438">CALCITE-2438</a>]
    Fix wrong results for `IS NOT FALSE(FALSE)` (zhiwei.pzw) (Zoltan Haindrich)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2506">CALCITE-2506</a>]
    Simplifying `COALESCE(+ nullInt, +vInt())` results in
    `AssertionError: result mismatch` (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2580">CALCITE-2580</a>]
    Simplifying `COALESCE(NULL > NULL, TRUE)` produces wrong result filter
    expressions (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2586">CALCITE-2586</a>]
    `CASE` with repeated branches gives `AssertionError`
    (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2590">CALCITE-2590</a>]
    Remove redundant `CAST` when operand has exactly the same type as it is casted to
  * Implement fuzzy generator for `CASE` expressions
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2556">CALCITE-2556</a>]
    Simplify `NOT TRUE` &rarr; `FALSE`, and `NOT FALSE` &rarr; `TRUE` (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2581">CALCITE-2581</a>]
    Avoid errors in simplifying `UNKNOWN AND NOT (UNKNOWN OR ...)` (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2527">CALCITE-2527</a>]
    Simplify `(c IS NULL) OR (c IS ...)` might result in AssertionError: result
    mismatch (pengzhiwei)
  * Display random failure of Rex fuzzer in build logs to inspire further fixes
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2567">CALCITE-2567</a>]
    Simplify `IS NULL(NULL)` to `TRUE` (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2555">CALCITE-2555</a>]
    RexSimplify: Simplify `x >= NULL` to `UNKNOWN` (pengzhiwei)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2504">CALCITE-2504</a>]
    Add randomized test for better code coverage of rex node create and
    simplification
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2469">CALCITE-2469</a>]
    Simplify `(NOT x) IS NULL` &rarr; `x IS NULL` (pengzhiwei);
    also, simplify `f(x, y) IS NULL` &rarr; `x IS NULL OR y IS NULL` if `f` is a
    strong operator
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2327">CALCITE-2327</a>]
    Simplify `AND(x, y, NOT(y))` &rarr; `AND(x, null, IS NULL(y))`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2327">CALCITE-2327</a>]
    Avoid simplification of `x AND NOT(x)` to `FALSE` for nullable `x`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-2505">CALCITE-2505</a>]
    `AssertionError` when simplifying `IS [NOT] DISTINCT` expressions
    (Haisheng Yuan)

#### Build and test suite
{: #build-1-18-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2678">CALCITE-2678</a>]
  `RelBuilderTest#testRelBuilderToString` fails on Windows (Stamatis Zampetakis)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2660">CALCITE-2660</a>]
  `OsAdapterTest` now checks whether required commands are available
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2655">CALCITE-2655</a>]
  Enable Travis to test against JDK 12
* Ensure that tests are not calling `checkSimplify3` with `expected`,
  `expectedFalse`, `expectedTrue` all the same
* Geode adapter tests: Removed unnecessary `try/final` block in `RefCountPolicy`
* Add license to `TestKtTest` and add `apache-rat:check` to Travis CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2112">CALCITE-2112</a>]
  Add Apache license header to `maven-wrapper.properties`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2588">CALCITE-2588</a>]
  Run Geode adapter tests with an embedded instance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2594">CALCITE-2594</a>]
  Ensure `forbiddenapis` and `maven-compiler` use the correct JDK version
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2642">CALCITE-2642</a>]
  Checkstyle complains that `maven-wrapper.properties` is missing a header
* `commons:commons-pool2` is used in tests only, so use `scope=test` for it
* Make `findbugs:jsr305` dependency optional
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2458">CALCITE-2458</a>]
  Add Kotlin as a test dependency
* Make build scripts Maven 3.3 compatible
* Fix JavaDoc warnings for Java 9+, and check JavaDoc in Travis CI
* Unwrap invocation target exception from QuidemTest#test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2518">CALCITE-2518</a>]
  Add `failOnWarnings` to `maven-javadoc-plugin` configuration
* Silence Pig, Spark, and Elasticsearch logs in tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1894">CALCITE-1894</a>]
  `CsvTest.testCsvStream` failing often: add `@Ignore` since the test is known to
  fail
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2535">CALCITE-2535</a>]
  Enable `SqlTester.checkFails` (previously it was a no-op) (Hongze Zhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2558">CALCITE-2558</a>]
  Improve re-compilation times by skipping `parser.java` update on each build
* Increase timeout for Cassandra daemon startup for `CassandraAdapterTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2412">CALCITE-2412</a>]
  Add Windows CI via AppVeyor (Sergey Nuyanzin)
* Reduce `HepPlannerTest#testRuleApplyCount` complexity
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2523">CALCITE-2523</a>]
  Guard `PartiallyOrderedSetTest#testPosetBitsLarge` with
  `CalciteAssert.ENABLE_SLOW`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2521">CALCITE-2521</a>]
  Guard `RelMetadataTest#testMetadataHandlerCacheLimit` with
  `CalciteAssert.ENABLE_SLOW`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2484">CALCITE-2484</a>]
  Add `SqlValidatorDynamicTest` to `CalciteSuite`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2484">CALCITE-2484</a>]
  Move dynamic tests to a separate class like `SqlValidatorDynamicTest`, and
  avoid reuse of `MockCatalogReaderDynamic`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2522">CALCITE-2522</a>]
  Remove `e.printStackTrace()` from `CalciteAssert#returns`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2512">CALCITE-2512</a>]
  Move `StreamTest#ROW_GENERATOR` to `Table.scan().iterator` to make it not
  shared between threads (Sergey Nuyanzin)
* Skip second Checkstyle execution during Travis CI build
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2519">CALCITE-2519</a>]
  Silence ERROR logs from `CalciteException`, `SqlValidatorException` during
  tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1026">CALCITE-1026</a>]
  Fix `ModelTest#testYamlFileDetection` when source folder has spaces
* `MockCatalogReader` is used in testing, so cache should be disabled there to
  avoid thread conflicts and/or stale results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-311">CALCITE-311</a>]
  Add a test-case for Filter after Window aggregate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2462">CALCITE-2462</a>]
  `RexProgramTest`: replace `nullLiteral` &rarr; `nullInt`,
  `unknownLiteral` &rarr; `nullBool` for brevity
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2462">CALCITE-2462</a>]
  `RexProgramTest`: move "rex building" methods to base class
* `SqlTestFactory`: use lazy initialization of objects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2435">CALCITE-2435</a>]
  Refactor `SqlTestFactory`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2428">CALCITE-2428</a>]
  Cassandra unit test fails to parse JDK version string (Andrei Sereda)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2419">CALCITE-2419</a>]
  Use embedded Cassandra for tests

#### Web site and documentation
{: #site-1-18-0}

* Add geospatial category to DOAP file
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2577">CALCITE-2577</a>]
  Update links on download page to HTTPS
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2574">CALCITE-2574</a>]
  Update download page to include instructions for verifying a downloaded
  artifact
* Update build status badges in `README.md`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2705">CALCITE-2705</a>]
  Site: Remove duplicate "selectivity" in list of metadata types (Alan Jin)
* Site: Add Andrei Sereda as committer
* Site: Update Julian Hyde's affiliation
* Update Michael Mior's affiliation
* Site: Add instructions for updating PRs based on the discussion in the dev
  list (Stamatis Zampetakis)
* Site: Add committer Sergey Nuyanzin
* Site: News item for release 1.17.0

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.17.0">1.17.0</a> / 2018-07-16
{: #v1-17-0}

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10;
Guava versions 19.0 to 23.0;
Druid version 0.11.0;
other software versions as specified in `pom.xml`.

This release comes four months after 1.16.0. It includes more than 90 resolved
issues, comprising a large number of new features as well as general improvements
and bug-fixes. Among others:

Implemented <a href='https://issues.apache.org/jira/browse/CALCITE-2280'>Babel SQL parser</a>
that accepts all SQL dialects.
Allowed <a href='https://issues.apache.org/jira/browse/CALCITE-2261'>JDK 8 language level</a> for core module.
Calcite has been upgraded to use <a href='https://issues.apache.org/jira/browse/CALCITE-2365'>Avatica 1.12.0</a>

#### New features
{: #new-features-1-17-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-873'>CALCITE-873</a>]
  Add a planner rule, `SortRemoveConstantKeysRule`, that removes constant keys from Sort (Atri Sharma)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2045'>CALCITE-2045</a>]
  `CREATE TYPE` (Shuyi Chen)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2216'>CALCITE-2216</a>]
  Improve extensibility of `AggregateReduceFunctionsRule` (Fabian Hueske)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2227'>CALCITE-2227</a>]
  Standards-compliant column ordering for `NATURAL JOIN` and `JOIN USING`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2280'>CALCITE-2280</a>]
  Babel SQL parser
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2286'>CALCITE-2286</a>]
  Support timestamp type for Druid adapter
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2304'>CALCITE-2304</a>]
  In Babel parser, allow Hive-style syntax `LEFT SEMI JOIN`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2321'>CALCITE-2321</a>]
  A union of `CHAR` columns of different lengths can now (based on a conformance setting) yield a `VARCHAR` column (Hequn Cheng)

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-17-0}

* [<a href='https://issues.apache.org/jira/browse/CALCITE-531'>CALCITE-531</a>]
  `LATERAL` combined with window function or table function
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1167'>CALCITE-1167</a>]
  `OVERLAPS` should match even if operands are in (high, low) order
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1436'>CALCITE-1436</a>]
  Support `MIN`/`MAX` functions (Muhammad Gelbana)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1866'>CALCITE-1866</a>]
  JDBC adapter generates incorrect code when pushing `FLOOR` to MySQL (Kang Wang, Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1916'>CALCITE-1916</a>]
  Use Teradata's TPC-DS generator and run tests against TPC-DS at small scale
* [<a href='https://issues.apache.org/jira/browse/CALCITE-1949'>CALCITE-1949</a>]
  `CalciteStatement` should call `AvaticaStatement` close_(), to avoid memory leak (Kevin Risden)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2053'>CALCITE-2053</a>]
  Resolve Java user-defined functions that have `Double` and `BigDecimal` arguments (余启)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2063'>CALCITE-2063</a>]
  Add JDK 10 to `.travis.yml`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2159'>CALCITE-2159</a>]
  Support dynamic row type in `UNNEST` (Chunhui Shi)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2164'>CALCITE-2164</a>]
  Fix alerts raised by lgtm.com (Malcolm Taylor)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2188'>CALCITE-2188</a>]
  JDBC adapter generates invalid SQL for `DATE`/`INTERVAL` arithmetic (Rahul Raj)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2201'>CALCITE-2201</a>]
  Pass `RelBuilder` into `RelDecorrelator` and `RelStructuredTypeFlattener` (Volodymyr Vysotskyi)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2205'>CALCITE-2205</a>]
  `JoinPushTransitivePredicatesRule` should not create `Filter` on top of equivalent `Filter` (Vitalii Diravka)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2206'>CALCITE-2206</a>]
  JDBC adapter incorrectly pushes windowed aggregates down to HSQLDB (Pavel Gubin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2220'>CALCITE-2220</a>]
  `SqlToRelConverter` generates incorrect ordinal while flattening a record-valued field (Shuyi Chen)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2222'>CALCITE-2222</a>]
  Add Quarter timeunit as a valid unit to pushdown to Druid
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2225'>CALCITE-2225</a>]
  Upgrade Apache parent POM to version 19, and support OpenJDK 10
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2226'>CALCITE-2226</a>]
  Druid adapter: Substring operator converter does not handle non-constant literals correctly
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2229'>CALCITE-2229</a>]
  Allow sqlsh to be run from path, not just current directory
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2232'>CALCITE-2232</a>]
  Assertion error on `AggregatePullUpConstantsRule` while adjusting `Aggregate` indices
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2236'>CALCITE-2236</a>]
  Druid adapter: Avoid duplication of fields names during Druid query planing
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2237'>CALCITE-2237</a>]
  Upgrade Maven Surefire plugin to 2.21.0 (Kevin Risden)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2238'>CALCITE-2238</a>]
  Fix Pig and Spark adapter failures with JDK 10
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2240'>CALCITE-2240</a>]
  Extend rule to push predicates into `CASE` statement (Zoltan Haindrich)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2242'>CALCITE-2242</a>]
  Using custom `RelBuilder` for `FilterRemoveIsNotDistinctFromRule` (Vitalii Diravka)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2247'>CALCITE-2247</a>]
  Simplify `AND` and `OR` conditions using predicates (Zoltan Haindrich)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2253'>CALCITE-2253</a>]
  Fix matching predicate for `JdbcProjectRule` rule
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2255'>CALCITE-2255</a>]
  Add JDK 11 to Travis CI
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2259'>CALCITE-2259</a>]
  Allow Java 8 syntax
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2261'>CALCITE-2261</a>]
  Switch core module to JDK 8 (Enrico Olivelli)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2262'>CALCITE-2262</a>]
  Druid adapter: Allow count(*) to be pushed when other aggregate functions are present
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2264'>CALCITE-2264</a>]
  In JDBC adapter, do not push down a call to a user-defined function (UDF) (Piotr Bojko)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2265'>CALCITE-2265</a>]
  Allow comparison of ROW values (Dylan Adams)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2267'>CALCITE-2267</a>]
  Thread-safe generation of `AbstractRelNode.id` (Zhong Yu)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2275'>CALCITE-2275</a>]
  Do not push down `NOT` condition in `JOIN` (Vitalii Diravka)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2276'>CALCITE-2276</a>]
  Allow explicit `ROW` value constructor in `SELECT` clause and elsewhere (Danny Chan)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2277'>CALCITE-2277</a>]
  Skip `SemiJoin` operator in materialized view-based rewriting algorithm
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2278'>CALCITE-2278</a>]
  `AggregateJoinTransposeRule` fails to split aggregate call if input contains an aggregate call and has distinct rows (Haisheng Yuan)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2281'>CALCITE-2281</a>]
  Return type of the `TIMESTAMPADD` function has wrong precision (Sudheesh Katkam)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2287'>CALCITE-2287</a>]
  `FlatList.equals()` throws `StackOverflowError` (Zhen Wang, Zhong Yu)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2291'>CALCITE-2291</a>]
  Support Push Project past Correlate (Chunhui Shi)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2293'>CALCITE-2293</a>]
  Upgrade forbidden-apis to 2.5 (for JDK 10)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2299'>CALCITE-2299</a>]
  `TIMESTAMPADD`(`SQL_TSI_FRAC_SECOND`) should be nanoseconds (Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2303'>CALCITE-2303</a>]
  In `EXTRACT` function, support `MICROSECONDS`, `MILLISECONDS`, `EPOCH`, `ISODOW`, `ISOYEAR` and `DECADE` time units (Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2305'>CALCITE-2305</a>]
  JDBC adapter generates invalid casts on Postgres, because Postgres does not have `TINYINT` and `DOUBLE` types
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2306'>CALCITE-2306</a>]
  AssertionError in `RexLiteral.getValue3` with null literal of type `DECIMAL` (Godfrey He)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2309'>CALCITE-2309</a>]
  Dialects: Hive dialect does not support charsets in constants
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2314'>CALCITE-2314</a>]
  Verify RexNode transformations by evaluating before and after expressions against sample values
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2316'>CALCITE-2316</a>]
  Elasticsearch adapter should not convert queries to lower-case (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2318'>CALCITE-2318</a>]
  `NumberFormatException` while starting SQLLine
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2319'>CALCITE-2319</a>]
  Set correct dimension type for druid expressions with result type boolean (nsihantmonu51)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2320'>CALCITE-2320</a>]
  Filtering UDF when converting `Filter` to `JDBCFilter` (Piotr Bojko)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2323'>CALCITE-2323</a>]
  Apply "`defaultNullCollation`" configuration parameter when translating `ORDER BY` inside `OVER` (John Fang)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2324'>CALCITE-2324</a>]
  `EXTRACT` function: `HOUR`, `MINUTE` and `SECOND` parts of a `DATE` must be zero (Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2329'>CALCITE-2329</a>]
  Improve rewrite for "constant IN (sub-query)"
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2331'>CALCITE-2331</a>]
  Evaluation of predicate `(A or B) and C` fails for Elasticsearch adapter (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2332'>CALCITE-2332</a>]
  Wrong simplification of `FLOOR(CEIL(x))` to `FLOOR(x)`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2333'>CALCITE-2333</a>]
  Stop releasing zips
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2334'>CALCITE-2334</a>]
  Extend simplification of expressions with `CEIL` function over date types
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2341'>CALCITE-2341</a>]
  Fix `ImmutableBitSetTest` for jdk11
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2342'>CALCITE-2342</a>]
  Fix improper use of assert
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2345'>CALCITE-2345</a>]
  Running Unit tests with Fongo and integration tests with real mongo instance (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2347'>CALCITE-2347</a>]
  Running ElasticSearch in embedded mode for unit tests of ES adapter (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2353'>CALCITE-2353</a>]
  Allow user to override `SqlSetOption` (Andrew Pilloud)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2355'>CALCITE-2355</a>]
  Implement multiset operations (Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2357'>CALCITE-2357</a>]
  Freemarker dependency override issue in fmpp maven plugin (yanghua)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2358'>CALCITE-2358</a>]
  Use null literal instead of empty string (b-slim)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2359'>CALCITE-2359</a>]
  Inconsistent results casting intervals to integers (James Duong)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2364'>CALCITE-2364</a>]
  Fix timezone issue (in test) between Mongo DB and local JVM (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2365'>CALCITE-2365</a>]
  Upgrade avatica to 1.12
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2366'>CALCITE-2366</a>]
  Add support for `ANY_VALUE` aggregate function (Gautam Parai)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2368'>CALCITE-2368</a>]
  Fix `misc.iq` and `scalar.iq` quidem unit tests failures on Windows
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2369'>CALCITE-2369</a>]
  Fix `OsAdapterTest` failure on windows (Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2370'>CALCITE-2370</a>]
  Fix failing mongo IT tests when explicit order was not specified (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2376'>CALCITE-2376</a>]
  Unify ES2 and ES5 adapters. Migrate to low-level ES rest client as main transport (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2379'>CALCITE-2379</a>]
  CVSS dependency-check-maven fails for calcite-spark and calcite-ubenchmark modules
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2380'>CALCITE-2380</a>]
  Javadoc generation failure in Elasticsearch2 adapter (Andrei Sereda)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2381'>CALCITE-2381</a>]
  Add information for authenticating against maven repo, GPG keys and version numbers to HOWTO
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2382'>CALCITE-2382</a>]
  Sub-query join lateral table function (pengzhiwei)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2383'>CALCITE-2383</a>]
  `NTH_VALUE` window function (Sergey Nuyanzin)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2384'>CALCITE-2384</a>]
  Performance issue in `getPulledUpPredicates` (Zoltan Haindrich)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2387'>CALCITE-2387</a>]
  Fix for `date`/`timestamp` cast expressions in Druid adapter
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2388'>CALCITE-2388</a>]
  Upgrade from `commons-dbcp` to `commons-dbcp2` version 2.4.0
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2391'>CALCITE-2391</a>]
  Aggregate query with `UNNEST` or `LATERAL` fails with `ClassCastException`
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2392'>CALCITE-2392</a>]
  Prevent columns permutation for `NATURAL JOIN` and `JOIN USING` when dynamic table is used
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2396'>CALCITE-2396</a>]
  Allow `NULL` intervals in `TIMESTAMPADD` and `DATETIME_PLUS` functions (James Duong)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2398'>CALCITE-2398</a>]
  `SqlSelect` must call into `SqlDialect` for unparse (James Duong)
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2403'>CALCITE-2403</a>]
  Upgrade quidem to 0.9
* [<a href='https://issues.apache.org/jira/browse/CALCITE-2409'>CALCITE-2409</a>]
  `SparkAdapterTest` fails on Windows when '/tmp' directory does not exist
  (Sergey Nuyanzin)

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.16.0">1.16.0</a> / 2018-03-14
{: #v1-16-0}

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 8, 9, 10;
Guava versions 19.0 to 23.0;
Druid version 0.11.0;
other software versions as specified in `pom.xml`.

This release comes three months after 1.15.0. It includes more than 80 resolved
issues, comprising a large number of new features as well as general improvements
and bug-fixes to Calcite core. Among others:

* Calcite has been upgraded to use
<a href="https://issues.apache.org/jira/browse/CALCITE-2182">Avatica 1.11.0</a>,
which was recently released.
* Moreover, a new adapter to
<a href="https://issues.apache.org/jira/browse/CALCITE-2059">read data from Apache Geode</a>
was added in this release. In addition, more progress has been made for the existing adapters,
e.g., the Druid adapter can generate
<a href="https://issues.apache.org/jira/browse/CALCITE-2077">`SCAN` queries rather than `SELECT` queries</a>
for more efficient execution and it can push
<a href="https://issues.apache.org/jira/browse/CALCITE-2170">more work to Druid using its new expressions capabilities</a>,
and the JDBC adapter now <a href="https://issues.apache.org/jira/browse/CALCITE-2128">supports the SQL dialect used by Jethro Data</a>.
* Finally, this release
<a href="https://issues.apache.org/jira/browse/CALCITE-2027">drops support for JDK 1.7</a> and
support for <a href="https://issues.apache.org/jira/browse/CALCITE-2191">Guava versions earlier than 19</a>.

#### New features
{: #new-features-1-16-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1265">CALCITE-1265</a>]
  In JDBC adapter, push `OFFSET` and `FETCH` to data source
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2059">CALCITE-2059</a>]
  Apache Geode adapter (Christian Tzolov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2077">CALCITE-2077</a>]
  Druid adapter: Use `SCAN` query rather than `SELECT` query (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2128">CALCITE-2128</a>]
  In JDBC adapter, add SQL dialect for Jethro Data (Jonathan Doron)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2170">CALCITE-2170</a>]
  Use Druid Expressions capabilities to improve the amount of work that can be pushed to Druid

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-16-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1054">CALCITE-1054</a>]
  NPE caused by wrong code generation for Timestamp fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1188">CALCITE-1188</a>]
  NullPointerException in `EXTRACT` with `WHERE ... IN` clause if field has null value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1427">CALCITE-1427</a>]
  Code generation incorrect (does not compile) for DATE, TIME and TIMESTAMP fields
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1658">CALCITE-1658</a>]
  DateRangeRules incorrectly rewrites `EXTRACT` calls (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1697">CALCITE-1697</a>]
  Update Mongo driver version to 3.5.0 (Vladimir Dolzhenko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2002">CALCITE-2002</a>]
  `DISTINCT` applied to `VALUES` returns wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2009">CALCITE-2009</a>]
  Possible bug in interpreting `( IN ) OR ( IN )` logic
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2020">CALCITE-2020</a>]
  Upgrade org.incava java-diff
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2027">CALCITE-2027</a>]
  Drop support for Java 7 (JDK 1.7)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2034">CALCITE-2034</a>]
  `FileReaderTest` fails with path containing spaces
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2066">CALCITE-2066</a>]
  `RelOptUtil.splitJoinCondition()` could not split condition with case after applying `FilterReduceExpressionsRule` (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2071">CALCITE-2071</a>]
  Query with `IN` and `OR` in `WHERE` clause returns wrong result (Vineet Garg)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2072">CALCITE-2072</a>]
  Enable spatial functions by adding 'fun=spatial' to JDBC connect string
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2075">CALCITE-2075</a>]
  SparkAdapterTest UT fails
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2076">CALCITE-2076</a>]
  Upgrade to Druid 0.11.0 (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2080">CALCITE-2080</a>]
  Query with `NOT IN` operator and literal throws `AssertionError`: 'Cast for just nullability not allowed' (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2081">CALCITE-2081</a>]
  Query with windowed aggregates under both sides of a `JOIN` throws `NullPointerException` (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2084">CALCITE-2084</a>]
  `SqlValidatorImpl.findTable()` method incorrectly handles table schema with few schema levels (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2088">CALCITE-2088</a>]
  Add more complex end-to-end tests in "plus" module, using Chinook data set (Piotr Bojko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2089">CALCITE-2089</a>]
  Druid adapter: Push filter on `floor(time)` to Druid (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2090">CALCITE-2090</a>]
  Extend Druid Range Rules to extract interval from Floor (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2091">CALCITE-2091</a>]
  Improve DruidQuery cost function, to ensure that `EXTRACT` gets pushed as an interval if possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2092">CALCITE-2092</a>]
  Allow passing custom `RelBuilder` into `SqlToRelConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2093">CALCITE-2093</a>]
  `OsAdapterTest` in Calcite Plus does not respect locale (Piotr Bojko)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2094">CALCITE-2094</a>]
  Druid adapter: `Count(*)` returns null instead of 0 when condition filters all rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2095">CALCITE-2095</a>]
  Druid adapter: Push always true and always true expressions as Expression Filters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2096">CALCITE-2096</a>]
  Druid adapter: Remove extra `dummy_aggregator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2097">CALCITE-2097</a>]
  Druid adapter: Push Aggregate and Filter operators containing metric columns to Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2098">CALCITE-2098</a>]
  Push filters to Druid Query Scan when we have `OR` of `AND` clauses
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2099">CALCITE-2099</a>]
  Code generated for `GROUP BY` inside `UNION` does not compile (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2101">CALCITE-2101</a>]
  Druid adapter: Push count(column) using Druid filtered aggregate
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2102">CALCITE-2102</a>]
  Ignore duplicate `ORDER BY` keys, and ensure RelCollation contains no duplicates (John Fang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2104">CALCITE-2104</a>]
  Add separate rules for `AggregateUnionAggregateRule` to reduce potential matching cost in `VolcanoPlanner` (lincoln-lil)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2105">CALCITE-2105</a>]
  `AggregateJoinTransposeRule` fails when process aggregate without group keys (jingzhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2107">CALCITE-2107</a>]
  Timezone not passed as part of granularity when passing `TimeExtractionFunction` to Druid (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2108">CALCITE-2108</a>]
  `AggregateJoinTransposeRule` fails when process aggregateCall above `SqlSumEmptyIsZeroAggFunction` without groupKeys (jingzhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2110">CALCITE-2110</a>]
  `ArrayIndexOutOfBoundsException` in RexSimplify when using `ReduceExpressionsRule.JOIN_INSTANCE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2111">CALCITE-2111</a>]
  Make HepPlanner more efficient by applying rules depth-first
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2113">CALCITE-2113</a>]
  Push column pruning to druid when Aggregate cannot be pushed (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2114">CALCITE-2114</a>]
  Re-enable `DruidAggregateFilterTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2116">CALCITE-2116</a>]
  The digests are not same for the common sub-expressions in HepPlanner (LeoWangLZ)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2118">CALCITE-2118</a>]
  RelToSqlConverter should only generate "*" if field names match (Sam Waggoner)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2122">CALCITE-2122</a>]
  In DateRangeRules, make either `TIMESTAMP` or `DATE` literal, according to target type (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2124">CALCITE-2124</a>]
  `AggregateExpandDistinctAggregatesRule` should make `SUM` nullable if there is no `GROUP BY` (Godfrey He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2127">CALCITE-2127</a>]
  In Interpreter, allow a node to have more than one consumer
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2133">CALCITE-2133</a>]
  Allow SqlGroupedWindowFunction to specify returnTypeInference in its constructor (Shuyi Chen)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2135">CALCITE-2135</a>]
  If there is an aggregate function inside an `OVER` clause, validator should treat query as an aggregate query (Volodymyr Tkach)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2137">CALCITE-2137</a>]
  Materialized view rewriting not being triggered for some join queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2139">CALCITE-2139</a>]
  Upgrade checkstyle
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2143">CALCITE-2143</a>]
  RelToSqlConverter produces incorrect SQL with aggregation (Sam Waggoner)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2147">CALCITE-2147</a>]
  GroupingSets involving rollup resulting into an incorrect plan (Ravindar Munjam)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2154">CALCITE-2154</a>]
  Upgrade jackson to 2.9.4
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2156">CALCITE-2156</a>]
  In DateRangeRules, compute `FLOOR` and `CEIL` of `TIMESTAMP WITH LOCAL TIMEZONE` in local time zone (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2162">CALCITE-2162</a>]
  Exception when accessing sub-field of sub-field of composite Array element (Shuyi Chen)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2178">CALCITE-2178</a>]
  Extend expression simplifier to work on datetime `CEIL`/`FLOOR` functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2179">CALCITE-2179</a>]
  General improvements for materialized view rewriting rule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2180">CALCITE-2180</a>]
  Invalid code generated for negative of byte and short values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2183">CALCITE-2183</a>]
  Implement `RelSubset.copy` method (Alessandro Solimando)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2185">CALCITE-2185</a>]
  Additional unit tests for Spark Adapter (Alessandro Solimando)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2187">CALCITE-2187</a>]
  Fix build issue caused by `CALCITE-2170`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2189">CALCITE-2189</a>]
  RelMdAllPredicates fast bail out creates mismatch with RelMdTableReferences
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2190">CALCITE-2190</a>]
  Extend SubstitutionVisitor.splitFilter to cover different order of operands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2191">CALCITE-2191</a>]
  Drop support for Guava versions earlier than 19
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2192">CALCITE-2192</a>]
  RelBuilder wrongly skips creating an Aggregate that prunes columns, if input is unique
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2195">CALCITE-2195</a>]
  `AggregateJoinTransposeRule` fails to aggregate over unique column (Zhong Yu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2196">CALCITE-2196</a>]
  Tweak janino code generation to allow debugging (jingzhang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2197">CALCITE-2197</a>]
  Test failures on Windows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2200">CALCITE-2200</a>]
  Infinite loop for JoinPushTransitivePredicatesRule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2207">CALCITE-2207</a>]
  Enforce Java version via maven-enforcer-plugin (Kevin Risden)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2213">CALCITE-2213</a>]
  Geode integration tests are failing

#### Web site and documentation
{: #site-1-16-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2024">CALCITE-2024</a>]
  Submit a journal paper on Calcite to VLDB Journal or ACM SIGMOD Record (Edmon Begoli)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2203">CALCITE-2203</a>]
  Calcite site redirect links to Avatica broken with jekyll-redirect-from 0.12+ (Kevin Risden)

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.15.0">1.15.0</a> / 2017-12-11
{: #v1-15-0}

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 7, 8, 9, 10;
Guava versions 14.0 to 23.0;
Druid version 0.10.0;
other software versions as specified in `pom.xml`.

This release comes three months after 1.14.0. It includes than 44 resolved
issues, mostly modest improvements and bug-fixes, but here are some
features of note:

* [<a href="https://issues.apache.org/jira/browse/CALCITE-707">CALCITE-707</a>]
  adds *DDL commands* to Calcite for the first time, including *CREATE and DROP
  commands for schemas, tables, foreign tables, views, and materialized views*.
  We know that DDL syntax is a matter of taste, so we added the extensions to a
  *new "server" module*, leaving the "core" parser unchanged;
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2061">CALCITE-2061</a>]
  allows *dynamic parameters* in the `LIMIT` and `OFFSET` and clauses;
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1913">CALCITE-1913</a>]
  refactors the JDBC adapter to make it easier to *plug in a new SQL dialect*;
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1616">CALCITE-1616</a>]
  adds a *data profiler*, an algorithm that efficiently analyzes large data sets
  with many columns, estimating the number of distinct values in columns and
  groups of columns, and finding functional dependencies. The improved
  statistics are used by the algorithm that designs summary tables for a
  lattice.

Calcite now supports JDK 10 and Guava 23.0. (It continues to run on
JDK 7, 8 and 9, and on versions of Guava as early as 14.0.1. The default
version of Guava remains 19.0, the latest version compatible with JDK 7
and the Cassandra adapter's dependencies.)

This is the <a href="https://issues.apache.org/jira/browse/CALCITE-2027">last
release that will support JDK 1.7</a>.

#### New features
{: #new-features-1-15-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1616">CALCITE-1616</a>]
  Data profiler
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2061">CALCITE-2061</a>]
  Dynamic parameters in `OFFSET`, `FETCH` and `LIMIT` clauses (Enrico Olivelli)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-707">CALCITE-707</a>]
  Add "server" module, with built-in support for simple DDL statements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2041">CALCITE-2041</a>]
  When `ReduceExpressionRule` simplifies a nullable expression, allow the result
  to change type to `NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2058">CALCITE-2058</a>]
  Support JDK 10
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2016">CALCITE-2016</a>]
  Make item + dot operators work for array (e.g. `SELECT orders[5].color FROM t`
  (Shuyi Chen)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2035">CALCITE-2035</a>]
  Allow approximate aggregate functions, and add `APPROX_COUNT_DISTINCT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1990">CALCITE-1990</a>]
  Make `RelDistribution` extend `RelMultipleTrait` (LeoWangLZ)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1867">CALCITE-1867</a>]
  Allow user-defined grouped window functions (Timo Walther)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2031">CALCITE-2031</a>]
  `ST_X` and `ST_Y` GIS functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1913">CALCITE-1913</a>]
  Pluggable SQL dialects for JDBC adapter: Replace usages of `DatabaseProduct`
  with dialect methods, and introduce a configurable `SqlDialectFactory`
  (Christian Beikov)

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-15-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-2078">CALCITE-2078</a>]
  Aggregate functions in `OVER` clause (Liao Xintao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2070">CALCITE-2070</a>]
  Git test fails when run from source distro
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1808">CALCITE-1808</a>]
  `JaninoRelMetadataProvider` loading cache might cause `OutOfMemoryError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2069">CALCITE-2069</a>]
  `RexSimplify.removeNullabilityCast()` always removes cast for operand with
  `ANY` type (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2074">CALCITE-2074</a>]
  Simplification of point ranges that are open above or below yields wrong
  results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2005">CALCITE-2005</a>]
  Test failures on Windows
* Add `ImmutableBitSet.set(int, boolean)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2054">CALCITE-2054</a>]
  Error while validating `UPDATE` with dynamic parameter in `SET` clause (Enrico
  Olivelli)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2055">CALCITE-2055</a>]
  Check year, month, day, hour, minute and second ranges for date and time
  literals (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2051">CALCITE-2051</a>]
  Rules using `Aggregate` might check for simple grouping sets incorrectly
* Add parameter to `SqlCallBinding.getOperandLiteralValue(int)` to specify
  desired value type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2039">CALCITE-2039</a>]
  `AssertionError` when pushing project to `ProjectableFilterableTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2050">CALCITE-2050</a>]
  Exception when pushing post-aggregates into Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2043">CALCITE-2043</a>]
  Use custom `RelBuilder` implementation in some rules (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2044">CALCITE-2044</a>]
  Tweak cost of `BindableTableScan` to make sure `Project` is pushed through
  `Aggregate` (Luis Fernando Kauer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2012">CALCITE-2012</a>]
  Replace `LocalInterval` by `Interval` in Druid adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1984">CALCITE-1984</a>]
  Incorrect rewriting with materialized views using `DISTINCT` in aggregate
  functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1876">CALCITE-1876</a>]
  In CSV example, tweak cost to ensure that `Project` is pushed through
  `Aggregate` (Luis Fernando Kauer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2037">CALCITE-2037</a>]
  Modify parser template to allow sub-projects to override `SqlStmt` syntax
  (Roman Kulyk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2019">CALCITE-2019</a>]
  Druid's time column is NOT NULL, so push `COUNT(druid_time_column)` as if it
  were `COUNT(*)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2034">CALCITE-2034</a>]
  `FileReaderTest` fails with path containing spaces (Marc Prud'hommeaux)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2028">CALCITE-2028</a>]
  `SubQueryRemoveRule` should create `Join`, not `Correlate`, for un-correlated
  sub-queries (Liao Xintao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2029">CALCITE-2029</a>]
  Query with `IS DISTINCT FROM` condition in `WHERE` or `JOIN` clause fails with
  `AssertionError`, "Cast for just nullability not allowed" (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1998">CALCITE-1998</a>]
  Hive `ORDER BY` null values (Abbas Gadhia)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2014">CALCITE-2014</a>]
  Look for `saffron.properties` file in classpath rather than in working
  directory (Arina Ielchiieva)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1910">CALCITE-1910</a>]
  `NullPointerException` on filtered aggregators using `IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1762">CALCITE-1762</a>]
  Upgrade to Spark 2.X
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2008">CALCITE-2008</a>]
  Fix braces in `TRIM` signature
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2007">CALCITE-2007</a>]
  Fix `RexSimplify` behavior when literals come first
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2006">CALCITE-2006</a>]
  Push `IS NULL` and `IS NOT NULL` predicates to Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1996">CALCITE-1996</a>]
  In JDBC adapter, generate correct `VALUES` syntax
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2001">CALCITE-2001</a>]
  JDBC driver should return "SYSTEM TABLE" rather than "SYSTEM_TABLE"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1995">CALCITE-1995</a>]
  Remove terms from `Filter` if predicates indicate they are always true or
  false
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1983">CALCITE-1983</a>]
  Push `=`and `<>` operations with numeric cast on dimensions to Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1960">CALCITE-1960</a>]
  `RelMdPredicates.getPredicates` is slow if there are many equivalent columns
  (Rheet Wong)
* Make Travis CI builds work (Christian Beikov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1987">CALCITE-1987</a>]
  Implement `EXTRACT` for JDBC (Pavel Gubin)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1988">CALCITE-1988</a>]
  Various code quality issues
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1986">CALCITE-1986</a>]
  Add `RelBuilder.match` and methods for building patterns (Dian Fu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1980">CALCITE-1980</a>]
  `RelBuilder.aggregate` should rename underlying fields if `groupKey` contains
   an alias
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1946">CALCITE-1946</a>]
  JDBC adapter should generate sub-`SELECT` if dialect does not support nested
  aggregate functions (Pawel Ruchaj)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1976">CALCITE-1976</a>]
  linq4j: support List and Map literals

#### Web site and documentation
{: #site-1-15-0}

* Update PMC Chair
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2052">CALCITE-2052</a>]
  Remove SQL code style from materialized views documentation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2036">CALCITE-2036</a>]
  Fix "next" link in [powered_by.html](powered_by.html)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2038">CALCITE-2038</a>]
  Fix incomplete sentence in tutorial
* [<a href="https://issues.apache.org/jira/browse/CALCITE-2021">CALCITE-2021</a>]
  Document the interfaces that you can use to extend Calcite
* Javadoc fixes (Alexey Roytman)
* Add two talks, and committer Christian Beikov
* Fix URL in `FileSchemaFactory` javadoc (Marc Prud'hommeaux)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1989">CALCITE-1989</a>]
  Check dependencies for vulnerabilities each release

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.14.0">1.14.0</a> / 2017-09-06
{: #v1-14-0}

This release brings some big new features.
The `GEOMETRY` data type was added along with 35 associated functions as the start of support for Simple Feature Access.
There are also two new adapters.
Firstly, the Elasticsearch 5 adapter which now exists in parallel with the previous Elasticsearch 2 adapter.
Additionally there is now an [OS adapter]({{ site.baseurl }}/docs/os_adapter.html) which exposes operating system metrics as relational tables.
`ThetaSketch` and `HyperUnique` support has also been added to the Druid adapter.

Several minor improvements are added as well including improved `MATCH_RECOGNIZE` support, quantified comparison predicates, and `ARRAY` and `MULTISET` support for UDFs.
A full list of new features is given below.

There are also a few breaking changes.
The return type of `RANK` and other aggregate functions has been changed.
There also changes to `Aggregate` in order to improve compatibility with Apache Hive.
Finally, the `Schema#snapshot()` interface has been upgraded to allow for more flexible versioning.

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 1.7, 1.8, 9;
Guava versions 14.0 to 21.0;
Druid version 0.11.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-14-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1968">CALCITE-1968</a>]  OpenGIS Simple Feature Access SQL 1.2.1: add `GEOMETRY` data type and first 35 functions
  Add Spatial page, document GIS functions in SQL reference (indicating
  which ones are implemented), and add "countries" data set for testing.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1967">CALCITE-1967</a>]  Elasticsearch 5 adapter (Christian Beikov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1911">CALCITE-1911</a>]  In `MATCH_RECOGNIZE`, support `WITHIN` sub-clause (Dian Fu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1897">CALCITE-1897</a>]  Add '%' operator as an alternative to 'MOD' (sunjincheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1787">CALCITE-1787</a>]  Add `ThetaSketch` and `HyperUnique` support to Calcite via rolled up columns (Zain Humayun)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1896">CALCITE-1896</a>]  OS adapter and `sqlsh`
  * Vmstat table function for sqlsh
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1864">CALCITE-1864</a>]  Allow `NULL` literal as argument
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1834">CALCITE-1834</a>]  Allow user-defined functions to have arguments that are `ARRAY` or `MULTISET` (Ankit Singhal)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1886">CALCITE-1886</a>]  Support `"LIMIT [offset,] row_count"`, per MySQL (Kaiwang Chen)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1845">CALCITE-1845</a>]  Quantified comparison predicates (SOME, ANY, ALL)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1709">CALCITE-1709</a>]  Support mixing table columns with extended columns in DML (Rajeshbabu Chintaguntla)

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-14-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1931">CALCITE-1931</a>]
  Change the return type of `RANK` and other aggregate functions.
  Various aggregate functions that used to return `INTEGER` now return other
  types: `RANK`, `DENSE_RANK`, and `NTILE` now return `BIGINT`;
  `CUME_DIST` and `PERCENT_RANK` now return `DOUBLE`.
  (**This is a breaking change**.)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1947">CALCITE-1947</a>]  Add `TIME`/`TIMESTAMP` with local time zone types to optimizer
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1972">CALCITE-1972</a>]  Create `.sha512` and `.md5` digests for release artifacts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1941">CALCITE-1941</a>]  Refine interface `Schema#snapshot()`
  (**This is a breaking change**.)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1069">CALCITE-1069</a>]  In `Aggregate`, deprecate indicators, and allow `GROUPING` to be used as an aggregate function
  (**This is a breaking change**.)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1969">CALCITE-1969</a>]  Annotate user-defined functions as strict and semi-strict
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1945">CALCITE-1945</a>]  Make return types of `AVG`, `VARIANCE`, `STDDEV` and `COVAR` customizable via RelDataTypeSystem
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1966">CALCITE-1966</a>]  Allow normal views to act as materialization table (Christian Beikov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1953">CALCITE-1953</a>]  Rewrite `"NOT (x IS FALSE)" to "x IS NOT FALSE"; "x IS TRUE"` would be wrong
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1943">CALCITE-1943</a>]  Add back `NavigationExpander` and `NavigationReplacer` in `SqlValidatorImpl` (Dian Fu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1963">CALCITE-1963</a>]  Upgrade checkstyle, and fix code to comply
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1944">CALCITE-1944</a>]  Window function applied to sub-query that returns dynamic star gets wrong plan (Volodymyr Vysotskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1954">CALCITE-1954</a>]  Column from outer join should be null, whether or not it is aliased
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1959">CALCITE-1959</a>]  Reduce the amount of metadata and `tableName` calls in Druid (Zain Humayun)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1930">CALCITE-1930</a>]  Fix `AggregateExpandDistinctAggregatesRule` when there are multiple `AggregateCalls` referring to the same input
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1936">CALCITE-1936</a>]  Allow `ROUND()` and `TRUNCATE()` to take one operand, defaulting scale to 0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1931">CALCITE-1931</a>]  Change the return type of RANK and other aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1932">CALCITE-1932</a>]  `Project.getPermutation()` should return null if not a permutation (e.g. repeated `InputRef`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1925">CALCITE-1925</a>]  In `JaninoRelMetadataProvider`, cache null values (Ted Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1849">CALCITE-1849</a>]  Support `RexSubQuery` in `RelToSqlConverter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1909">CALCITE-1909</a>]  Output `rowType` of Match should include `PARTITION BY` and `ORDER BY` columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1929">CALCITE-1929</a>]  Deprecate class `RelDataTypeFactory.FieldInfoBuilder`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1895">CALCITE-1895</a>]  MSSQL's SUBSTRING operator has different syntax (Chris Baynes)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1919">CALCITE-1919</a>]  `NullPointerException` when target in `ReflectiveSchema` belongs to root package (Lim Chee Hau)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1907">CALCITE-1907</a>]  Table function with 1 column gives `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1841">CALCITE-1841</a>]  Create handlers for JDBC dialect-specific generated SQL (Chris Baynes)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1898">CALCITE-1898</a>]  `LIKE` must match '.' (period) literally
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1900">CALCITE-1900</a>]  Detect cyclic views and give useful error message
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1893">CALCITE-1893</a>]  Add MYSQL_5 conformance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1883">CALCITE-1883</a>]  `HepPlanner` should force garbage collect whenever a root registered (Ted Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1889">CALCITE-1889</a>]  Accept compound identifiers in `SqlValidatorUtil.checkIdentifierListForDuplicates()` (Rajeshbabu Chintaguntla)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1881">CALCITE-1881</a>]  Can't distinguish overloaded user-defined functions that have DATE and TIMESTAMP arguments (余启)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1803">CALCITE-1803</a>]  Push Project that follows Aggregate down to Druid (Junxian Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1828">CALCITE-1828</a>]  Push the FILTER clause into Druid as a Filtered Aggregator (Zain Humayun)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1871">CALCITE-1871</a>]  Nesting `LAST` within `PREV` is not parsed correctly for `MATCH_RECOGNIZE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1877">CALCITE-1877</a>]  Move the Pig test data files into target for the test runtime
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1815">CALCITE-1815</a>]  Switch Pig adapter to depend on avatica-core instead of full avatica
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1826">CALCITE-1826</a>]  Generate dialect-specific SQL for `FLOOR` operator when in a `GROUP BY` (Chris Baynes)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1842">CALCITE-1842</a>]  `Sort.computeSelfCost()`` calls `makeCost()`` with arguments in wrong order (Junxian Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1874">CALCITE-1874</a>]  In Frameworks, make `SqlToRelConverter` configurable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1873">CALCITE-1873</a>]  In a "GROUP BY ordinal" query, validator gives invalid "Expression is not being grouped" error if column has alias
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1833">CALCITE-1833</a>]  User-defined aggregate functions with more than one parameter (hzyuemeng1)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1860">CALCITE-1860</a>]  Duplicate null predicates cause `NullPointerException` in `RexUtil` (Ruidong Li)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1859">CALCITE-1859</a>]  NPE in validate method of `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1818">CALCITE-1818</a>]  Handle `SqlKind.DYNAMIC` (parameters) in `SqlImplementor` (Dylan Adams)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1856">CALCITE-1856</a>]  Add option `StructKind.PEEK_FIELDS_NO_EXPAND`, similar to `PEEK_FIELDS` but is not expanded in `"SELECT *"` (Shuyi Chen)

#### Web site and documentation
{: #site-1-14-0}

* Add committer Chris Baynes
* Add DataEngConf talk
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1901">CALCITE-1901</a>]  SQL reference should say that "ONLY" is required after "FETCH ... ROWS"

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.13.0">1.13.0</a> / 2017-06-20
{: #v1-13-0}

This release comes three months after 1.12.0. It includes more than 75 resolved issues, comprising
a large number of new features as well as general improvements and bug-fixes.

First, Calcite has been upgraded to use
<a href="https://issues.apache.org/jira/browse/CALCITE-1807">Avatica 1.10.0</a>,
which was recently released.

Moreover, Calcite core includes improvements which aim at making it more powerful, stable and robust.
In addition to numerous bux-fixes, we have implemented a
<a href="https://issues.apache.org/jira/browse/CALCITE-1731">new materialized view rewriting algorithm</a>
and <a href="https://issues.apache.org/jira/browse/CALCITE-1682">new metadata providers</a> which
should prove useful for data processing systems relying on Calcite.

In this release, we have also completed the work to
<a href="https://issues.apache.org/jira/browse/CALCITE-1570">support the `MATCH_RECOGNIZE` clause</a>
used in complex-event processing (CEP).

In addition, more progress has been made for the different adapters.
For instance, the Druid adapter now relies on
<a href="https://issues.apache.org/jira/browse/CALCITE-1771">Druid 0.10.0</a> and
it can generate more efficient plans where most of the computation can be pushed to Druid,
e.g., <a href="https://issues.apache.org/jira/browse/CALCITE-1707">using extraction functions</a>.

There is one minor but potentially breaking API change in
[<a href="https://issues.apache.org/jira/browse/CALCITE-1788">CALCITE-1788</a>]
\(Simplify handling of position in the parser\), requiring changes in the parameter
lists of parser extension methods.

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 1.7, 1.8, 9;
Guava versions 14.0 to 21.0;
Druid version 0.10.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-13-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1570">CALCITE-1570</a>]
  Add `MATCH_RECOGNIZE` operator, for event pattern-matching
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1647">CALCITE-1647</a>]
    Classifier and `match_number` syntax support for `MATCH_RECOGNIZE`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1646">CALCITE-1646</a>]
    Partition by and order by syntax support for `MATCH_RECOGNIZE` (Zhiqiang-He)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1645">CALCITE-1645</a>]
    Row per match syntax support for `MATCH_RECOGNIZE` (Zhiqiang-He)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1644">CALCITE-1644</a>]
    Subset clause syntax support for `MATCH_RECOGNIZE` (Zhiqiang-He)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1643">CALCITE-1643</a>]
    `AFTER MATCH` sub-clause of `MATCH_RECOGNIZE` clause (Zhiqiang-He)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1642">CALCITE-1642</a>]
    Support `MEASURES` clause in `MATCH_RECOGNIZE` (Zhiqiang-He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1853">CALCITE-1853</a>]
  Push Count distinct into Druid when approximate results are acceptable (Zain Humayun)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1829">CALCITE-1829</a>]
  Add `TIME`/`TIMESTAMP`/`DATE` datatype handling to `RexImplicationChecker`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1613">CALCITE-1613</a>]
  Implement `EXTRACT` for time unit `DOW`, `DOY`; and fix `CENTURY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1807">CALCITE-1807</a>]
  Upgrade to Avatica 1.10
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1802">CALCITE-1802</a>]
  Add post-aggregation step for Union in materialized view rewriting
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1795">CALCITE-1795</a>]
  Extend materialized view rewriting to produce rewritings using `Union` operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1797">CALCITE-1797</a>]
  Support view partial rewriting in aggregate materialized view rewriting
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1791">CALCITE-1791</a>]
  Support view partial rewriting in join materialized view rewriting
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1731">CALCITE-1731</a>]
  Rewriting of queries using materialized views with joins and aggregates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1780">CALCITE-1780</a>]
  Add `required Order` and `requiresOver` parameters to the constructor of `SqlUserDefinedAggregate Function` (SunJincheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1306">CALCITE-1306</a>]
  Allow `GROUP BY` and `HAVING` to reference `SELECT` expressions by ordinal and alias (Rajeshbabu Chintaguntla)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1781">CALCITE-1781</a>]
  Allow expression in `CUBE` and `ROLLUP`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1771">CALCITE-1771</a>]
  Upgrade to Druid 0.10.0 (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1772">CALCITE-1772</a>]
  Add a hook to allow `RelNode` expressions to be executed by JDBC driver
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1766">CALCITE-1766</a>]
  Support system functions having no args with parenthesis too (Ankit Singhal)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1760">CALCITE-1760</a>]
  Implement utility method to identify lossless casts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1682">CALCITE-1682</a>]
  New metadata providers for expression column origin and all predicates in plan
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1753">CALCITE-1753</a>]
  Push expressions into null-generating side of a join if they are "strong" (null-preserving)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1759">CALCITE-1759</a>]
  Add SQL:2014 reserved words to parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-476">CALCITE-476</a>]
  Support distinct aggregates in window functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1738">CALCITE-1738</a>]
  Support `CAST` of literal values in filters pushed to Druid (Remus Rusanu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1758">CALCITE-1758</a>]
  Push to Druid `OrderBy`/`Limit` operation over time dimension and additional columns (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1707">CALCITE-1707</a>]
  Push `Extraction` filter on `Year`/`Month`/`Day` to druid (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1725">CALCITE-1725</a>]
  Push project aggregate of time extract to druid (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1747">CALCITE-1747</a>]
  `RelMdColumnUniqueness` for `HepRelVertex`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1749">CALCITE-1749</a>]
  Push filter conditions partially into Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1730">CALCITE-1730</a>]
  Upgrade Druid to 0.9.2 (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1702">CALCITE-1702</a>]
  Support extended columns in DML (Kevin Liew)

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-13-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1855">CALCITE-1855</a>]
  Fix float values in Cassandra adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1848">CALCITE-1848</a>]
  Rename MySource to FileSource (Darion Yaphet)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1852">CALCITE-1852</a>]
  Fix for `UnionMergeRule` to deal correctly with `EXCEPT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1850">CALCITE-1850</a>]
  Extend `UnionMergeRule` to deal with more than 2 branches (Pengcheng Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1805">CALCITE-1805</a>]
  Druid adapter incorrectly pushes down `COUNT(c)`; Druid only supports `COUNT(*)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1846">CALCITE-1846</a>]
  Metadata pulled up predicates should skip non-deterministic calls (Ted Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1819">CALCITE-1819</a>]
  Druid Adapter does not push the boolean operator `<>` as a filter correctly (Zain Humayun)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1798">CALCITE-1798</a>]
  In JDBC adapter, generate dialect-specific SQL for `FLOOR` operator (Chris Baynes)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1812">CALCITE-1812</a>]
  Provide `RelMetadataQuery` from planner to rules and invalidate in `transformTo` (Remus Rusanu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1804">CALCITE-1804</a>]
  Cannot assign `NOT NULL` array to `NULLABLE` array (Ankit Singhal)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1810">CALCITE-1810</a>]
  Allow `NULL` for `ARRAY` constructor (Ankit Singhal)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1830">CALCITE-1830</a>]
  `ProcessBuilder` is security sensitive; move it to test suite to prevent accidents
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1816">CALCITE-1816</a>]
  `JaninoRelMetadataProvider` generated classes leak ACTIVE nodes on exception (Remus Rusanu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1690">CALCITE-1690</a>]
  Calcite timestamp literals cannot express precision above millisecond, `TIMESTAMP(3)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1664">CALCITE-1664</a>]
  `CAST(<string> as TIMESTAMP)` adds part of sub-second fraction to the value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1742">CALCITE-1742</a>]
  Create a read-consistent view of CalciteSchema for each statement compilation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1800">CALCITE-1800</a>]
  JDBC adapter fails on query with `UNION` in `FROM` clause (Viktor Batytskyi, Minji Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1788">CALCITE-1788</a>]
  Simplify handling of position in the parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1782">CALCITE-1782</a>]
  `AggregateExpandDistinctAggregatesRule` should work on `Aggregate` instead of `LogicalAggregate` (Haohui Mai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1293">CALCITE-1293</a>]
  Bad code generated when argument to `COUNT(DISTINCT)` is a `GROUP BY` column
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1770">CALCITE-1770</a>]
  `CAST(NULL AS ...)` gives NPE (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1777">CALCITE-1777</a>]
  `WHERE FALSE` causes `AssertionError` (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1778">CALCITE-1778</a>]
  Query with `WHERE CASE` throws `AssertionError` "Cast for just nullability not allowed"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1773">CALCITE-1773</a>]
  Add Test sql validator test for Pattern skip syntax in `MATCH_RECOGNIZE` (Zhiqiang-He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1761">CALCITE-1761</a>]
  `TUMBLE`/`HOP`/`SESSION_START`/`END` do not resolve time field correctly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1765">CALCITE-1765</a>]
  Druid adapter fail when the extract granularity is not supported (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1767">CALCITE-1767</a>]
  Fix join/aggregate rewriting rule when same table is referenced more than once
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1764">CALCITE-1764</a>]
  Adding sort ordering type for druid sort json field (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-715">CALCITE-715</a>]
  Add `PERIOD` type constructor and period operators (`CONTAINS`, `PRECEDES`, etc.)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1456">CALCITE-1456</a>]
  Change `SubstitutionVisitor` to use generic `RelBuilder` instead of Logical instances of the operators when possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1763">CALCITE-1763</a>]
  Recognize lossless casts in join/aggregate materialized view rewriting rule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1639">CALCITE-1639</a>]
  `TIMESTAMPADD(MONTH, ...)` should return last day of month if the day overflows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1754">CALCITE-1754</a>]
  In Csv adapter, convert `DATE` and `TIME` values to `int`, and `TIMESTAMP` values to `long` (Hongbin Ma)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1751">CALCITE-1751</a>]
  `PigRelBuilderStyleTest` test cases are flapping
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1750">CALCITE-1750</a>]
  Fix unit test failures when the path to the repository contains spaces
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1724">CALCITE-1724</a>]
  Wrong comparison for floats/double type in Druid (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1734">CALCITE-1734</a>]
  Select query result not parsed correctly with druid 0.9.2 (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1732">CALCITE-1732</a>]
  `IndexOutOfBoundsException` when using `LATERAL TABLE` with more than one field (Godfrey He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1722">CALCITE-1722</a>]
  Druid adapter uses un-scaled value of `DECIMAL` literals (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1723">CALCITE-1723</a>]
  Match `DruidProjectFilterTransposeRule` against `DruidQuery` (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1714">CALCITE-1714</a>]
  Do not push group by on druid metrics fields (Slim Bouguerra)

#### Web site and documentation
{: #site-1-13-0}

* Michael Mior joins PMC
* Add 3 new committers (Zhiqiang-He, Kevin Liew, Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1854">CALCITE-1854</a>]
  Fix value range of TINYINT in documentation (James Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1827">CALCITE-1827</a>]
  Document `TIMESTAMPADD`, `TIMESTAMPDIFF` functions (SunJincheng)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1796">CALCITE-1796</a>]
  Update materialized views documentation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1566">CALCITE-1566</a>]
  Better documentation on the use of materialized views


## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.12.0">1.12.0</a> / 2017-03-24
{: #v1-12-0}

[Features of note](../news/2017/03/24/release-1.12.0) this release are
JDK 9 support,
the new file/web and Apache Pig adapters,
general improvements to the Druid adapter,
more helpful error messages if you get a table or column name wrong,
improved the plans for correlated sub-queries,
support for `TUMBLE`, `HOP` and `SESSION` window functions in streaming and regular queries,
experimental support for `MATCH_RECOGNIZE` clause for complex-event processing (CEP),
several new built-in functions to comply with the ODBC/JDBC standard.

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 1.7, 1.8, 9;
Guava versions 14.0 to 21.0;
Druid version 0.9.1.1;
other software versions as specified in `pom.xml`.

### New features
{: #new-features-1-12-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1666">CALCITE-1666</a>]
  Support for modifiable views with extended columns (Kevin Liew)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1655">CALCITE-1655</a>]
  Druid adapter: add `IN` filter (Slim Bouguerra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1641">CALCITE-1641</a>]
  Add parser and validator support for `MATCH_RECOGNIZE`, a new clause for
  complex-event processing (CEP) (Zhiqiang-He)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1686">CALCITE-1686</a>]
    Only allow `FINAL` and other functions inside `MATCH_RECOGNIZE` (Zhiqiang-He)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1689">CALCITE-1689</a>]
    Remove `PATTERN_DEFINE_AS` in SqlStdOperatorTable; `MATCH_RECOGNIZE` now uses
    `AS` (Zhiqiang-He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1668">CALCITE-1668</a>]
  Simplify `1 = 1` to `TRUE`, `1 > 2` to `FALSE` (Kevin Risden)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1598">CALCITE-1598</a>]
  Pig adapter (Eli Levine)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1661">CALCITE-1661</a>]
  Druid adapter: Support aggregation functions on `DECIMAL` columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1615">CALCITE-1615</a>]
  Support `HOP` and `SESSION` functions in the `GROUP BY` clause
  (Julian Hyde and Haohui Mai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1494">CALCITE-1494</a>]
  More efficient plan for correlated sub-queries, omitting value-generating
  scans where possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1638">CALCITE-1638</a>]
  Simplify `$x = $x` to `$x is not null`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-884">CALCITE-884</a>]
  File adapter (Henry Olson)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1704">CALCITE-1704</a>]
    Execute queries on CSV files using simple `sqlline` command
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1676">CALCITE-1676</a>]
    Scan directory for .csv, .json and .gz files
  * Allow multiple Calcite columns to be derived from one HTML column,
    e.g. Location &rarr; Lat, Lon
  * Improved pattern match: added `matchSeq` to allow selection of
    <i>n</i>th match
  * Add replace patterns to cell parsing logic
  * Add handling for tables without `<TH>` elements
  * Unit tests using local files (URL tests are contingent on network
    access)
  * Ability to parse HTML, CSV and JSON from local files
  * Combine the <a href="https://github.com/HenryOlson/optiq-web">optiq-web</a>
    project with code from the
    <a href="{{ site.apiroot }}/org/apache/calcite/adapter/csv/package-summary.html">CSV adapter</a>
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1652">CALCITE-1652</a>]
  Allow `GROUPING` function to have multiple arguments, like `GROUPING_ID`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1634">CALCITE-1634</a>]
  Make `RelBuilder.distinct` no-op if input is already distinct; use it in
  `RelDecorrelator`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1635">CALCITE-1635</a>]
  Add `MinRowCount` metadata
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1628">CALCITE-1628</a>]
  Add an alternative match pattern for `SemiJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1618">CALCITE-1618</a>]
  `SortProjectTransposeRule` should check for monotonicity preserving `CAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1510">CALCITE-1510</a>]
  In `INSERT`/`UPSERT` without an explicit target column list, allow fewer source
  columns than table (Kevin Liew)
  * Check for default value only when target field is null
    (Rajeshbabu Chintaguntla)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1603">CALCITE-1603</a>]
  Support `TUMBLE` window function in the `GROUP BY` clause (Julian Hyde and
  Haohui Mai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1606">CALCITE-1606</a>]
  Add datetime scalar functions (Laurent Goujon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1604">CALCITE-1604</a>]
  Add JDBC/ODBC scalar functions `DATABASE`, `IFNULL`, `USER` (Laurent Goujon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1549">CALCITE-1549</a>]
  More helpful error message when schema, table or column not found
* [<a href="https://issues.apache.org/jira/browse/CALCITE-420">CALCITE-420</a>]
  Add `REPLACE` function, callable with and without JDBC escape syntax (Riccardo
  Tommasini)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1557">CALCITE-1557</a>]
  Add numeric scalar functions (Laurent Goujon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1258">CALCITE-1258</a>]
  JDK9

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-12-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1716">CALCITE-1716</a>]
  Fix Cassandra integration tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1715">CALCITE-1715</a>]
  Downgrade to Guava 19.0 to fix Cassandra incompatibility
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1706">CALCITE-1706</a>]
  Disable `DruidAggregateFilterTransposeRule`, because it causes fine-grained
  aggregations to be pushed to Druid
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1695">CALCITE-1695</a>]
  Add class `RexSimplify`, providing an explicit `RexExecutor` for methods to
  simplify `RexNode`s
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1694">CALCITE-1694</a>]
  Pig adapter: Use the shaded Avatica dependency instead
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1561">CALCITE-1561</a>]
  Make `PigTest` cluster aware of data files; hopefully this will prevent
  intermittent test failures (Eli Levine)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1696">CALCITE-1696</a>]
  Support `RexLocalRef` for `EXPLAIN PLAN AS JSON`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1683">CALCITE-1683</a>]
  Druid-specific rules to transpose `Filter` with other relations
  (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1684">CALCITE-1684</a>]
  Change default precision of `VARCHAR` and `VARBINARY` types from 1 to
  "unspecified" (Kevin Liew)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1691">CALCITE-1691</a>]
  `ClassCastException` in `RelOptUtil.containsNullableFields`, attempting to
  convert executor to `RexExecutorImpl`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1688">CALCITE-1688</a>]
  Infinite loop during materialization substitution if query contains `Union`,
  `Minus` or `Intersect`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1665">CALCITE-1665</a>]
  `HAVING` support in `RelToSqlConverter` (Zhiqiang He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1673">CALCITE-1673</a>]
  In CSV adapter, query with `ORDER BY` or `GROUP BY` on `TIMESTAMP` column
  throws CompileException (Gangadhar Kairi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1674">CALCITE-1674</a>]
  `LIKE` does not match value that contains newline (Mark Payne)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1675">CALCITE-1675</a>]
  Two-level column name cannot be resolved in `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1667">CALCITE-1667</a>]
  Forbid calls to JDK APIs that use the default locale, time zone or character
  set
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1656">CALCITE-1656</a>]
  Improve cost function in `DruidQuery` to encourage early column pruning
  (Nishant Bangarwa)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1664">CALCITE-1664</a>]
  `CAST('<string>' as TIMESTAMP)` wrongly adds part of sub-second fraction to the
  value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1659">CALCITE-1659</a>]
  Simplifying `CAST('YYYY-MM-DD hh:mm:ss.SSS' as TIMESTAMP)` should round the
  sub-second fraction (Remus Rusanu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1439">CALCITE-1439</a>]
  Handle errors during constant reduction
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1653">CALCITE-1653</a>]
  Pass an expression executor to `RexUtil.simplify` for constant reduction (Remus
  Rusanu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1601">CALCITE-1601</a>]
  `DateRangeRules` loses OR filters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1637">CALCITE-1637</a>]
  Add mutable equivalents for all relational expressions (e.g. `MutableFilter`)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1621">CALCITE-1621</a>]
  Add a cast around the NULL literal in aggregate rules (Anton Mushin)
  * Add `RexBuilder.makeNullLiteral(RelDataType)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1649">CALCITE-1649</a>]
  Data type mismatch in `EnumerableMergeJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1636">CALCITE-1636</a>]
  JDBC adapter generates wrong SQL for self join with sub-query (Zhiqiang-He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1633">CALCITE-1633</a>]
  In plans, output `Correlate.joinType` attribute in lower-case, same as
  `Join.joinType`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1632">CALCITE-1632</a>]
  Return type of "datetime + interval" expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-365">CALCITE-365</a>]
  `AssertionError` while translating query with `WITH` and correlated sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1623">CALCITE-1623</a>]
  Make sure `DATE`, `TIME` and `TIMESTAMP` literals have `Calendar` with GMT
  timezone
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1619">CALCITE-1619</a>]
  `CAST` is ignored by rules pushing operators into `DruidQuery`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1617">CALCITE-1617</a>]
  Druid adapter: Send timestamp literals to Druid as local time, not UTC
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1500">CALCITE-1500</a>]
  Decouple materialization and lattice substitution from `VolcanoPlanner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1589">CALCITE-1589</a>]
  Druid adapter: `timeseries` query shows all days, even if no data
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1572">CALCITE-1572</a>]
  `JdbcSchema` throws exception when detecting nullable columns (Wu Xiang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1610">CALCITE-1610</a>]
  `RelBuilder` sort-combining optimization treats aliases incorrectly (Jess
  Balint)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1595">CALCITE-1595</a>]
  `RelBuilder.call` throws `NullPointerException` if argument types are invalid
  (Jess Balint)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1602">CALCITE-1602</a>]
  Remove uses of deprecated APIs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1569">CALCITE-1569</a>]
  Code generation for fields of type `java.sql.Date` (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1582">CALCITE-1582</a>]
  `RelToSqlConverter` doesn't handle cartesian join (Jess Balint)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1597">CALCITE-1597</a>]
  Obsolete `Util.newInternal`, `.pre`, `.post`, `.permAssert` and
  `Throwables.propagate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1586">CALCITE-1586</a>]
  JDBC adapter generates wrong SQL if `UNION` has more than two inputs (Zhiqiang
  He)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1535">CALCITE-1535</a>]
  Give error if column referenced in `ORDER BY` is ambiguous (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1594">CALCITE-1594</a>]
  `ConventionTraitDef.getConversionData()` is not thread-safe
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1577">CALCITE-1577</a>]
  Druid adapter: Incorrect result - limit on timestamp disappears
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1587">CALCITE-1587</a>]
  Druid adapter: `topN` query returns approximate results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1578">CALCITE-1578</a>]
  Druid adapter: wrong semantics of `topN` query limit with granularity
* Druid adapter: Add `enum Granularity`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1592">CALCITE-1592</a>]
  `SqlToRelConverter` throws `UnsupportedOperationException` if query has
  `NOT ... NOT IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1590">CALCITE-1590</a>]
  Support Guava version 21.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1575">CALCITE-1575</a>]
  Literals may lose precision during expression reduction
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1546">CALCITE-1546</a>]
  Wrong plan for `NOT IN` sub-queries with disjunction
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1574">CALCITE-1574</a>]
  Memory leak in maven
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1571">CALCITE-1571</a>]
  Could not resolve view with `SimpleCalciteSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1558">CALCITE-1558</a>]
  `AggregateExpandDistinctAggregatesRule` gets field mapping wrong if group key
  is used in aggregate function (Zhenghua Gao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1562">CALCITE-1562</a>]
  Update jsr305 from 1.3.9 to 3.0.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1563">CALCITE-1563</a>]
  In case-insensitive connection, non-existent tables use alphabetically
  preceding table
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1544">CALCITE-1544</a>]
  `AggregateJoinTransposeRule` fails to preserve row type (Kurt Young)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1543">CALCITE-1543</a>]
  Correlated scalar sub-query with multiple aggregates gives `AssertionError`
  (Kurt Young)

#### Web site and documentation
{: #site-1-12-0}

* Maryann Xue joins PMC
* Add 3 new committers (Gian Merlino, Jess Balint, Laurent Goujon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1657">CALCITE-1657</a>]
  Release Calcite 1.12.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1677">CALCITE-1677</a>]
  Replace duplicate avatica docs with a redirect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1685">CALCITE-1685</a>]
  Site: `defaultNullCollation` key listed as `materializationsEnabled`
  (Kevin Liew)
* Add MapD to <a href="{{ site.baseurl }}/docs/powered_by.html">Powered by
  Calcite</a> page (Todd Mostak)
* Diagram of logos of projects and products powered by Calcite
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1622">CALCITE-1622</a>]
  Bugs in website example code (Damjan Jovanovic)

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.11.0">1.11.0</a> / 2017-01-09
{: #v1-11-0}

Nearly three months after the previous release, there is a long list
of improvements and bug-fixes, many of them making planner rules
smarter.

Several adapters have improvements:

* The JDBC adapter can now push down DML (`INSERT`, `UPDATE`, `DELETE`),
  windowed aggregates (`OVER`), `IS NULL` and `IS NOT NULL` operators.
* The Cassandra adapter now supports authentication.
* Several key bug-fixes in the Druid adapter.

For correlated and uncorrelated sub-queries, we generate more
efficient plans (for example, in some correlated queries we no longer
require a sub-query to generate the values of the correlating
variable), can now handle multiple correlations, and have also fixed a
few correctness bugs.

New SQL syntax:

* `CROSS APPLY` and `OUTER APPLY`;
* `MINUS` as a synonym for `EXCEPT`;
* an `AS JSON` option for the `EXPLAIN` command;
* compound identifiers in the target list of `INSERT`, allowing you to
  insert into individual fields of record-valued columns (or column
  families if you are using the Apache Phoenix adapter).

A variety of new and extended built-in functions: `CONVERT`, `LTRIM`,
`RTRIM`, 3-parameter `LOCATE` and `POSITION`, `RAND`, `RAND_INTEGER`,
and `SUBSTRING` applied to binary types.

There are minor but potentially breaking API changes in
[<a href="https://issues.apache.org/jira/browse/CALCITE-1519">CALCITE-1519</a>]
\(interface `SubqueryConverter` becomes `SubQueryConverter` and some
similar changes in the case of classes and methods\) and
[<a href="https://issues.apache.org/jira/browse/CALCITE-1530">CALCITE-1530</a>]
\(rename `Shuttle` to `Visitor`, and create a new class `Visitor<R>`\).
See the cases for more details.

Compatibility: This release is tested
on Linux, macOS, Microsoft Windows;
using Oracle JDK 1.7, 1.8;
Guava versions 14.0 to 19.0;
Druid version 0.9.1.1;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-11-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1551">CALCITE-1551</a>]
  Preserve alias in `RelBuilder.project` (Jess Balint)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1552">CALCITE-1552</a>]
  Add `RAND` function, returning `DOUBLE` values in the range 0..1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1414">CALCITE-1414</a>]
  Add `RAND_INTEGER` function, which returns a random integer modulo N (Julian
  Feinauer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1540">CALCITE-1540</a>]
  Support multiple columns in `PARTITION BY` clause of window function
  (Hongbin Ma)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1534">CALCITE-1534</a>]
  Allow compound identifiers in `INSERT` target column list
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1529">CALCITE-1529</a>]
  Support `CREATE TABLE` in tests (and only in tests)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1527">CALCITE-1527</a>]
  Support DML in the JDBC adapter (Christian Tzolov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1523">CALCITE-1523</a>]
  In `RelBuilder`, add `field` method to reference input to join by alias (Jess
  Balint)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1524">CALCITE-1524</a>]
  Add a project to the planner root so that rules know which output fields are
  used
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1425">CALCITE-1425</a>]
  Support two-level column structure in `INSERT`/`UPDATE`/`MERGE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1472">CALCITE-1472</a>]
  Support `CROSS`/`OUTER APPLY` syntax (Jark Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1506">CALCITE-1506</a>]
  Push `OVER` clause to underlying SQL via JDBC adapter (Christian Tzolov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1509">CALCITE-1509</a>]
  Allow overriding the convertlet table in CalcitePrepareImpl (Gian Merlino)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1483">CALCITE-1483</a>]
  Generate simpler logic for `NOT IN` if we can deduce that the key is never null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1497">CALCITE-1497</a>]
  Infer `IS NOT NULL`, and project predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1489">CALCITE-1489</a>]
  Add rule, `AggregateValuesRule`, that applies to an `Aggregate` on an empty
  relation (Gian Merlino)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1447">CALCITE-1447</a>]
  Implement `INTERSECT DISTINCT` by rewriting to `UNION ALL` and counting
  (Pengcheng Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1389">CALCITE-1389</a>]
  Add a rewrite rule to use materialized views with joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1125">CALCITE-1125</a>]
  `MINUS` as a synonym for `EXCEPT` (enabled in Oracle10 conformance)
  (Chandni Singh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1453">CALCITE-1453</a>]
  Support `ANY` type with binary comparison and arithmetic operators
  (Jungtaek Lim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1444">CALCITE-1444</a>]
  Add `CONVERT` function (Laurent Goujon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1448">CALCITE-1448</a>]
  Add rules to flatten and prune `Intersect` and `Minus`;
  flatten set-operators if the top is `DISTINCT` and bottom is `ALL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1426">CALCITE-1426</a>]
  Support customized star expansion in `Table`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1454">CALCITE-1454</a>]
  Allow custom implementations of `SqlConformance`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1417">CALCITE-1417</a>]
  In `RelBuilder`, simplify "CAST(literal TO type)" to a literal when possible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1443">CALCITE-1443</a>]
  Add authentication support in Cassandra adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1404">CALCITE-1404</a>]
  Implement `FILTER` on aggregate functions in `Interpreter`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1418">CALCITE-1418</a>]
  Implement `SUBSTRING` function for `BINARY` and `VARBINARY` (Jungtaek Lim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1422">CALCITE-1422</a>]
  In JDBC adapter, allow `IS NULL` and `IS NOT NULL` operators in generated SQL
  join condition (Viktor Batytskyi)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1419">CALCITE-1419</a>]
  Implement JDBC functions: `LTRIM`, `RTRIM` and 3-parameter `LOCATE` and
  `POSITION` (Jungtaek Lim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-917">CALCITE-917</a>]
  Add `AS JSON` as output option for `EXPLAIN`

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-11-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1559">CALCITE-1559</a>]
  Convert example models to stricter JSON
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1560">CALCITE-1560</a>]
  Remove `avatica` directory from `sqlline`'s class path
* Remove non-ASCII characters from Java source files
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1511">CALCITE-1511</a>]
  Decorrelation fails if query has more than one `EXISTS` in `WHERE` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1555">CALCITE-1555</a>]
  Improve `RelNode` validation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1548">CALCITE-1548</a>]
  Instantiate function objects once per query
* Add lock to `JdbcAdapterTest`, to ensure that tests that modify data run in
  series
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1519">CALCITE-1519</a>]
  Standardize on "sub-query" rather than "subquery" in class names and comments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1493">CALCITE-1493</a>]
  Wrong plan for `NOT IN` correlated queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1526">CALCITE-1526</a>]
  Use `Strong` to infer whether a predicate's inputs may be null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1530">CALCITE-1530</a>]
  Create a visitor to traverse linq4j expressions without mutating them, and
  rename `Visitor` to `Shuttle`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1507">CALCITE-1507</a>]
  `OFFSET` cannot be pushed through a `JOIN` if the non-preserved side of outer
  join is not count-preserving
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1522">CALCITE-1522</a>]
  Fix error message for `SetOp` with incompatible args (Jess Balint)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1532">CALCITE-1532</a>]
  In `HttpUtils`, don't log HTTP requests; they may contain user name, password
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1037">CALCITE-1037</a>]
  Column uniqueness is calculated incorrectly for `Correlate` (Alexey Makhmutov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1495">CALCITE-1495</a>]
  `SemiJoinRule` should not apply to `RIGHT` and `FULL JOIN`, and should strip
  `LEFT JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1516">CALCITE-1516</a>]
  Upgrade `hydromatic-resource-maven-plugin`, and re-work `SaffronProperties`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1498">CALCITE-1498</a>]
  Avoid `LIMIT` with trivial `ORDER BY` being pushed through `JOIN` endlessly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1501">CALCITE-1501</a>]
  `EnumerableUnion` should use array comparator when row format is `ARRAY` (Dayue
  Gao)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1502">CALCITE-1502</a>]
  `AssertionError` in `ReduceExpressionsRule` when `CASE` is used with optional
  value and literal (Serhii Harnyk)
* Cosmetic changes, and deprecate some methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1486">CALCITE-1486</a>]
  Invalid "Invalid literal" error for complex expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1488">CALCITE-1488</a>]
  `ValuesReduceRule` should ignore empty `Values`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1384">CALCITE-1384</a>]
  Extension point for `ALTER` statements (Gabriel Reid)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1484">CALCITE-1484</a>]
  Upgrade Apache parent POM to version 18
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1482">CALCITE-1482</a>]
  Fix leak on CassandraSchema creation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1479">CALCITE-1479</a>]
  `AssertionError` in `ReduceExpressionsRule` on multi-column `IN` sub-query
  (Gian Merlino)
* Upgrade `Quidem`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1416">CALCITE-1416</a>]
  Make classes implement `AutoCloseable` where possible (Chinmay Kolhatkar)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1474">CALCITE-1474</a>]
  Upgrade `aggdesigner`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1270">CALCITE-1270</a>]
  Upgrade to `avatica-1.9`, `sqlline-1.2.0`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1461">CALCITE-1461</a>]
  Hard-coded class name in `JaninoRelMetadataProvider` breaks shading (Jark Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1465">CALCITE-1465</a>]
  Store constants as a derived field in `RelOptPredicateList`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1429">CALCITE-1429</a>]
  Druid adapter must send `fromNext` when requesting rows from Druid (Jiarong
  Wei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1430">CALCITE-1430</a>]
  In Druid adapter, `pagingIdentifiers` might have more than one value (Jiarong
  Wei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1442">CALCITE-1442</a>]
  Interval fractional second precision returns wrong value (Laurent Goujon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1434">CALCITE-1434</a>]
  User-defined aggregate function that uses a generic interface (Arun Mahadevan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1431">CALCITE-1431</a>]
  `RelDataTypeFactoryImpl.copyType()` did not copy `StructKind`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1424">CALCITE-1424</a>]
  Druid type is called `FLOAT`, not `DOUBLE` (Jiarong Wei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1415">CALCITE-1415</a>]
  Add sub-query support for RelStructuredTypeFlattener

#### Web site and documentation
{: #site-1-11-0}

* Change PMC chair
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1459">CALCITE-1459</a>]
  Add Apache Apex to "Powered By" page (Chinmay Kolhatkar)

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.10.0">1.10.0</a> / 2016-10-12
{: #v1-10-0}

This release comes shortly after 1.9.0. It includes mainly bug-fixes for the core and
Druid adapter. For the latest, we fixed an
<a href="https://issues.apache.org/jira/browse/CALCITE-1403">important issue</a> that
prevented us from handling consistently time dimensions in different time zones.

Compatibility: This release is tested
on Linux, Mac OS X, Microsoft Windows;
using Oracle JDK 1.7, 1.8;
Guava versions 14.0 to 19.0;
Druid version 0.9.1.1;
other software versions as specified in `pom.xml`.

#### New feature
{: #new-features-1-10-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1374">CALCITE-1374</a>]
  Support operator `!=` as an alternative to `<>`

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-10-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1378">CALCITE-1378</a>]
  `ArrayIndexOutOfBoundsException` in sql-to-rel conversion for two-level columns
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1379">CALCITE-1379</a>]
  When expanding `STAR`, expand sub-fields in `RecordType` columns of `StructKind.PEEK_FIELDS` and `StructKind.PEEK_FIELDS_DEFAULT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1381">CALCITE-1381</a>]
  Function quantifier should be retained in a cloned Sql call (zhengdong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1386">CALCITE-1386</a>]
  `ITEM` operator ignores the value type of the collection, assigns to Object variable (Jungtaek Lim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1392">CALCITE-1392</a>]
  Druid default time column not properly recognized
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1394">CALCITE-1394</a>]
  Using `CoreMatchers.containsString` causes javadoc errors
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1396">CALCITE-1396</a>]
  `isDeterministic` only explores top `RexCall`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1397">CALCITE-1397</a>]
  `ClassCastException` in `FilterReduceExpressionsRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1398">CALCITE-1398</a>]
  Change visibility of `RelFieldTrimmer` utility methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1400">CALCITE-1400</a>]
  `AggregatePullUpConstantsRule` might adjust aggregation function parameters indices wrongly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1402">CALCITE-1402</a>]
  Druid Filter translation incorrect if input reference is in RHS of comparison
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1403">CALCITE-1403</a>]
  `DruidAdapterIT` broken
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1420">CALCITE-1420</a>]
  Allow Calcite JDBC Driver minor version to be greater than 9

#### Web site and documentation
{: #site-1-10-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1393">CALCITE-1393</a>]
  Exclude packages `org.apache.calcite.benchmarks.generated`, `org.openjdk.jmh` from javadoc

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.9.0">1.9.0</a> / 2016-09-22
{: #v1-9-0}

This release includes extensions and fixes for the Druid adapter. New features were
added, such as the capability to
<a href="https://issues.apache.org/jira/browse/CALCITE-1357">recognize and translate Timeseries and TopN Druid queries</a>.
Moreover, this release contains multiple bug-fixes over the initial implementation of the
adapter. It is worth mentioning that most of these fixes were contributed by Druid developers,
which demonstrates the good reception of the adapter by that community.

We have added new SQL features too, e.g.,
<a href="https://issues.apache.org/jira/browse/CALCITE-1309">support for `LATERAL TABLE`</a>.
There are multiple interesting extensions to the planner rules that should contribute to
obtain better plans, such as
<a href="https://issues.apache.org/jira/browse/CALCITE-1288">avoiding doing the same join twice</a>
in the presence of `COUNT DISTINCT`, or being able to
<a href="https://issues.apache.org/jira/browse/CALCITE-1220">simplify the expressions</a>
in the plan further. In addition, we implemented a rule to
<a href="https://issues.apache.org/jira/browse/CALCITE-1334">convert predicates on `EXTRACT` function calls into date ranges</a>.
The rule is not specific to Druid; however, in principle, it will be useful to identify
filter conditions on the time dimension of Druid data sources.

Finally, the release includes more than thirty bug-fixes, minor enhancements and internal
changes to planner rules and APIs.

Compatibility: This release is tested
on Linux, Mac OS X, Microsoft Windows;
using Oracle JDK 1.7, 1.8;
Guava versions 14.0 to 19.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1208">CALCITE-1208</a>]
  Improve two-level column structure handling
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1227">CALCITE-1227</a>]
  Add streaming CSV table (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1309">CALCITE-1309</a>]
  Support `LATERAL TABLE` (Jark Wu)

#### Druid adapter
{: #druid-adapter-1-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1292">CALCITE-1292</a>]
  Druid metadata query is very slow (Michael Spector)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1324">CALCITE-1324</a>]
  Druid metadata query throws exception if there are non-standard aggregators (Martin Karlsch)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1343">CALCITE-1343</a>]
  Broken Druid query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1348">CALCITE-1348</a>]
  In Druid adapter, adjust how `SegmentMetadataQuery` is used to detect types (Gian Merlino)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1357">CALCITE-1357</a>]
  Recognize Druid `Timeseries` and `TopN` queries in `DruidQuery`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1358">CALCITE-1358</a>]
  Push filters on time dimension to Druid

#### Planner rules
{: #planner-rules-1-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1220">CALCITE-1220</a>]
  Further extend simplify for reducing expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1288">CALCITE-1288</a>]
  Avoid doing the same join twice if count(distinct) exists (Gautam Parai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1289">CALCITE-1289</a>]
  `RexUtil.simplifyCase()` should account for nullability
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1290">CALCITE-1290</a>]
  When converting to CNF, fail if the expression size exceeds a threshold
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1334">CALCITE-1334</a>]
  Convert predicates on `EXTRACT` function calls into date ranges
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1342">CALCITE-1342</a>]
  `ProjectPusher` should use rel factories when creating new rels, e.g. project/filter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1365">CALCITE-1365</a>]
  Introduce `UnionPullUpConstantsRule`

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-30">CALCITE-30</a>]
  Implement `Statement.cancel` method
* [<a href="https://issues.apache.org/jira/browse/CALCITE-308">CALCITE-308</a>]
  Wrong result when using `DATE`+`INTERVAL` arithmetics
* [<a href="https://issues.apache.org/jira/browse/CALCITE-319">CALCITE-319</a>]
  Table aliases should follow case-sensitivity policy
* [<a href="https://issues.apache.org/jira/browse/CALCITE-528">CALCITE-528</a>]
  Creating output row type of a Join does not obey case-sensitivity flags
* [<a href="https://issues.apache.org/jira/browse/CALCITE-991">CALCITE-991</a>]
  Create separate `SqlFunctionCategory` values for table functions and macros (Julien Le Dem)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1043">CALCITE-1043</a>]
  `RexOptUtil` does not support function table other than `SqlStdOperatorTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1095">CALCITE-1095</a>]
  `NOT` precedence
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1148">CALCITE-1148</a>]
  Trait conversion broken for `RelTraits` other than `Convention`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1278">CALCITE-1278</a>]
  CalciteSignature's ColumnMetaData for `DELETE` should be same as `INSERT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1283">CALCITE-1283</a>]
  Nullability incorrectly assigned in `SqlTypeFactory.leastRestrictiveSqlType()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1284">CALCITE-1284</a>]
  Move `Quidem` tests from `JdbcTest` into their own class
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1297">CALCITE-1297</a>]
  `RelBuilder` should rename fields without creating an identity Project (Jark Wu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1302">CALCITE-1302</a>]
  Create `SqlTypeName` values for each interval range, e.g. `YEAR_MONTH`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1305">CALCITE-1305</a>]
  Case-insensitive table aliases and `GROUP BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1310">CALCITE-1310</a>]
  Infer type of arguments to `BETWEEN` operator (Yiming Liu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1312">CALCITE-1312</a>]
  Return type of `TIMESTAMP_ADD` applied to a `DATE` should be `TIMESTAMP` if unit is smaller than `DAY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1313">CALCITE-1313</a>]
  Validator should derive type of expression in `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1314">CALCITE-1314</a>]
  Intermittent failure in `SqlParserTest.testGenerateKeyWords`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1321">CALCITE-1321</a>]
  In-list to join optimization should have configurable in-list size (Gautam Parai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1327">CALCITE-1327</a>]
  Nested aggregate windowed query fails (Gautam Parai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1330">CALCITE-1330</a>]
  DB2 does not support character sets in data type
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1332">CALCITE-1332</a>]
  JDBC adapter for DB2 should always use aliases for tables: `x.y.z AS z`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1333">CALCITE-1333</a>]
  `AggFunctions` supported by `JdbcAggregate` should depend on `SqlKind`, instead of operator instance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1336">CALCITE-1336</a>]
  Add view name to the `ViewExpander` (Julien Le Dem)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1337">CALCITE-1337</a>]
  Lazy evaluate `RexCall` digests (Ted Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1340">CALCITE-1340</a>]
  Window aggregates invalid error/error messages in some cases (Gautam Parai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1344">CALCITE-1344</a>]
  Incorrect inferred precision when `BigDecimal` value is less than 1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1346">CALCITE-1346</a>]
  Invalid nested window aggregate query with alias (Gautam Parai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1360">CALCITE-1360</a>]
  Custom schema in file in current directory gives `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1366">CALCITE-1366</a>]
  Metadata provider should not pull predicates up through `GROUP BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1370">CALCITE-1370</a>]
  In `SqlKind`, add `OTHER_DDL` to `DDL` enum set (Rajeshbabu Chintaguntla)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1372">CALCITE-1372</a>]
  Calcite generate wrong field names in JDBC adapter

#### Web site and documentation
{: #site-1-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1229">CALCITE-1229</a>]
  Restore API and Test API links to site
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1325">CALCITE-1325</a>]
  Druid adapter requires Guava 14.0 or higher
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1329">CALCITE-1329</a>]
  As part of release, generate a file containing multiple digests

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.8.0">1.8.0</a> / 2016-06-13
{: #v1-8-0}

This release adds adapters for
<a href="https://issues.apache.org/jira/browse/CALCITE-1253">Elasticsearch</a> and
<a href="https://issues.apache.org/jira/browse/CALCITE-1121">Druid</a>.
It is also now easier to
<a href="https://issues.apache.org/jira/browse/CALCITE-1259">make a JDBC connection based upon a single adapter</a>.

There are several new SQL features: `UNNEST` with
<a href="https://issues.apache.org/jira/browse/CALCITE-855">multiple arguments</a>,
<a href="https://issues.apache.org/jira/browse/CALCITE-1250">MAP arguments</a>
and <a href="https://issues.apache.org/jira/browse/CALCITE-1225">with a JOIN</a>;
a <a href="https://issues.apache.org/jira/browse/CALCITE-1168">DESCRIBE</a> statement;
and a <a href="https://issues.apache.org/jira/browse/CALCITE-1115">TRANSLATE</a>
function like the one in Oracle and Postgres.
We also added support for
<a href="https://issues.apache.org/jira/browse/CALCITE-1120">SELECT without FROM</a>
(equivalent to the `VALUES` clause, and widely used in MySQL and Postgres),
and added a
[conformance]({{ site.baseurl }}/docs/adapter.html#jdbc-connect-string-parameters)
parameter to allow you to selectively enable this and other SQL features.

And a couple of dozen bug-fixes and enhancements to planner rules and APIs.

Compatibility: This release is tested
on Linux, Mac OS X, Microsoft Windows;
using Oracle JDK 1.7, 1.8;
Guava versions 14.0 to 19.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-8-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1177">CALCITE-1177</a>]
  Extend list of supported time units in `EXTRACT`, `CEIL` and `FLOOR` functions
  (Venki Korukanti)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1259">CALCITE-1259</a>]
  Allow connecting to a single schema without writing a model
* [<a href="https://issues.apache.org/jira/browse/CALCITE-750">CALCITE-750</a>]
  Support aggregates within windowed aggregates (Gautam Parai)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1250">CALCITE-1250</a>]
  `UNNEST` applied to `MAP` data type (Johannes Schulte)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1253">CALCITE-1253</a>]
  Elasticsearch adapter (Subhobrata Dey)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1228">CALCITE-1228</a>]
  Bind parameters in `INSERT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1120">CALCITE-1120</a>]
  `SELECT` without `FROM` (Jimmy Xiang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-855">CALCITE-855</a>]
  `UNNEST` with multiple arguments
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1225">CALCITE-1225</a>]
  `UNNEST` with `JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1115">CALCITE-1115</a>]
  Add `TRANSLATE` function with 3 parameters, like the one in Oracle (Javanshir
  Yelchiyev)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1168">CALCITE-1168</a>]
  Add `DESCRIBE` statement (Arina Ielchiieva)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1121">CALCITE-1121</a>]
  Druid adapter
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1276">CALCITE-1276</a>]
    In Druid adapter, deduce tables and columns if not specified
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1207">CALCITE-1207</a>]
  Allow numeric connection properties, and 'K', 'M', 'G' suffixes

#### Planner rules
{: #planner-rules-1-8-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1235">CALCITE-1235</a>]
  Fully push down `LIMIT` + `OFFSET` in Cassandra
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1216">CALCITE-1216</a>]
  Rule to convert `Filter`-on-`Scan` to materialized view (Amogh Margoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1200">CALCITE-1200</a>]
  Extend `RelOptUtil.splitJoinCondition` to handle `IS NOT DISTINCT FROM`
  (Venki Korukanti)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1211">CALCITE-1211</a>]
  Allow free use of `CassandraSort` for `LIMIT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1210">CALCITE-1210</a>]
  Allow UUID filtering in Cassandra
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1182">CALCITE-1182</a>]
  Add `ProjectRemoveRule` to pre-processing program of materialization
  substitution

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-8-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1281">CALCITE-1281</a>]
  Druid adapter wrongly returns all numeric values as `int` or `float`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1279">CALCITE-1279</a>]
  Druid "select" query gives `ClassCastException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1277">CALCITE-1277</a>]
  Rat fails on source distribution due to `git.properties`
* Update KEYS
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1252">CALCITE-1252</a>]
  Handle `ANY` type in `RexBuilder.ensureType` and `TypeFactory.leastRestrictive`
  (Mehand Baid, Minji Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1151">CALCITE-1151</a>]
  Fix `SqlSetOption` to correctly handle `SqlOperator.createCall`
  (Sudheesh Katkam, Minji Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1106">CALCITE-1106</a>]
  Expose constructor for `ProjectJoinTransposeRule` (Minji Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1107">CALCITE-1107</a>]
  Make `SqlSumEmptyIsZeroAggFunction` constructor public (Minji Kim)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1269">CALCITE-1269</a>]
  Replace `IntList` with Guava `Ints` class
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1239">CALCITE-1239</a>]
  Upgrade to avatica-1.8.0
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1266">CALCITE-1266</a>]
  `RelBuilder.field` gets offsets wrong
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1264">CALCITE-1264</a>]
  `Litmus` argument interpolation (Chris Baynes)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1245">CALCITE-1245</a>]
  Allow `RelBuilder.scan` to take qualified table name (Chris Baynes)
* Move code from `Enumerables` to `EnumerableDefaults`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1246">CALCITE-1246</a>]
  Cleanup duplicate variables in `JoinPushThroughJoinRule` (Yi Xinglu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1241">CALCITE-1241</a>]
  Add a Freemarker variable for adding non reserved keyword list to `Parser.jj`
  template (Venki Korukanti)
  * Create a table in `SqlParserTest` of reserved keywords from various versions
    of the SQL standard
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1150">CALCITE-1150</a>]
  Add dynamic record type and dynamic star for schema-on-read table
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1238">CALCITE-1238</a>]
  Unparsing a query with `LIMIT` but no `ORDER BY` gives invalid SQL (Emmanuel
  Bastien)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1230">CALCITE-1230</a>]
  Add SQLSTATE reference data as `enum SqlState` in Avatica, and
  deprecate `SqlStateCodes` in Calcite
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1199">CALCITE-1199</a>]
  Incorrect trimming of `CHAR` when performing cast to `VARCHAR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1219">CALCITE-1219</a>]
  Add method `SqlOperatorBinding.isOperandLiteral()` (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1222">CALCITE-1222</a>]
  `DatabaseMetaData.getColumnLabel` returns null when query has `ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1215">CALCITE-1215</a>]
  Fix missing override in `CassandraTable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1212">CALCITE-1212</a>]
  Fix NPE on some Cassandra projects
* Remove trailing spaces from all source files
* Move HTTP utilities from Splunk adapter to core
* Test case for
  [<a href="https://issues.apache.org/jira/browse/PHOENIX-2767">PHOENIX-2767</a>],
  non-constant in `IN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1166">CALCITE-1166</a>]
  Disallow sub-classes of `RelOptRuleOperand`
* Remove all calls to deprecated methods
* Add class `ConsList`
* More of [<a href="https://issues.apache.org/jira/browse/CALCITE-999">CALCITE-999</a>]
  Clean up maven POM files
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1204">CALCITE-1204</a>]
  Fix invalid Javadoc and suppress checkstyle "errors"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1170">CALCITE-1170</a>]
  Allow `SqlSetOperator` to be overridden, as a regular `SqlOperator` can
  (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-746">CALCITE-746</a>]
  Allow apache-rat to be run outside of release process

#### Web site and documentation
{: #site-1-8-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1273">CALCITE-1273</a>]
  Following
  [<a href="https://issues.apache.org/jira/browse/CALCITE-306">CALCITE-306</a>],
  update references to `EnumerableTableAccessRel` to `EnumerableTableScan`
* Fix typo in SQL (Yi Xinglu)
* Site: add committer, and post slides/video from Polyalgebra talk
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1203">CALCITE-1203</a>]
  Update to github-pages-67
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1202">CALCITE-1202</a>]
  Lock version of Jekyll for bundler
* Site: add upcoming talks, and fix link to Apache phonebook

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.7.0">1.7.0</a> / 2016-03-22
{: #v1-7-0}

This is the first Apache Calcite release since
[Avatica became an independent project]({{ site.avaticaBaseurl }}/news/2016/03/03/separate-project/).
Calcite now depends on [Avatica]({{ site.avaticaBaseurl }}/) in the
same way as it does other libraries, via a Maven dependency. To see
Avatica-related changes, see the
[release notes for Avatica 1.7.1]({{ site.avaticaBaseurl }}/docs/history.html#v1-7-1).

We have [added](https://issues.apache.org/jira/browse/CALCITE-1080)
an [adapter]({{ site.baseurl }}/docs/adapter.html) for
[Apache Cassandra](https://cassandra.apache.org/).
You can map a Cassandra keyspace into Calcite as a schema, Cassandra
CQL tables as tables, and execute SQL queries on them, which Calcite
converts into [CQL](https://cassandra.apache.org/doc/cql/CQL.html).
Cassandra can define and maintain materialized views but the adapter
goes further: it can transparently rewrite a query to use a
materialized view even if the view is not mentioned in the query.

This release adds an
[Oracle-compatibility mode](https://issues.apache.org/jira/browse/CALCITE-1066).
If you add `fun=oracle` to your JDBC connect string, you get all of
the standard operators and functions plus Oracle-specific functions
`DECODE`, `NVL`, `LTRIM`, `RTRIM`, `GREATEST` and `LEAST`. We look
forward to adding more functions, and compatibility modes for other
databases, in future releases.

We've replaced our use of JUL (`java.util.logging`)
with [SLF4J](https://slf4j.org/). SLF4J provides an API which Calcite can use
independent of the logging implementation. This ultimately provides additional
flexibility to users, allowing them to configure Calcite's logging within their
own chosen logging framework. This work was done in
[[CALCITE-669](https://issues.apache.org/jira/browse/CALCITE-669)].

For users experienced with configuring JUL in Calcite previously, there are some
differences as some the JUL logging levels do not exist in SLF4J: `FINE`,
`FINER`, and `FINEST`, specifically. To deal with this, `FINE` was mapped
to SLF4J's `DEBUG` level, while `FINER` and `FINEST` were mapped to SLF4J's `TRACE`.

Compatibility: This release is tested
on Linux, Mac OS X, Microsoft Windows;
using Oracle JDK 1.7, 1.8;
Guava versions 12.0.1 to 19.0;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-7-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1124">CALCITE-1124</a>]
  Add `TIMESTAMPADD`, `TIMESTAMPDIFF` functions (Arina Ielchiieva)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1066">CALCITE-1066</a>]
  Add Oracle function table, and functions `DECODE`, `NVL`, `LTRIM`, `RTRIM`,
  `GREATEST`, `LEAST`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1080">CALCITE-1080</a>]
  Cassandra adapter (Michael Mior)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1062">CALCITE-1062</a>]
  In validation, lookup a (possibly overloaded) operator from an operator
  table (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-551">CALCITE-551</a>]
  Sub-query inside aggregate function

#### Planner rules
{: #planner-rules-1-7-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1158">CALCITE-1158</a>]
  Make `AggregateRemoveRule` extensible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1116">CALCITE-1116</a>]
  Extend `simplify` for reducing expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1104">CALCITE-1104</a>]
  Materialized views in Cassandra (Michael Mior)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1130">CALCITE-1130</a>]
  Add support for operators `IS NULL` and `IS NOT NULL` in
  `RexImplicationChecker` (Amogh Margoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1129">CALCITE-1129</a>]
  Extend `JoinUnionTransposeRule` to match `Union` instead of `LogicalUnion`
  (Vasia Kalavri)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1109">CALCITE-1109</a>]
  Fix up condition when pushing `Filter` through `Aggregate` (Amogh Margoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1100">CALCITE-1100</a>]
  If constant reduction no-ops, don't create a new `RelNode` (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1076">CALCITE-1076</a>]
  Update `RelMdDistribution` to match other metadata APIs (Ted Xu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1056">CALCITE-1056</a>]
  In `RelBuilder`, simplify predicates, and optimize away `WHERE FALSE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1059">CALCITE-1059</a>]
  Not valid to convert `Aggregate` on empty to empty if its `GROUP BY` key is empty

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-7-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1147">CALCITE-1147</a>]
  Allow multiple providers for the same kind of metadata
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1153">CALCITE-1153</a>]
  Invalid cast created during SQL Join in Oracle (Chris Atkinson)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1146">CALCITE-1146</a>]
  Wrong path in CSV example model (wanglan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1156">CALCITE-1156</a>]
  Increase Jetty version to 9.2.15.v20160210
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1064">CALCITE-1064</a>]
  Address problematic `maven-remote-resources-plugin`
* In `TimeUnit` add `WEEK`, `QUARTER`, `MICROSECOND` values, and change type of
  `multiplier`
* Deprecate `SqlLiteral.SqlSymbol`; `SqlSymbol` can now wrap any enum
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1078">CALCITE-1078</a>]
  Detach avatica from the core calcite Maven project
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1077">CALCITE-1077</a>]
    Switch Calcite to the released Avatica 1.7.1
  * Update `groupId` when Calcite POMs reference Avatica modules
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1137">CALCITE-1137</a>]
    Exclude Avatica from Calcite source release
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1111">CALCITE-1111</a>]
  Upgrade Guava, and test on a range of Guava versions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1054">CALCITE-1054</a>]
  Wrong code generation for `TIMESTAMP` values that may be `NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-604">CALCITE-604</a>]
  Tune metadata by generating a dispatcher at runtime
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1063">CALCITE-1063</a>]
  Flat lists for 4, 5, 6 elements
* Add Orinoco schema (streaming retail data), accessible from Quidem scripts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1097">CALCITE-1097</a>]
  Exception when executing query with too many aggregation columns (chenzhifa)
* Add tests for leap days
* [<a href="https://issues.apache.org/jira/browse/CALCITE-553">CALCITE-553</a>]
  In maven, enable compiler profiles by default
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1031">CALCITE-1031</a>]
  In prepared statement, `CsvScannableTable.scan` is called twice
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1046">CALCITE-1046</a>]
  Matchers for testing SQL query results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1083">CALCITE-1083</a>]
  `SqlNode.equalsDeep` has O(n ^ 2) performance
* [<a href="https://issues.apache.org/jira/browse/CALCITE-998">CALCITE-998</a>]
  Exception when calling `STDDEV_SAMP`, `STDDEV_POP` (Matthew Shaer)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1071">CALCITE-1071</a>]
  Improve hash functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1072">CALCITE-1072</a>]
  CSV adapter incorrectly parses `TIMESTAMP` values after noon (Chris Albright)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-669">CALCITE-669</a>]
  Mass removal of Java Logging for SLF4J
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1068">CALCITE-1068</a>]
  Deprecate `Stacks`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1067">CALCITE-1067</a>]
  Test failures due to clashing temporary table names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-864">CALCITE-864</a>]
  Correlation variable has incorrect row type if it is populated by right side
  of a Join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1021">CALCITE-1021</a>]
  Upgrade Jackson
* [<a href="https://issues.apache.org/jira/browse/CALCITE-999">CALCITE-999</a>]
  Clean up maven POM files

#### Web site and documentation
{: #site-1-7-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1112">CALCITE-1112</a>]
  "Powered by Calcite" page
* Add SQL-Gremlin to Adapters page
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1090">CALCITE-1090</a>]
  Revise Streaming SQL specification
* Appoint Josh Elser to PMC
* Add "Streaming SQL" talk
* [<a href="https://issues.apache.org/jira/browse/CALCITE-623">CALCITE-623</a>]
  Add a small blurb to the site about Jenkins for CI
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1070">CALCITE-1070</a>]
  Upgrade to new Apache logo
* Document how to announce a release
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1074">CALCITE-1074</a>]
  Delete old releases from mirroring system

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.6.0">1.6.0</a> / 2016-01-22
{: #v1-6-0}

As usual in this release, there are new SQL features, improvements to
planning rules and Avatica, and lots of bug-fixes. We'll spotlight a
couple of features make it easier to handle complex queries.

[<a href="https://issues.apache.org/jira/browse/CALCITE-816">CALCITE-816</a>]
allows you to represent sub-queries (`EXISTS`, `IN` and scalar) as
`RexSubQuery`, a kind of expression in the relational algebra. Until
now, the sql-to-rel converter was burdened with expanding sub-queries,
and people creating relational algebra directly (or via RelBuilder)
could only create 'flat' relational expressions. Now we have planner
rules to expand and de-correlate sub-queries.

Metadata is the fuel that powers query planning. It includes
traditional query-planning statistics such as cost and row-count
estimates, but also information such as which columns form unique
keys, unique and what predicates are known to apply to a relational
expression's output rows. From the predicates we can deduce which
columns are constant, and following
[<a href="https://issues.apache.org/jira/browse/CALCITE-1023">CALCITE-1023</a>]
we can now remove constant columns from `GROUP BY` keys.

Metadata is often computed recursively, and it is hard to safely and
efficiently calculate metadata on a graph of `RelNode`s that is large,
frequently cyclic, and constantly changing.
[<a href="https://issues.apache.org/jira/browse/CALCITE-794">CALCITE-794</a>]
introduces a context to each metadata call. That context can detect
cyclic metadata calls and produce a safe answer to the metadata
request. It will also allow us to add finer-grained caching and
further tune the metadata layer.

Compatibility: This release is tested
on Linux, Mac OS X, Microsoft Windows;
using Oracle JDK 1.7, 1.8;
other software versions as specified in `pom.xml`.

#### New features
{: #new-features-1-6-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-816">CALCITE-816</a>]
  Represent sub-query as a `RexNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-854">CALCITE-854</a>]
  Implement `UNNEST ... WITH ORDINALITY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1003">CALCITE-1003</a>]
  Utility to convert `RelNode` to SQL (Amogh Margoor)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1010">CALCITE-1010</a>]
    `FETCH/LIMIT` and `OFFSET` in RelToSqlConverter (Amogh Margoor)
  * Move code from `JdbcImplementor` and `JdbcRules` to new class
    `SqlImplementor`
  * Deduce dialect's null collation from `DatabaseMetaData`
  * Fix `RelToSqlConverterTest` on Windows
* Following
  [<a href="https://issues.apache.org/jira/browse/CALCITE-897">CALCITE-897</a>],
  empty string for `boolean` properties means true
* [<a href="https://issues.apache.org/jira/browse/CALCITE-992">CALCITE-992</a>]
  Validate and resolve sequence reference as a `Table` object
* [<a href="https://issues.apache.org/jira/browse/CALCITE-968">CALCITE-968</a>]
  Stream-to-relation and stream-to-stream joins (Milinda Pathirage)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1041">CALCITE-1041</a>]
  User-defined function that returns `DATE` or `TIMESTAMP` value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-986">CALCITE-986</a>]
  User-defined function with `DATE` or `TIMESTAMP` parameters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-958">CALCITE-958</a>]
  Overloaded Table Functions with named arguments (Julien Le Dem)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-970">CALCITE-970</a>]
  If `NULLS FIRST`/`NULLS LAST` not specified, sort `NULL` values high

#### Avatica features and bug-fixes
{: #avatica-1-6-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1040">CALCITE-1040</a>]
  Differentiate better between arrays and scalars in protobuf
* [<a href="https://issues.apache.org/jira/browse/CALCITE-934">CALCITE-934</a>]
  Use an OS-assigned ephemeral port for `CalciteRemoteDriverTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-767">CALCITE-767</a>]
  Create Avatica RPC endpoints for commit and rollback commands
* [<a href="https://issues.apache.org/jira/browse/CALCITE-983">CALCITE-983</a>]
  Handle nulls in `ErrorResponse`'s protobuf representation better
* [<a href="https://issues.apache.org/jira/browse/CALCITE-989">CALCITE-989</a>]
  Add server's address in each response
* Fix some bugs found by static analysis
* Make all `equals` and `hashCode` methods uniform
* [<a href="https://issues.apache.org/jira/browse/CALCITE-962">CALCITE-962</a>]
  Propagate the cause, not just the cause's message, from `JdbcMeta`

#### Planner rules
{: #planner-rules-1-6-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1057">CALCITE-1057</a>]
  Add `RelMetadataProvider` parameter to standard planner `Program`s
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1055">CALCITE-1055</a>]
  `SubQueryRemoveRule` should create `Correlate`, not `Join`, for correlated
  sub-queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-978">CALCITE-978</a>]
  Enable customizing constant folding rule behavior when a `Filter` simplifies
  to false (Jason Altekruse)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-977">CALCITE-977</a>]
  Make the constant expression `Executor` configurable in `FrameworkConfig`
  (Jason Altekruse)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1058">CALCITE-1058</a>]
  Add method `RelBuilder.empty`, and rewrite LIMIT 0 and WHERE FALSE to it
* [<a href="https://issues.apache.org/jira/browse/CALCITE-996">CALCITE-996</a>]
  Simplify predicate when we create a `Filter` operator
* Simplify `RexProgram`, in particular `(NOT CASE ... END) IS TRUE`, which
  occurs in when `NOT IN` is expanded
* Fix variant of
  [<a href="https://issues.apache.org/jira/browse/CALCITE-923">CALCITE-923</a>]
  that occurs in `RelOptRulesTest.testPushFilterPastProject`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1023">CALCITE-1023</a>]
  and
  [<a href="https://issues.apache.org/jira/browse/CALCITE-1038">CALCITE-1038</a>]
  Planner rule that removes `Aggregate` keys that are constant
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1018">CALCITE-1018</a>]
  `SortJoinTransposeRule` not firing due to `getMaxRowCount(RelSubset)` returning
  null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1019">CALCITE-1019</a>]
  `RelMdUtil.checkInputForCollationAndLimit()` was wrong with `alreadySorted`
  check
* Not safe to use '=' for predicates on constant expressions that might be null
* [<a href="https://issues.apache.org/jira/browse/CALCITE-993">CALCITE-993</a>]
  Pull up all constant expressions, not just literals, as predicates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1005">CALCITE-1005</a>]
  Handle null in `getMaxRowCount` for `Aggregate` (Mike Hinchey)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-995">CALCITE-995</a>]
  Sort transpose rules might fall in an infinite loop
* [<a href="https://issues.apache.org/jira/browse/CALCITE-987">CALCITE-987</a>]
  Pushing `LIMIT 0` results in an infinite loop (Pengcheng Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-988">CALCITE-988</a>]
  `FilterToProjectUnifyRule.invert(MutableRel, MutableRel, MutableProject)`
  works incorrectly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-969">CALCITE-969</a>]
  Composite `EnumerableSort` with `DESC` wrongly sorts `NULL` values low
* [<a href="https://issues.apache.org/jira/browse/CALCITE-959">CALCITE-959</a>]
  Add description to `SortProjectTransposeRule`'s constructor

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-6-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-1060">CALCITE-1060</a>]
  Fix test deadlock by initializing `DriverManager` before registering `AlternatingDriver`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1047">CALCITE-1047</a>]
  `ChunkList.clear` throws `AssertionError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1053">CALCITE-1053</a>]
  CPU spin, `ReflectiveRelMetadataProvider.apply` waiting for `HashMap.get`
* Upgrade toolbox, to fix line length issue on Windows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1051">CALCITE-1051</a>]
  Underflow exception due to scaling IN clause literals (Frankie Bollaert)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-975">CALCITE-975</a>]
  Allow Planner to return validated row type together with SqlNode
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1020">CALCITE-1020</a>]
  Add `MILLISECOND` in `TimeUnit` (Pengcheng Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-794">CALCITE-794</a>]
  Detect cycles when computing statistics
  (**This is a breaking change**.)
* Tune algorithm that deduces the return type of `AND` expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-842">CALCITE-842</a>]
  Decorrelator gets field offsets confused if fields have been trimmed
* Fix `NullPointerException` in `SqlJoin.toString()`
* Add `ImmutableBitSet.rebuild()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-915">CALCITE-915</a>]
  Tests now unset `ThreadLocal` values on exit
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1036">CALCITE-1036</a>]
  `DiffRepository` should not insert new resources at the end of the repository
* [<a href="https://issues.apache.org/jira/browse/CALCITE-955">CALCITE-955</a>]
  `Litmus` (continuation-passing style for methods that check invariants)
* `RelBuilder.project` now does nothing if asked to project the identity with
  the same field names
* Deprecate some `Util` methods, and upgrade last Maven modules to JDK 1.7
* Document `RelOptPredicateList`
* Add `ImmutableNullableList.copyOf(Iterable)`
* Fix "endPosTable already set" error from `javac`
* Add benchmark of `Parser.create(sql).parseQuery()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1042">CALCITE-1042</a>]
  Ensure that `FILTER` is `BOOLEAN NOT NULL`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1039">CALCITE-1039</a>]
  Assign a `SqlKind` value for each built-in aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1030">CALCITE-1030</a>]
  JSON `ModelHandler` calling `SchemaPlus.setCacheEnabled()` causes
  `UnsupportedOperationException` when using `SimpleCalciteSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1028">CALCITE-1028</a>]
  Move populate materializations after sql-to-rel conversion
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1034">CALCITE-1034</a>]
  Use a custom checker for code style rules that Checkstyle cannot express
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1032">CALCITE-1032</a>]
  Verify javadoc of private methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1015">CALCITE-1015</a>]
  `OFFSET 0` causes `AssertionError` (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1024">CALCITE-1024</a>]
  In a planner test, if a rule should have no effect, state that explicitly
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1016">CALCITE-1016</a>]
  `GROUP BY *constant*` on empty relation should return 0 rows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1022">CALCITE-1022</a>]
  Rename `.oq` Quidem files to `.iq`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-980">CALCITE-980</a>]
  Fix `AND` and `OR` implementation in `Enumerable` convention
* [<a href="https://issues.apache.org/jira/browse/CALCITE-459">CALCITE-459</a>]
  When parsing SQL, allow single line comment on last line (Zhen Wang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1009">CALCITE-1009</a>]
  `SelfPopulatingList` is not thread-safe
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1008">CALCITE-1008</a>]
  Replace `Closeable` with `AutoCloseable`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-1001">CALCITE-1001</a>]
  Upgrade to quidem-0.7
* [<a href="https://issues.apache.org/jira/browse/CALCITE-990">CALCITE-990</a>]
  In `VolcanoPlanner`, populate `RelOptRuleCall.nodeInputs` for operands of type
  "any"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-966">CALCITE-966</a>]
  `VolcanoPlanner` now clears `ruleNames` in order to avoid rule name
  conflicting error
* Factor user-defined function tests from `JdbcTest` to `UdfTest`, and classes
  into `Smalls`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-974">CALCITE-974</a>]
  Exception while validating `DELETE` (Yuri Au Yong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-964">CALCITE-964</a>]
  Rename `timezone` connection property to `timeZone`

#### Web site and documentation
{: #site-1-6-0}

* Avatica
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1033">CALCITE-1033</a>]
    Introduce Avatica protobuf documentation
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-1029">CALCITE-1029</a>]
     Add "purpose" descriptions to Avatica JSON docs
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-984">CALCITE-984</a>]
    Massive cleanup of Avatica JSON docs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-861">CALCITE-861</a>]
  Be explicit that `mvn test` needs to be invoked
* [<a href="https://issues.apache.org/jira/browse/CALCITE-997">CALCITE-997</a>]
  Document keywords
* [<a href="https://issues.apache.org/jira/browse/CALCITE-979">CALCITE-979</a>]
  Broken links in web site
* [<a href="https://issues.apache.org/jira/browse/CALCITE-961">CALCITE-961</a>]
  Web site: Add downloads and Apache navigation links
* [<a href="https://issues.apache.org/jira/browse/CALCITE-960">CALCITE-960</a>]
  Download links for pgp, md5, `KEYS` files, and direct from mirrors
* Remove embedded date-stamps from javadoc; add javadoc for test classes
* [<a href="https://issues.apache.org/jira/browse/CALCITE-965">CALCITE-965</a>]
  Link to downloads page from each release news item

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.5.0">1.5.0</a> / 2015-11-06
{: #v1-5-0}

Our first release as a top-level Apache project!

Avatica has undergone major improvements,
including a new RPC layer that uses
[protocol buffers](https://developers.google.com/protocol-buffers/),
support for DML statements, better support for bind variables and
unique identifiers for connections and statements.

There are lots of improvements to planner rules, and the logic
that replaces relational expressions with equivalent materializations.

We continue to find more uses for
[RelBuilder]({{ site.baseurl }}/docs/algebra.html).
We now recommend that you use `RelBuilder` whenever you create
relational expressions within a planner rule; the rule can then be
re-used to create different sub-classes of relational expression, and
the builder will perform simple optimizations automatically.

Using `RelBuilder` we built Piglet,
a subset of the classic Hadoop language
[Pig](https://pig.apache.org/).
Pig is particularly interesting because it makes heavy use of nested
multi-sets.  You can follow this example to implement your own query
language, and immediately taking advantage of Calcite's back-ends and
optimizer rules. It's all just algebra, after all!

#### New features
{: #new-features-1-5-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-911">CALCITE-911</a>]
  Add a variant of `CalciteSchema` that does not cache sub-objects
* [<a href="https://issues.apache.org/jira/browse/CALCITE-845">CALCITE-845</a>]
  Derive `SUM`’s return type by a customizable policy (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-916">CALCITE-916</a>]
  Support table function that implements `ScannableTable`
  * Example table function that generates mazes and their solutions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-941">CALCITE-941</a>]
  Named, optional and `DEFAULT` arguments to function calls;
  support named arguments when calling table functions and table macros
* [<a href="https://issues.apache.org/jira/browse/CALCITE-910">CALCITE-910</a>]
  Improve handling of `ARRAY`, `MULTISET`, `STRUCT` types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-879">CALCITE-879</a>]
  `COLLECT` aggregate function
* [<a href="https://issues.apache.org/jira/browse/CALCITE-546">CALCITE-546</a>]
  Allow table, column and field called '*'
* [<a href="https://issues.apache.org/jira/browse/CALCITE-893">CALCITE-893</a>]
  Theta join in JDBC adapter
* Linq4j: Implement `EnumerableDefaults` methods (MiNG)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-823">CALCITE-823</a>]
  Add `ALTER ... RESET` statement (Sudheesh Katkam)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-881">CALCITE-881</a>]
  Allow schema.table.column references in `GROUP BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-852">CALCITE-852</a>]
  DDL statements
* [<a href="https://issues.apache.org/jira/browse/CALCITE-851">CALCITE-851</a>]
  Add original SQL string as a field in the parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-819">CALCITE-819</a>]
  Add `RelRoot`, a contract for the result of a relational expression

#### Avatica features and bug-fixes
{: #avatica-1-5-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-951">CALCITE-951</a>]
  Print the server-side stack in the local exception (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-936">CALCITE-936</a>]
  Make HttpServer configurable (Navis Ryu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-903">CALCITE-903</a>]
  Enable Avatica client to recover from missing server-side state (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-921">CALCITE-921</a>]
  Fix incorrectness when calling `getString()` on binary data (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-913">CALCITE-913</a>]
  Construct proper `ColumnMetaData` for arrays (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-871">CALCITE-871</a>]
  In `JdbcMeta`, register each statement using an id from a generator (Bruno
  Dumon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-645">CALCITE-645</a>]
  Implement `AvaticaSqlException` to pass server-side exception information to
  clients (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-912">CALCITE-912</a>]
  Add Avatica `OpenConnectionRequest` (Bruno Dumon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-919">CALCITE-919</a>]
  Avoid `setScale` on `BigDecimal` when scale is 0 (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-927">CALCITE-927</a>]
  Call finagle for all calls that return ResultSetResponses (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-705">CALCITE-705</a>]
  DML in Avatica, and split `Execute` out from `Fetch` request (Yeong Wei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-914">CALCITE-914</a>]
  Add `JsonSubType` for `ExecuteResponse`, and fix JSON docs (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-905">CALCITE-905</a>]
  `getTables` returns empty result in `JdbcMeta` (Jan Van Besien)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-906">CALCITE-906</a>]
  Avatica `JdbcMeta` statement IDs are not unique
* [<a href="https://issues.apache.org/jira/browse/CALCITE-866">CALCITE-866</a>]
  Break out Avatica documentation and add JSON reference (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-843">CALCITE-843</a>]
  `AvaticaConnection.getAutoCommit` throws `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-840">CALCITE-840</a>]
  Protocol buffer serialization over HTTP for Avatica Server (Josh Elser)

#### Materializations
{: #materializations-1-5-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-952">CALCITE-952</a>]
  Organize applicable materializations in reversed topological order (Maryann
  Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-890">CALCITE-890</a>]
  Register all combinations of materialization substitutions (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-891">CALCITE-891</a>]
  When substituting materializations, match `TableScan` without `Project`
  (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-890">CALCITE-890</a>]
  Register all combinations of materialization substitutions (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-925">CALCITE-925</a>]
  Match materialized views when predicates contain strings and ranges (Amogh
  Margoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-793">CALCITE-793</a>]
  Planner requires unnecessary collation when using materialized view (Maryann
  Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-825">CALCITE-825</a>]
  Allow user to specify sort order of an `ArrayTable`

#### Planner rules
{: #planner-rules-1-5-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-953">CALCITE-953</a>]
  Improve `RelMdPredicates` to deal with `RexLiteral` (Pengcheng Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-939">CALCITE-939</a>]
  Variant of `SortUnionTransposeRule` for order-preserving `Union`
  (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-931">CALCITE-931</a>]
  Wrong collation trait in `SortJoinTransposeRule` for right joins
  (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-938">CALCITE-938</a>]
  More accurate rowCount for `Aggregate` applied to already unique keys
  (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-935">CALCITE-935</a>]
  Improve how `ReduceExpressionsRule` handles duplicate constraints (Pengcheng
  Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-922">CALCITE-922</a>]
  Extract value of an `INTERVAL` literal (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-889">CALCITE-889</a>]
  Implement `SortUnionTransposeRule` (Pengcheng Xiong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-909">CALCITE-909</a>]
  Make `ReduceExpressionsRule` extensible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-856">CALCITE-856</a>]
  Make more rules extensible
* [<a href="https://issues.apache.org/jira/browse/CALCITE-902">CALCITE-902</a>]
  Match nullability when reducing expressions in a `Project`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-895">CALCITE-895</a>]
  Simplify "(`CASE` ... `END`) = constant" inside `AND` or `OR` (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-828">CALCITE-828</a>]
  Use RelBuilder in rules rather than type-specific RelNode factories
* [<a href="https://issues.apache.org/jira/browse/CALCITE-892">CALCITE-892</a>]
  Implement `SortJoinTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-876">CALCITE-876</a>]
  After pushing `LogicalProject` past `LogicalWindow`, adjust references to
  constants properly (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-844">CALCITE-844</a>]
  Push `Project` through `Window` (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-841">CALCITE-841</a>]
  Redundant windows when window function arguments are expressions (Hsuan-Yi
  Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-846">CALCITE-846</a>]
  Push `Aggregate` with `Filter` through `Union(all)`

#### RelBuilder and Piglet
{: #rel-builder-1-5-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-933">CALCITE-933</a>]
  `RelBuilder.scan()` now gives a nice exception if the table does not exist
  (Andy Grove)
* Fix Piglet `DUMP` applied to multisets and structs
* Multisets and `COLLECT` in Piglet
* [<a href="https://issues.apache.org/jira/browse/CALCITE-785">CALCITE-785</a>]
  Add "Piglet", a subset of Pig Latin on top of Calcite algebra
* [<a href="https://issues.apache.org/jira/browse/CALCITE-869">CALCITE-869</a>]
  Add `VALUES` command to Piglet
* [<a href="https://issues.apache.org/jira/browse/CALCITE-868">CALCITE-868</a>]
  Add API to execute queries expressed as `RelNode`
* In RelBuilder, build expressions by table alias

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-5-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-948">CALCITE-948</a>]
  Indicator columns not preserved by `RelFieldTrimmer`
* Fix Windows issues (line endings and checkstyle suppressions)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-937">CALCITE-937</a>]
  User-defined function within view
* [<a href="https://issues.apache.org/jira/browse/CALCITE-926">CALCITE-926</a>]
  Rules fail to match because of missing link to parent equivalence set
  (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-908">CALCITE-908</a>]
  Bump protobuf to 3.0.0-beta-1, fix deprecations and update docs (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-932">CALCITE-932</a>]
  Fix muddled columns when `RelFieldTrimmer` is applied to `Aggregate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-930">CALCITE-930</a>]
  Now Calcite is a top-level project, remove references to "incubating"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-929">CALCITE-929</a>]
  Calls to `AbstractRelNode` may result in NPE
* [<a href="https://issues.apache.org/jira/browse/CALCITE-923">CALCITE-923</a>]
  Type mismatch when converting `LEFT JOIN` to `INNER`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-666">CALCITE-666</a>]
  Anti-semi-joins against JDBC adapter give wrong results (Yeong Wei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-918">CALCITE-918</a>]
  `createProject` in `RelOptUtil` should uniquify field names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-792">CALCITE-792</a>]
  Obsolete `RelNode.isKey` and `isDistinct` methods
* Allow FlatLists of different length to be compared
* [<a href="https://issues.apache.org/jira/browse/CALCITE-898">CALCITE-898</a>]
  Type of 'Java<Long> * `INTEGER`' should be `BIGINT`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-894">CALCITE-894</a>]
  Do not generate redundant column alias for the left relation when
  translating `IN` sub-query (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-897">CALCITE-897</a>]
  Enable debugging using "-Dcalcite.debug"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-885">CALCITE-885</a>]
  Add Oracle test environment
* [<a href="https://issues.apache.org/jira/browse/CALCITE-888">CALCITE-888</a>]
  Overlay window loses `PARTITION BY` list (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-886">CALCITE-886</a>]
  System functions in `GROUP BY` clause
* [<a href="https://issues.apache.org/jira/browse/CALCITE-860">CALCITE-860</a>]
  Correct LICENSE file for generated web site
* [<a href="https://issues.apache.org/jira/browse/CALCITE-882">CALCITE-882</a>]
  Allow web site to be deployed not as the root directory of the web server
  (Josh Elser)
* Upgrade parent POM to apache-17
* [<a href="https://issues.apache.org/jira/browse/CALCITE-687">CALCITE-687</a>]
  Synchronize HSQLDB at a coarse level using a Lock (Josh Elser)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-870">CALCITE-870</a>]
  Remove copyright content from archers.json
* Replace `Stack` with `ArrayDeque`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-874">CALCITE-874</a>]
  `ReflectiveRelMetadataProvider` is not thread-safe
* Add `LogicalWindow.create()`
* Add `ImmutableBitSet.get(int, int)`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-865">CALCITE-865</a>]
  Unknown table type causes `NullPointerException` in `JdbcSchema`
  * Add table types used by Oracle and DB2
* [<a href="https://issues.apache.org/jira/browse/CALCITE-862">CALCITE-862</a>]
  `JdbcSchema` gives `NullPointerException` on non-standard column type (Marc
  Prud'hommeaux)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-847">CALCITE-847</a>]
  `AVG` window function in `GROUP BY` gives `AssertionError` (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-827">CALCITE-827</a>]
  Calcite incorrectly permutes columns of `OVER` query (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-809">CALCITE-809</a>]
  `TableScan` does not support large/infinite scans (Jesse Yates)
* Lazily create exception only when it needs to be thrown (Marc Prud'hommeaux)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-812">CALCITE-812</a>]
  Make JSON reader and writer use properly quoted key names (Marc
  Prud'hommeaux)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-820">CALCITE-820</a>]
  Validate that window functions have `OVER` clause (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-824">CALCITE-824</a>]
  Type inference when converting `IN` clause to semijoin (Josh Wills)


## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.4.0-incubating">1.4.0-incubating</a> / 2015-09-02
{: #v1-4-0}

In addition to a large number of bug-fixes and minor enhancements,
this release includes improvements to lattices and materialized views,
and adds a builder API so that you can easily create relational
algebra expressions.

#### New features
{: #new-features-1-4-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-748">CALCITE-748</a>]
      Add `RelBuilder`, builder for expressions in relational algebra
* [<a href="https://issues.apache.org/jira/browse/CALCITE-758">CALCITE-758</a>]
      Use more than one lattice in the same query (Rajat Venkatesh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-761">CALCITE-761</a>]
      Pre-populated materializations (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-786">CALCITE-786</a>]
      Detect if materialized view can be used to rewrite a query in
  non-trivial cases (Amogh Margoor)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-732">CALCITE-732</a>]
      Implement multiple distinct-`COUNT` using `GROUPING SETS`
* Add various `BitSet` and `ImmutableBitSet` utilities

#### Web site updates
{: #site-1-4-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-810">CALCITE-810</a>]
      Add committers' organizations to the web site
* Add news item (XLDB best lighting talk), and some talks
* Fix javadoc links
* Add license notice for web site
* Wrap file header in HTML comments
* How to release
* Move disclaimer out of every page's footer and into home page and downloads
  page
* For web site files, add license headers where possible, apache-rat
  exclusions otherwise
* Calcite DOAP
* [<a href="https://issues.apache.org/jira/browse/CALCITE-355">CALCITE-355</a>]
      Web site

#### Bug-fixes, API changes and minor enhancements
{: #fixes-1-4-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-741">CALCITE-741</a>]
      Ensure that the source release's `DEPENDENCIES` file includes all module
  dependencies
* [<a href="https://issues.apache.org/jira/browse/CALCITE-743">CALCITE-743</a>]
      Ensure only a single source assembly is executed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-850">CALCITE-850</a>]
      Remove push down expressions from `FilterJoinRule` and create a new rule
  for it
* [<a href="https://issues.apache.org/jira/browse/CALCITE-834">CALCITE-834</a>]
      `StackOverflowError` getting predicates from the metadata provider
* [<a href="https://issues.apache.org/jira/browse/CALCITE-833">CALCITE-833</a>]
      `RelOptUtil.splitJoinCondition` incorrectly splits a join condition
  (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-822">CALCITE-822</a>]
      Add a unit test case to test collation of `LogicalAggregate`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-822">CALCITE-822</a>]
      Revert incorrect `LogicalAggregate` collation inferring logic made in
  [<a href="https://issues.apache.org/jira/browse/CALCITE-783">CALCITE-783</a>]
  (Milinda Pathirage)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-826">CALCITE-826</a>]
      Use `ProjectFactory` in `AggregateJoinTranposeRule` and `FilterJoinRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-821">CALCITE-821</a>]
      `Frameworks` gives NPE when `FrameworkConfig` has no default schema
* [<a href="https://issues.apache.org/jira/browse/CALCITE-811">CALCITE-811</a>]
      Extend `JoinProjectTransposeRule` with option to support outer joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-805">CALCITE-805</a>]
      Add support for using an alternative grammar specification for left and
  right curly braces. Additionally, add support for including addition token
  manager declarations
* [<a href="https://issues.apache.org/jira/browse/CALCITE-803">CALCITE-803</a>]
      Add `MYSQL_ANSI` Lexing policy
* [<a href="https://issues.apache.org/jira/browse/CALCITE-717">CALCITE-717</a>]
      Compare BINARY and VARBINARY on unsigned byte values (Low Chin Wei)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-814">CALCITE-814</a>]
      `RexBuilder` reverses precision and scale of `DECIMAL` literal
* [<a href="https://issues.apache.org/jira/browse/CALCITE-813">CALCITE-813</a>]
      Upgrade `updateCount`, `maxRows` from int to long
* [<a href="https://issues.apache.org/jira/browse/CALCITE-714">CALCITE-714</a>]
      When de-correlating, push join condition into sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-751">CALCITE-751</a>]
      Push aggregate with aggregate functions through join
* Add `RelBuilder.avg`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-806">CALCITE-806</a>]
      `ROW_NUMBER` should emit distinct values
* Document JSON model, making javadoc consistent with the model reference
* [<a href="https://issues.apache.org/jira/browse/CALCITE-808">CALCITE-808</a>]
      Optimize `ProjectMergeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-791">CALCITE-791</a>]
      Optimize `RelOptUtil.pushFilterPastProject`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-783">CALCITE-783</a>]
      Infer collation of `Project` using monotonicity (Milinda Pathirage)
* Change the argument types of `SqlOperator.getMonotonicity` to allow it to be
  used for `RexNode` as well as `SqlNode`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-800">CALCITE-800</a>]
      Window function defined within another window function should be invalid
  (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-787">CALCITE-787</a>]
      Star table wrongly assigned to materialized view (Amogh Margoor)
* Remove duplicate resources from XML test reference files
* [<a href="https://issues.apache.org/jira/browse/CALCITE-795">CALCITE-795</a>]
      Loss of precision when sending a decimal number via the remote JSON
  service (Lukáš Lalinský)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-774">CALCITE-774</a>]
      When `GROUP BY` is present, ensure that window function operands only
  refer to grouping keys (Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-799">CALCITE-799</a>]
      Incorrect result for `HAVING count(*) > 1`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-801">CALCITE-801</a>]
      `NullPointerException` using `USING` on table alias with column aliases
* [<a href="https://issues.apache.org/jira/browse/CALCITE-390">CALCITE-390</a>]
      Infer predicates for semi-join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-789">CALCITE-789</a>]
      `MetaImpl.MetaCatalog` should expose `TABLE_CAT` instead of
      `TABLE_CATALOG`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-752">CALCITE-752</a>]
      Add back sqlline as a dependency to csv example
* [<a href="https://issues.apache.org/jira/browse/CALCITE-780">CALCITE-780</a>]
      HTTP error 413 when sending a long string to the Avatica server
* In `RelBuilder`, calling `sort` then `limit` has same effect as calling
  `sortLimit`
* Add `Ord.reverse`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-788">CALCITE-788</a>]
      Allow `EnumerableJoin` to be sub-classed (Li Yang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-280">CALCITE-280</a>]
      `BigDecimal` underflow (Li Yang)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-763">CALCITE-763</a>]
      Missing translation from `Sort` to `MutableSort` (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-770">CALCITE-770</a>]
      Ignore window aggregates and ranking functions when finding aggregate
  functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-765">CALCITE-765</a>]
      Set `Content-Type` from the RPC server to `application/json` (Lukáš Lalinský)
* Fix Windows line-endings in `RelBuilderTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-727">CALCITE-727</a>]
      Constant folding involving `CASE` and `NULL`
* Related to
  [<a href="https://issues.apache.org/jira/browse/CALCITE-758">CALCITE-758</a>],
  speed up matching by not considering tiles separately from other
  materialized views
* Test case and workaround for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-760">CALCITE-760</a>]
      `Aggregate` recommender blows up if row count estimate is too high
* [<a href="https://issues.apache.org/jira/browse/CALCITE-753">CALCITE-753</a>]
      `Aggregate` operators may derive row types with duplicate column names
* [<a href="https://issues.apache.org/jira/browse/CALCITE-457">CALCITE-457</a>]
      Push condition of non-ansi join into join operator
* Change jsonRequest encoding to UTF-8 (Guitao Ding)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-757">CALCITE-757</a>]
      Fix expansion of view of another view (Venki Korukanti)
* Fix coverity warnings
* Remove deprecated `SqlTypeName` methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-754">CALCITE-754</a>]
      Validator error when resolving `OVER` clause of `JOIN` query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-429">CALCITE-429</a>]
      Cardinality provider for use by lattice algorithm
* [<a href="https://issues.apache.org/jira/browse/CALCITE-740">CALCITE-740</a>]
      Redundant `WHERE` clause causes wrong result in MongoDB adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-665">CALCITE-665</a>]
      `ClassCastException` in MongoDB adapter
* Separate `TableFactory` from suggested table name, so one `TableFactory` can be
  used for several tables
* [<a href="https://issues.apache.org/jira/browse/CALCITE-749">CALCITE-749</a>]
      Add `MaterializationService.TableFactory` (Rajat Venkatesh)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-718">CALCITE-718</a>]
      Enable fetch to work for `Statement.execute()` for Avatica (Xavier Leong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-712">CALCITE-712</a>]
      Obey `setMaxRows` for statement execute (Xavier Leong)
* Add `LoggingLocalJsonService`, to make it easier to test that JDBC requests
  cause the right RPCs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-708">CALCITE-708</a>]
      Implement `DatabaseMetaData.getTypeInfo` (Xavier Leong)
* Enable Travis CI on new-master branch and bug-fix branches named
  "NNN-description"
* Clean up
* Upgrade tpcds
* Make `JdbcTest.testVersion` more permissive, so that `version.major` and
  `version.minor` can be set just before a release, rather than just after as at
  present

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.3.0-incubating">1.3.0-incubating</a> / 2015-05-30
{: #v1-3-0}

Mainly bug-fixes, but this release adds support for
<a href="https://issues.apache.org/jira/browse/CALCITE-505">modifiable views</a>
and
<a href="https://issues.apache.org/jira/browse/CALCITE-704">filtered aggregate functions</a>
and various improvements to Avatica.

#### New features
{: #new-features-1-3-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-505">CALCITE-505</a>]
  Support modifiable view
* [<a href="https://issues.apache.org/jira/browse/CALCITE-704">CALCITE-704</a>]
  `FILTER` clause for aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-522">CALCITE-522</a>]
  In remote JDBC driver, transmit static database properties as a map
* [<a href="https://issues.apache.org/jira/browse/CALCITE-661">CALCITE-661</a>]
  Remote fetch in Calcite JDBC driver
* Support Date, Time, Timestamp parameters

#### API changes
{: #api-1-3-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-722">CALCITE-722</a>]
  Rename markdown files to lower-case
* [<a href="https://issues.apache.org/jira/browse/CALCITE-697">CALCITE-697</a>]
  Obsolete class `RelOptQuery`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-693">CALCITE-693</a>]
  Allow clients to control creation of `RelOptCluster`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-691">CALCITE-691</a>]
  Allow projects to supply alternate SQL parser
* [<a href="https://issues.apache.org/jira/browse/CALCITE-675">CALCITE-675</a>]
  Enable `AggregateProjectMergeRule` in standard rule set
* [<a href="https://issues.apache.org/jira/browse/CALCITE-679">CALCITE-679</a>]
  Factory method for `SemiJoin`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-674">CALCITE-674</a>]
  Add a `SWAP_OUTER` static instance to `JoinCommuteRule` (Maryann Xue)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-735">CALCITE-735</a>]
  `Primitive.DOUBLE.min` should be large and negative

#### Bug-fixes and internal changes
{: #fixes-1-3-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-688">CALCITE-688</a>]
  `splitCondition` does not behave correctly when one side of the condition
  references columns from different inputs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-259">CALCITE-259</a>]
  Using sub-queries in `CASE` statement against JDBC tables generates invalid
  Oracle SQL (Yeong Wei)
* In sample code in README.md, rename optiq to calcite (Ethan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-720">CALCITE-720</a>]
  `VolcanoPlanner.ambitious` comment doc is inconsistent (Santiago M. Mola)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-729">CALCITE-729</a>]
  `IndexOutOfBoundsException` in `ROLLUP` query on JDBC data source
* [<a href="https://issues.apache.org/jira/browse/CALCITE-733">CALCITE-733</a>]
  Multiple distinct-`COUNT` query gives wrong results
* [<a href="https://issues.apache.org/jira/browse/CALCITE-730">CALCITE-730</a>]
  `ClassCastException` in table from `CloneSchema`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-728">CALCITE-728</a>]
  Test suite hangs on Windows
* [<a href="https://issues.apache.org/jira/browse/CALCITE-723">CALCITE-723</a>]
  Document lattices
* [<a href="https://issues.apache.org/jira/browse/CALCITE-515">CALCITE-515</a>]
  Add Apache headers to markdown files
* Upgrade quidem
* [<a href="https://issues.apache.org/jira/browse/CALCITE-716">CALCITE-716</a>]
  Scalar sub-query and aggregate function in `SELECT` or `HAVING` clause gives
  `AssertionError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-694">CALCITE-694</a>]
  Scan `HAVING` clause for sub-queries and `IN`-lists (Hsuan-Yi Chu)
* Upgrade hydromatic-resource-maven-plugin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-710">CALCITE-710</a>]
  Identical conditions in the `WHERE` clause cause `AssertionError` (Sean
  Hsuan-Yi Chu)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-695">CALCITE-695</a>]
  Do not add `SINGLE_VALUE` aggregate function to a sub-query that will never
  return more than one row (Hsuan-Yi Chu)
* Add tests for scalar sub-queries, including test cases for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-709">CALCITE-709</a>]
  Errors with `LIMIT` inside scalar sub-query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-702">CALCITE-702</a>]
  Add validator test for monotonic expressions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-699">CALCITE-699</a>]
  In Avatica, synchronize access to Calendar
* [<a href="https://issues.apache.org/jira/browse/CALCITE-700">CALCITE-700</a>]
  Pass time zone into tests
* [<a href="https://issues.apache.org/jira/browse/CALCITE-698">CALCITE-698</a>]
  For `GROUP BY ()`, `areColumnsUnique()` should return true for any key
* Disable tests that fail under JDK 1.7 due to
  [<a href="https://issues.apache.org/jira/browse/CALCITE-687">CALCITE-687</a>]
* Add "getting started" to HOWTO
* [<a href="https://issues.apache.org/jira/browse/CALCITE-692">CALCITE-692</a>]
  Add back sqlline as a dependency
* [<a href="https://issues.apache.org/jira/browse/CALCITE-677">CALCITE-677</a>]
  `RemoteDriverTest.testTypeHandling` fails east of Greenwich
* Disable test for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-687">CALCITE-687</a>]
  Make `RemoteDriverTest.testStatementLifecycle` thread-safe
* [<a href="https://issues.apache.org/jira/browse/CALCITE-686">CALCITE-686</a>]
  `SqlNode.unparse` produces invalid SQL
* [<a href="https://issues.apache.org/jira/browse/CALCITE-507">CALCITE-507</a>]
  Update HOWTO.md with running integration tests
* Add H2 integration test
* Add Postgres integration test
* [<a href="https://issues.apache.org/jira/browse/CALCITE-590">CALCITE-590</a>]
  Update MongoDB test suite to calcite-test-dataset
* Add `CalciteAssert.assertArrayEqual` for more user-friendly asserts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-585">CALCITE-585</a>]
  Avatica JDBC methods should throw `SQLFeatureNotSupportedException` (Ng Jiunn
  Jye)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-671">CALCITE-671</a>]
  `ByteString` does not deserialize properly as a `FetchRequest` parameter value
* [<a href="https://issues.apache.org/jira/browse/CALCITE-676">CALCITE-676</a>]
  `AssertionError` in `GROUPING SETS` query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-678">CALCITE-678</a>]
  `SemiJoinRule` mixes up fields when `Aggregate.groupSet` is not field #0

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.2.0-incubating">1.2.0-incubating</a> / 2015-04-07
{: #v1-2-0}

A short release, less than a month after 1.1.

There have been many changes to Avatica, hugely improving its coverage of the
JDBC API and overall robustness. A new provider, `JdbcMeta`, allows
you to remote an existing JDBC driver.

[<a href="https://issues.apache.org/jira/browse/CALCITE-606">CALCITE-606</a>]
improves how the planner propagates traits such as collation and
distribution among relational expressions.

[<a href="https://issues.apache.org/jira/browse/CALCITE-613">CALCITE-613</a>]
and [<a href="https://issues.apache.org/jira/browse/CALCITE-307">CALCITE-307</a>]
improve implicit and explicit conversions in SQL.

#### New features
{: #new-features-1-2-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-366">CALCITE-366</a>]
  Support Aggregate push down in bushy joins (Jesus Camacho Rodriguez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-613">CALCITE-613</a>]
  Implicitly convert character values in comparisons
* [<a href="https://issues.apache.org/jira/browse/CALCITE-307">CALCITE-307</a>]
  Implement `CAST` between date-time types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-634">CALCITE-634</a>]
  Allow `ORDER BY` aggregate function in `SELECT DISTINCT`, provided that it
  occurs in `SELECT` clause (Sean Hsuan-Yi Chu)
* In linq4j, implement `firstOrDefault`, `single`, and `singleOrDefault` methods
  (Daniel Cooper)
* JDBC adapter
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-631">CALCITE-631</a>]
    Push theta joins down to JDBC adapter (Ng Jiunn Jye)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-657">CALCITE-657</a>]
    `NullPointerException` when executing `JdbcAggregate.implement`
    method (Yuri Au Yong)
* Metadata
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-659">CALCITE-659</a>]
    Missing types in `averageTypeValueSize` method in `RelMdSize`
    (Jesus Camacho Rodriguez)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-650">CALCITE-650</a>]
    Add metadata for average size of a tuple in `SemiJoin` (Jesus
    Camacho Rodriguez)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-649">CALCITE-649</a>]
    Extend `splitCondition` method in `RelOptUtil` to handle multiple
    joins on the same key (Jesus Camacho Rodriguez)

#### Avatica features and bug-fixes
{: #avatica-1-2-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-670">CALCITE-670</a>]
  `AvaticaPreparedStatement` should support `execute()` and
  `executeUpdate()` (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-641">CALCITE-641</a>]
  Implement logging throughout Avatica server (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-646">CALCITE-646</a>]
  `AvaticaStatement.execute` method broken over remote JDBC (Yeong Wei
  and Julian Hyde)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-660">CALCITE-660</a>]
  Improve Avatica date support
* [<a href="https://issues.apache.org/jira/browse/CALCITE-655">CALCITE-655</a>]
  Implement `ConnectionSync` RPC (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-654">CALCITE-654</a>]
  Tighten up `AvaticaStatement.execute` semantics (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-658">CALCITE-658</a>]
  Cleanup dependency usage (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-652">CALCITE-652</a>]
  Move server pieces of `avatica` into `avatica-server` (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-651">CALCITE-651</a>]
  In `JdbcMeta`, convert property definitions to an enum (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-640">CALCITE-640</a>]
  Avatica server should expire stale connections/statements (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-639">CALCITE-639</a>]
  Open up permissions on avatica server components (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-637">CALCITE-637</a>]
  Implement Avatica `CloseConnection` RPC (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-636">CALCITE-636</a>]
  Connection isolation for Avatica clients (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-626">CALCITE-626</a>]
  Implement `CloseStatement` RPC (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-630">CALCITE-630</a>]
  Flesh out `AvaticaParameter.setObject` (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-627">CALCITE-627</a>]
  Add Avatica support for `getTableTypes`, `getColumns` (Xavier FH Leong)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-618">CALCITE-618</a>]
  Add Avatica support for `getTables` (Julian Hyde and Nick Dimiduk)

#### API changes
{: #api-1-2-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-617">CALCITE-617</a>]
  Check at initialization time in `CachingInvocationHandler` that MD provider
  is not null (Jesus Camacho Rodriguez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-638">CALCITE-638</a>]
  SQL standard `REAL` is 4 bytes, `FLOAT` is 8 bytes

#### Bug-fixes and internal changes
{: #fixes-1-2-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-672">CALCITE-672</a>]
  SQL `ANY` type should be nullable (Jinfeng Ni)
* Disable tests, pending
  [<a href="https://issues.apache.org/jira/browse/CALCITE-673">CALCITE-673</a>]
  Timeout executing joins against MySQL
* Fix traits in MongoDB adapter, and `NullPointerException` in `JdbcTest`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-662">CALCITE-662</a>]
  Query validation fails when an `ORDER BY` clause is used with `WITH CLAUSE`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-606">CALCITE-606</a>]
  Fix trait propagation and add test case
* Remove checkstyle Eclipse properties from git tracking
* [<a href="https://issues.apache.org/jira/browse/CALCITE-644">CALCITE-644</a>]
  Increase check style line limit to 100 chars (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-648">CALCITE-648</a>]
  Update `ProjectMergeRule` description for new naming convention (Jinfeng Ni)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-625">CALCITE-625</a>]
  `README.md` linking to the wrong page of `optiq-csv` (hongbin ma)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-632">CALCITE-632</a>]
  Sort order returned by `SUPERCLASS_COMPARATOR` in
  `ReflectiveRelMetadataProvider` is inconsistent (Jesus Camacho
  Rodriguez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-335">CALCITE-335</a>]
  Remove uses of linq4j `Functions.adapt`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-592">CALCITE-592</a>]
  Upgrade to Guava 14.0.1
* [<a href="https://issues.apache.org/jira/browse/CALCITE-596">CALCITE-596</a>]
  JDBC adapter incorrectly reads null values as 0 (Ng Jiunn Jye)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-633">CALCITE-633</a>]
  `WITH ... ORDER BY` cannot find table
* [<a href="https://issues.apache.org/jira/browse/CALCITE-614">CALCITE-614</a>]
  `IN` clause in `CASE` in `GROUP BY` gives `AssertionError`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-619">CALCITE-619</a>]
  Slim down dependencies in parent POM

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.1.0-incubating">1.1.0-incubating</a> / 2015-03-13
{: #v1-1-0}

This Calcite release makes it possible to exploit physical properties
of relational expressions to produce more efficient plans, introducing
collation and distribution as traits, `Exchange` relational operator,
and several new forms of metadata.

We add experimental support for streaming SQL.

This release drops support for JDK 1.6; Calcite now requires 1.7 or
later.

We have introduced static `create` methods for many sub-classes of
`RelNode`. We strongly suggest that you use these rather than
calling constructors directly.

#### New features
{: #new-features-1-1-0}

* SQL
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-602">CALCITE-602</a>]
    Streaming queries (experimental)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-588">CALCITE-588</a>]
    Allow `TableMacro` to consume maps and collections
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-583">CALCITE-583</a>]
    Operator `||` mishandles `ANY` type (Sean Hsuan-Yi Chu)
* Planner rule improvements
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-445">CALCITE-445</a>]
    Pull up filters rejected by a `ProjectableFilterableTable`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-600">CALCITE-600</a>]
    Use `SetOpFactory` in rules containing `Union` operator (Jesus
    Camacho Rodriguez)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-603">CALCITE-603</a>]
    Metadata providers for size, memory, parallelism
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-607">CALCITE-607</a>]
      Change visibility of constructor in metadata providers for size,
      memory, parallelism (Jesus Camacho Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-608">CALCITE-608</a>]
      Exception is thrown when `RelMdDistribution` for `Project`
      operator is called (Jesus Camacho Rodriguez)
* Collation and distribution as traits
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-88">CALCITE-88</a>]
    Add collation as a trait and a kind of `RelNode` metadata
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-569">CALCITE-569</a>]
    `ArrayIndexOutOfBoundsException` when deducing collation (Aman Sinha)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-581">CALCITE-581</a>]
    Add `LogicalSort` relational expression, and make `Sort` abstract
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-526">CALCITE-526</a>]
    Add `EnumerableMergeJoin`, which exploits sorted inputs
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-71">CALCITE-71</a>]
    Provide a way to declare that tables are sorted
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-576">CALCITE-576</a>]
    Make `RelCollation` trait and `AbstractRelNode.getCollationList` consistent
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-254">CALCITE-254</a>]
    Propagate `RelCollation` on aliased columns in `JoinRule`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-569">CALCITE-569</a>]
    `ArrayIndexOutOfBoundsException` when deducing collation
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-594">CALCITE-594</a>]
    Add `RelDistribution` trait and `Exchange` relational expression

#### API changes
{: #api-1-1-0}

* Many sub-classes of `RelNode` now have a static `create` method
  which automatically sets up traits such as collation and
  distribution. The constructors are not marked deprecated, but we
  strongly suggest that you use the `create` method if it exists.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-591">CALCITE-591</a>]
  Drop support for Java 1.6 (and JDBC 4.0)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-587">CALCITE-587</a>]
  Upgrade `jetty-server` to 9.2.7.v20150116 and port avatica-server `HttpServer`
  (Trevor Hartman)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-577">CALCITE-577</a>]
  Revert temporary API changes introduced in
  [<a href="https://issues.apache.org/jira/browse/CALCITE-575">CALCITE-575</a>]
* Add means to create `Context` instances by wrapping objects and by chaining
  contexts
* [<a href="https://issues.apache.org/jira/browse/CALCITE-599">CALCITE-599</a>]
  `EquiJoin` in wrong package (Jesus Camacho Rodriguez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-573">CALCITE-573</a>]
  Use user-given names in `RelOptUtil.createProject` and `createRename`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-572">CALCITE-572</a>]
  Remove `Project.flags` (methods are deprecated, to be removed before 2.0)

#### Bug-fixes and internal changes
{: #fixes-1-1-0}

* Remove the `LICENSE` file of calcite-example-csv (the former
  optiq-csv) and move its history into main history
* [<a href="https://issues.apache.org/jira/browse/CALCITE-615">CALCITE-615</a>]
  AvaticaParameter should be Jackson serializable (Nick Dimiduk)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-612">CALCITE-612</a>]
  Update AvaticaStatement to handle cancelled queries (Parth Chandra)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-605">CALCITE-605</a>]
  Reduce dependency on third-party maven repositories
* [<a href="https://issues.apache.org/jira/browse/CALCITE-611">CALCITE-611</a>]
  Method `setAggChildKeys` should take into account indicator columns of
  `Aggregate` operator (Jesus Camacho Rodriguez)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-566">CALCITE-566</a>]
  `ReduceExpressionsRule` requires planner to have an `Executor`
* Refactor `TableScanNode.create` method
* [<a href="https://issues.apache.org/jira/browse/CALCITE-593">CALCITE-593</a>]
  Validator in `Frameworks` should expand identifiers (Jinfeng Ni)
* Australian time-zones changed in `tzdata2014f`, Java 1.8.0_31
* [<a href="https://issues.apache.org/jira/browse/CALCITE-580">CALCITE-580</a>]
  Average aggregation on an `Integer` column throws `ClassCastException`
* In Travis, ask Surefire to print results to screen
* [<a href="https://issues.apache.org/jira/browse/CALCITE-586">CALCITE-586</a>]
  Prevent JSON serialization of `Signature.internalParameters`

## <a href="https://github.com/apache/calcite/releases/tag/calcite-1.0.0-incubating">1.0.0-incubating</a> / 2015-01-31
{: #v1-0-0}

Calcite's first major release.

Since the previous release we have re-organized the into the `org.apache.calcite`
namespace. To make migration of your code easier, we have described the
<a href="https://issues.apache.org/jira/secure/attachment/12681620/mapping.txt">mapping from old to new class names</a>
as an attachment to
[<a href="https://issues.apache.org/jira/browse/CALCITE-296">CALCITE-296</a>].

The release adds SQL support for `GROUPING SETS`, `EXTEND`, `UPSERT` and sequences;
a remote JDBC driver;
improvements to the planner engine and built-in planner rules;
improvements to the algorithms that implement the relational algebra,
including an interpreter that can evaluate queries without compilation;
and fixes about 30 bugs.

#### New features
{: #new-features-1-0-0}

* SQL
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-494">CALCITE-494</a>]
    Support `NEXT`/`CURRENT VALUE FOR` syntax for using sequences
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-492">CALCITE-492</a>]
    Support `UPSERT` statement in parser
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-493">CALCITE-493</a>]
    Add `EXTEND` clause, for defining columns and their types at query/DML time
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-497">CALCITE-497</a>]
    Support optional qualifier for column name references
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-356">CALCITE-356</a>]
    Allow column references of the form `schema.table.column`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-462">CALCITE-462</a>]
    Allow table functions in `LATERAL` expression
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-282">CALCITE-282</a>]
    Add `{fn QUARTER(date)}` function (Benoy Antony)
  * Grouping sets
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-370">CALCITE-370</a>]
      Support `GROUPING SETS`, `CUBE`, `ROLLUP` in SQL and algebra
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-512">CALCITE-512</a>]
      Add `GROUP_ID`,`GROUPING_ID`, `GROUPING` functions
* Planner rule improvements
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-92">CALCITE-92</a>]
    Optimize away `Project` that merely renames fields
  * Detect and merge duplicate predicates `AND(x, y, x)` to `AND(x, y)` in more
    circumstances
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-557">CALCITE-557</a>]
    Speed up planning by never creating `AbstractConverter`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-545">CALCITE-545</a>]
    When a projected expression can only have one value, replace with that
    constant
  * Grouping sets
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-542">CALCITE-542</a>]
      Support for `Aggregate` with grouping sets in `RelMdColumnOrigins` (Jesus
      Camacho Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-533">CALCITE-533</a>]
      Support for grouping sets in `FilterAggregateTransposeRule` (Jesus Camacho
      Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-532">CALCITE-532</a>]
      Support for grouping sets in `AggregateFilterTransposeRule` (Jesus Camacho
      Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-513">CALCITE-513</a>]
      Support for grouping sets in `AggregateProjectMergeRule` (Jesus Camacho
      Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-510">CALCITE-510</a>]
      Support for grouping sets in `AggregateExpandDistinctAggregatesRule` (Jesus
      Camacho Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-502">CALCITE-502</a>]
      Support for grouping sets in `AggregateUnionTransposeRule` (Jesus Camacho
      Rodriguez)
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-503">CALCITE-503</a>]
      Tests to check rules on `Aggregate` operator without grouping sets (Jesus
      Camacho Rodriguez)
* Algorithms
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-451">CALCITE-451</a>]
    Implement theta join, inner and outer, in enumerable convention
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-489">CALCITE-489</a>]
    Update `Correlate` mechanics and implement `EnumerableCorrelate` (aka nested
    loops join)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-544">CALCITE-544</a>]
    Implement `Union` in interpreter
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-562">CALCITE-562</a>]
    Implement inner `Join` in interpreter and improve handling of scalar expressions
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-543">CALCITE-543</a>]
    Implement `Aggregate` (including `GROUPING SETS`) in interpreter (Jacques
    Nadeau)
  * In progress towards
    [<a href="https://issues.apache.org/jira/browse/CALCITE-558">CALCITE-558</a>]
    add `BINDABLE` convention (but `ENUMERABLE` is still the default), and add
    `ArrayBindable` and `Scalar` interfaces
* Remote driver
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-93">CALCITE-93</a>]
    Calcite RPC server
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-94">CALCITE-94</a>]
    Remote JDBC driver
  * Make `JsonHandler` and `JsonService` thread-safe

#### API changes
{: #api-1-0-0}

* The great code re-org
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-296">CALCITE-296</a>]
    Re-organize package structure
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-419">CALCITE-419</a>]
    Naming convention for planner rules
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-306">CALCITE-306</a>]
    Standardize code style for "import package.*;"
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-474">CALCITE-474</a>]
    Clean up rule naming in order to support enabling/disabling rules
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-460">CALCITE-460</a>]
    Add `ImmutableBitSet` and replace uses of `BitSet`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-479">CALCITE-479</a>]
    Migrate `RelNode.getChildExps` to `RelNode.accept(RexShuttle)`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-527">CALCITE-527</a>]
    Drop `rowType` field and constructor/copy argument of `Calc`
* Add linq4j and example-csv modules
  * Remove unused packages in linq4j, and fix checkstyle issues in linq4j and csv
  * Add calcite-linq4j and calcite-example-csv as POM sub-modules
  * Import 'optiq-csv' project as 'example/csv/', and add Apache headers
  * Import 'linq4j' project, and add Apache headers
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-478">CALCITE-478</a>]
    Move CSV tutorial (Siva Narayanan)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-464">CALCITE-464</a>]
  Make parser accept configurable max length for SQL identifier
* [<a href="https://issues.apache.org/jira/browse/CALCITE-465">CALCITE-465</a>]
  Remove `OneRow` and `Empty` relational expressions; `Values` will suffice

#### Bug-fixes and internal changes
{: #fixes-1-0-0}

* Build improvements
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-541">CALCITE-541</a>]
    Update maven-source-plugin to 2.4 to get speedup in jdk 1.8
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-537">CALCITE-537</a>]
    Skip overwrite of `NOTICE`, `DEPENDENCIES`, and `LICENSE` files
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-538">CALCITE-538</a>]
    Generate `Parser.jj` only at first build
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-539">CALCITE-539</a>]
    Avoid rewrite of `org-apache-calcite-jdbc.properties`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-540">CALCITE-540</a>]
    Create git.properties file only at first build. This saves time in
    development at a cost of stale `git.properties`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-536">CALCITE-536</a>]
    Add `@PackageMarker` to `package-info.java` so maven-compiler skips
    compilation when the sources are unchanged
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-535">CALCITE-535</a>]
    Support skip overwrite in hydromatic-resource
* [<a href="https://issues.apache.org/jira/browse/CALCITE-582">CALCITE-582</a>]
  `EnumerableTableScan` broken when table has single column
* [<a href="https://issues.apache.org/jira/browse/CALCITE-575">CALCITE-575</a>]
  Variant of `ProjectRemoveRule` that considers a project trivial only if its
  field names are identical (John Pullokkaran)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-571">CALCITE-571</a>]
  `ReduceExpressionsRule` tries to reduce `SemiJoin` condition to non-equi
  condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-568">CALCITE-568</a>]
  Upgrade to a version of `pentaho-aggdesigner` that does not pull in
  `servlet-api`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-567">CALCITE-567</a>]
  Make `quidem` dependency have scope "test"
* [<a href="https://issues.apache.org/jira/browse/CALCITE-570">CALCITE-570</a>]
  `ReduceExpressionsRule` throws "duplicate key" exception
* [<a href="https://issues.apache.org/jira/browse/CALCITE-561">CALCITE-561</a>]
  Upgrade parent POM
* [<a href="https://issues.apache.org/jira/browse/CALCITE-458">CALCITE-458</a>]
  ArrayIndexOutOfBoundsException when using just a single column in interpreter
* Fix spurious extra row from `FULL JOIN`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-554">CALCITE-554</a>]
  Outer join over NULL keys generates wrong result
* [<a href="https://issues.apache.org/jira/browse/CALCITE-489">CALCITE-489</a>]
  Teach `CalciteAssert` to respect multiple settings
* [<a href="https://issues.apache.org/jira/browse/CALCITE-516">CALCITE-516</a>]
  `GROUP BY` on a `CASE` expression containing `IN` predicate fails (Aman Sinha)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-552">CALCITE-552</a>]
  Upgrade tpcds (which depends on an old version of guava)
* Copy identifier when fully-qualifying, so column aliases have the right case
* [<a href="https://issues.apache.org/jira/browse/CALCITE-548">CALCITE-548</a>]
  Extend `induce` method to return `CUBE` and `ROLLUP` (Jesus Camacho Rodriguez)
  * Simplify `Group.induce` by assuming that group sets are sorted
* Test case for
  [<a  href="https://issues.apache.org/jira/browse/CALCITE-212">CALCITE-212</a>]
  Join condition with `OR`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-550">CALCITE-550</a>]
  Case-insensitive matching of sub-query columns fails
  * Add more unit tests (Jinfeng Ni)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-448">CALCITE-448</a>]
  `FilterIntoJoinRule` creates filters containing invalid `RexInputRef`
* When registering a `RelNode`, be tolerant if it is equivalent to a `RelNode`
  with different traits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-547">CALCITE-547</a>]
  Set nullability while inferring return type of `item(any,...)` operator
* In Travis CI, enable containers, and cache `.m2` directory
* [<a href="https://issues.apache.org/jira/browse/CALCITE-534">CALCITE-534</a>]
  Missing implementation of `ResultSetMetaData.getColumnClassName` (Knut
  Forkalsrud)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-506">CALCITE-506</a>]
  Update `EnumerableRelImplementor.stash` so it is suitable for all kinds of
  classes
* Merge join algorithm for `Enumerable`s
* Efficient `Enumerable` over random-access list
* Add a test that calls all functions with arguments of all types that they
  claim to accept
* [<a href="https://issues.apache.org/jira/browse/CALCITE-511">CALCITE-511</a>]
  `copy` method in `LogicalAggregate` not copying the indicator value properly
* Add a model that has lattices and works against HSQLDB
* [<a href="https://issues.apache.org/jira/browse/CALCITE-509">CALCITE-509</a>]
  `RelMdColumnUniqueness` uses `ImmutableBitSet.Builder` twice, gets
  `NullPointerException`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-488">CALCITE-488</a>]
  `Enumerable<Holder>` does not work if where `Holder` is a custom class
  with a single field; Calcite tries to treat it as `SCALAR` due to premature
  `JavaRowFormat.optimize`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-352">CALCITE-352</a>]
  Throw exception if `ResultSet.next()` is called after `close()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-403">CALCITE-403</a>]
  `Enumerable` gives `NullPointerException` with `NOT` on nullable expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-469">CALCITE-469</a>]
  Update example/csv README.md instructions
* Document `WITH`, `LATERAL`, `GROUPING SETS`, `CUBE`, `ROLLUP`;
  add descriptions for all built-in functions and operators
* [<a href="https://issues.apache.org/jira/browse/CALCITE-470">CALCITE-470</a>]
  Print warning when column type hint is not understood;
  Update `EMPS.deptno` column Integer &rarr; int
* Fix `Linq4j.product`; the cartesian product of 0 attributes is one row of 0
  attributes
* Update link optiq-mat-plugin &rarr; mat-calcite-plugin
* [<a href="https://issues.apache.org/jira/browse/CALCITE-467">CALCITE-467</a>]
  Incorrect namespace in `package-info.java`
* Add headers, to appease the RAT
* [<a href="https://issues.apache.org/jira/browse/CALCITE-446">CALCITE-446</a>]
  CSV adapter should read from directory relative to the model file
* Add examples of scannable and filterable tables, matching
  [<a href="https://issues.apache.org/jira/browse/CALCITE-436">CALCITE-436</a>]
  Simpler SPI to query Table
* Fix `JdbcTest.testVersion` now that version is 1.0
* Update release HOWTO

## <a href="https://github.com/apache/calcite/releases/tag/calcite-0.9.2-incubating">0.9.2-incubating</a> / 2014-11-05
{: #v0-9-2}

A fairly minor release, and last release before we rename all of the
packages and lots of classes, in what we expect to call 1.0. If you
have an existing application, it's worth upgrading to this first,
before you move on to 1.0.

#### New features
{: #new-features-0-9-2}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-436">CALCITE-436</a>]
  Simpler SPI to query `Table`

#### API changes
{: #api-0-9-2}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-447">CALCITE-447</a>]
  Change semi-join rules to make use of factories
* [<a href="https://issues.apache.org/jira/browse/CALCITE-442">CALCITE-442</a>
  Add `RelOptRuleOperand` constructor that takes a predicate

#### Bug-fixes and internal changes
{: #fixes-0-9-2}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-397">CALCITE-397</a>]
  `SELECT DISTINCT *` on reflective schema gives `ClassCastException` at runtime
* Various lattice improvements.
* sqlline: Looking for class-path in inconsistent locations.
* Re-order test suite, so that fast tests are run first.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-444">CALCITE-444</a>]
  Filters wrongly pushed into full outer join
* Make it more convenient to unit test `RelMetadataQuery`, and add some more
  tests for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-443">CALCITE-443</a>]
* [<a href="https://issues.apache.org/jira/browse/CALCITE-443">CALCITE-443</a>]
  `getPredicates` from a Union is not correct
* Update references to web sites, git repositories, jira, mailing lists,
  travis CI now that [INFRA-8413] is fixed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-434">CALCITE-435</a>]
  `FilterAggregateTransposeRule` loses conditions that cannot be pushed
* [<a href="https://issues.apache.org/jira/browse/CALCITE-435">CALCITE-435</a>]
  `LoptOptimizeJoinRule` incorrectly re-orders outer joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-439">CALCITE-439</a>]
  `SqlValidatorUtil.uniquify()` may not terminate under some conditions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-438">CALCITE-438</a>]
  Push predicates through `SemiJoinRel`
* Add test case for `LIKE ... ESCAPE`.
* HOWTO: Modify release instructions.
* Update `DiffRepository` documentation.
* Add tests for windowed aggregates without `ORDER BY`. (Works already.)

## <a href="https://github.com/apache/calcite/releases/tag/calcite-0.9.1-incubating">0.9.1-incubating</a> / 2014-10-02
{: #v0-9-1}

This is the first release as Calcite. (The project was previously called Optiq.)

#### New features
{: #new-features-0-9-1}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-430">CALCITE-430</a>]
  Rename project from Optiq to Calcite
* [<a href="https://issues.apache.org/jira/browse/CALCITE-426">CALCITE-426</a>]
  Pool JDBC data sources, to make it easier to pool connections
* [<a href="https://issues.apache.org/jira/browse/CALCITE-416">CALCITE-416</a>]
  Execute logical `RelNode`s using an interpreter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-376">CALCITE-376</a>]
  Move `SqlRun` into its own artifact,
  <a href="https://github.com/julianhyde/quidem">Quidem</a>.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-269">CALCITE-269</a>]
  MongoDB result sets larger than 16MB
* [<a href="https://issues.apache.org/jira/browse/CALCITE-373">CALCITE-373</a>]
  `NULL` values in `NOT IN` sub-queries
* SQL functions:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-422">CALCITE-422</a>]
    Add `REGR_SXX` and `REGR_SYY` regression functions
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-421">CALCITE-421</a>]
    Add `COVAR_POP` and `COVAR_SAMP` aggregate functions
* Planner rules:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-425">CALCITE-425</a>]
    Add `FilterAggregateTransposeRule`, that pushes a filter through an
    aggregate
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-399">CALCITE-399</a>]
    Factorize common `AND` factors out of `OR` predicates
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-404">CALCITE-404</a>]
    `MergeProjectRule` should not construct `RexProgram`s for simple mappings
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-394">CALCITE-394</a>]
    Add `RexUtil.toCnf()`, to convert expressions to conjunctive normal form
    (CNF)
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-389">CALCITE-389</a>]
    `MergeFilterRule` should flatten `AND` condition
* Lattices:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-428">CALCITE-428</a>]
    Use optimization algorithm to suggest which tiles of a lattice to
    materialize
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-410">CALCITE-410</a>]
    Allow lattice tiles to satisfy a query by rolling up
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-406">CALCITE-406</a>]
    Add tile and measure elements to lattice model element
  * Now, a lattice can materialize an aggregate-join and use it in a subsequent
    query.
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-402">CALCITE-402</a>]
    Lattice should create materializations on demand
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-344">CALCITE-344</a>]
    Lattice data structure
* Field trimmer:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-408">CALCITE-408</a>]
    Make `FieldTrimmer` work with `RelNode` base classes
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-388">CALCITE-388</a>]
    Handle semi-joins in field trimmer
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-395">CALCITE-395</a>]
    Make `FieldTrimmer.trimFields(SetOp)` generate `ProjectRel` instead of
    `CalcRel`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-393">CALCITE-393</a>]
    If no fields are projected from a table, field trimmer should project a
    dummy expression

#### API changes
{: #api-0-9-1}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-413">CALCITE-413</a>]
  Add `RelDataTypeSystem` plugin, allowing different max precision of a
  `DECIMAL`
* In `Planner`, query de-correlation no longer requires state in a
  `SqlToRelConverter`.
* Factories:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-392">CALCITE-392</a>]
    `RelFieldTrimmer` should use factory to create new rel nodes
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-382">CALCITE-382</a>]
    Refactoring rules to use factories
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-398">CALCITE-398</a>]
    Move `CalcRel.createProject` methods to `RelOptUtil`
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-396">CALCITE-396</a>]
    Change return type of `JoinFactory.createJoin()`; add `SemiJoinFactory`

#### Bug-fixes and internal changes
{: #fixes-0-9-1}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-386">CALCITE-386</a>]
  Fix NOTICE
* Add tests inspired by Derby bugs.
* Add recent presentation to README.md.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-427">CALCITE-427</a>]
  Off-by-one issues in `RemoveDistinctAggregateRule`,
  `AggregateFilterTransposeRule`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-414">CALCITE-414</a>]
  Bad class name in `sqlline` shell script
* Bad package name in `package-info.java` was causing errors in Eclipse.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-412">CALCITE-412</a>]
  `RelFieldTrimmer`: when trimming `SortRel`, the collation and trait set don't
  match
* Add test case for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-411">CALCITE-411</a>]
  Duplicate column aliases
* [<a href="https://issues.apache.org/jira/browse/CALCITE-407">CALCITE-407</a>]
  `RemoveTrivialProjectRule` drops child node's traits
* [<a href="https://issues.apache.org/jira/browse/CALCITE-409">CALCITE-409</a>]
  `PushFilterPastProjectRule` should not push filters past windowed aggregates
* Fix tests on Windows.
* Don't load `FoodMartQuerySet` unless we have to. It's big.
* Enable connection pooling in test suite.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-384">CALCITE-384</a>]
  Add `apache-` prefix to tarball and directory within tarball
* Freeze hive fmpp > freemarker plugin dependency.
* Upgrade Janino
* Removed hardcoded foodmart schema information
* [<a href="https://issues.apache.org/jira/browse/CALCITE-387">CALCITE-387</a>]
  CompileException when cast TRUE to nullable boolean
* Temporary fix for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-390">CALCITE-390</a>]
  Transitive inference (`RelMdPredicates`) doesn't handle semi-join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-385">CALCITE-385</a>]
  Change comment style for Java headers
* Disable test that is inconistent between JDK 1.7 and 1.8.
* Fix `git-commit-id-plugin` error when running in Travis-CI.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-381">CALCITE-381</a>]
  Remove plugin versions from the `<plugins>` tag in root pom
* [<a href="https://issues.apache.org/jira/browse/CALCITE-383">CALCITE-383</a>]
  Each jar should have a `git.properties` file describing its exact version
* Fix `mvn site` on JDK 1.8 and enable in Travis-CI.
* Status icon based on master branch, not whichever branch happened to build
  most recently.
* HOWTO:
  * Document how to build from git, and how to get jars from maven repo.
  * Optiq web site
  * Template emails for Apache votes
  * Update JIRA cases following release
  * Instructions for making and verifying a release

## <a href="https://github.com/apache/calcite/releases/tag/optiq-0.9.0-incubating">0.9.0-incubating</a> / 2014-08-19
{: #v0-9-0}

This is the first release under the Apache incubator process.

#### New features
{: #new-features-0-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-371">CALCITE-371</a>]
  Implement `JOIN` whose `ON` clause contains mixed equi and theta
* [<a href="https://issues.apache.org/jira/browse/CALCITE-369">CALCITE-369</a>]
  Add `EnumerableSemiJoinRel`, implementation of semi-join in enumerable
  convention
* Add class `Strong`, for detecting null-rejecting predicates.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-368">CALCITE-368</a>]
  Add SemiJoinRule, planner rule to convert project-join-aggregate into semi-join
* [<a href="https://issues.apache.org/jira/browse/CALCITE-367">CALCITE-367</a>]
  `PushFilterPastJoinRule` should strengthen join type
* Add `EquiJoinRel`, base class for joins known to be equi-joins.
* Implement `CAST(<string> AS <datetime>)` and
  `<datetime> + <interval>`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-360">CALCITE-360</a>]
  Introduce a rule to infer predicates from equi-join conditions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-349">CALCITE-349</a>]
  Add heuristic join-optimizer that can generate bushy joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-346">CALCITE-346</a>]
  Add commutative join rule
* [<a href="https://issues.apache.org/jira/browse/CALCITE-347">CALCITE-347</a>]
  In `SqlRun`, add `!plan` command
* [<a href="https://issues.apache.org/jira/browse/CALCITE-314">CALCITE-314</a>]
  Allow simple UDFs based on methods
* [<a href="https://issues.apache.org/jira/browse/CALCITE-327">CALCITE-327</a>]
  Rules should use base class to find rule match & use factory for object
  creation
* [<a href="https://issues.apache.org/jira/browse/CALCITE-316">CALCITE-316</a>]
  In `SqlRun`, match output regardless of order if `ORDER BY` not present
* [<a href="https://issues.apache.org/jira/browse/CALCITE-300">CALCITE-300</a>]
  Support multiple parameters in `COUNT(DISTINCT x, y, ...)`

#### API changes
{: #api-0-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-343">CALCITE-343</a>]
  RelDecorrelator should build its own mappings, not inherit from SqlToRelConverter
* Remove deprecated methods.
* Convert `Hook` to use Guava `Function` (was linq4j `Function1`).
* Add fluent method `withHook`, to more easily add hooks in tests.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-321">CALCITE-321</a>]
  Add support for overriding implementation of `CompoundIdentifier` in
  `SqlParser`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-322">CALCITE-322</a>]
  Add support for `SqlExplain`, `SqlOrderBy` and `SqlWith` to support
  `SqlShuttle` use.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-323">CALCITE-323</a>]
  Override `SqlUnresolvedFunction.inferReturnType()` to return `ANY` type
  so framework implementors can support late bound function implementations.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-324">CALCITE-324</a>]
  Add `ViewExpander` for `Planner` in `Frameworks`. Expose additional
  properties of `ViewTable` to allow subclassing.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-247">CALCITE-247</a>]
  Add `Context` and `FrameworkConfig`

#### Bug-fixes and internal changes
{: #fixes-0-9-0}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-380">CALCITE-380</a>]
  Downgrade to Guava 11.0.2
* Move several .md files into new 'doc' directory, to keep the root directory simple.
* Add DISCLAIMER
* Update history and HOWTO
* [<a href="https://issues.apache.org/jira/browse/CALCITE-377">CALCITE-377</a>]
  UnregisteredDriver should catch, log and re-throw NoClassDefFoundError
* Inherit maven-release-plugin from Apache POM.
* Test case for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-373">CALCITE-373</a>]
  NOT IN and NULL values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-372">CALCITE-372</a>]
  Change `LoptOptimizeJoinRule` &amp; `PushFilterPast`* rules to use factory
* Upgrade `maven-checkstyle-plugin`.
* Add class `Holder`, a mutable slot that can contain one object.
* Remove the 2-minute wait at the top of the hour for tests of
  `CURRENT_TIME`, etc.
* Tune `ImmutableIntList`'s iterators.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-364">CALCITE-364</a>]
  Validator rejects valid `WITH ... ORDER BY` query
* [<a href="https://issues.apache.org/jira/browse/CALCITE-363">CALCITE-363</a>]
  Use `dependencyManagement` and `pluginManagement` in POM files
* Add `FilterFactory`.
* Add `README` file, incubation disclaimers, and how-to build and running tests.
* Add `KEYS` and start how-to for making snapshots and releases.
* Capital case component names; inherit license info from Apache parent POM.
* Only run `apache-rat` and `git-commit-id-plugin` in "release" maven profile.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-348">CALCITE-348</a>]
  Add Apache RAT as maven plugin
* Change license headers from "Julian Hyde" to "ASF"; add headers where missing.
* Fix build breakage on JDK 1.6 due to missing method `BitSet.previousClearBit`.
* Refactor test infrastructure to allow testing against heuristic bushy-join
  optimizer.
* Add methods and tests for BitSets, and re-organize tests.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-354">CALCITE-354</a>]
  Change maven groupId to "org.apache.optiq"
* Specify return type when calling `RexBuilder.makeCall`, if possible.
* Eliminate duplicate conditions in `RexProgramBuilder.addCondition`, not
  `RexBuilder.makeCall` as previously.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-345">CALCITE-345</a>]
  `AssertionError` in `RexToLixTranslator` comparing to date literal
* Restore `PushFilterPastJoinRule` to `RelDecorrelator`; interim pending
  [<a href="https://issues.apache.org/jira/browse/CALCITE-343">CALCITE-343</a>]
  fix.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-340">CALCITE-340</a>]
  Fix bug in `SqlToRelConverter` when push expressions in join conditions into
  `ProjectRel`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-313">CALCITE-313</a>]
  Query decorrelation fails
* While unifying a `RelNode` tree with a materialized view expression,
  switch representation to `MutableRel`s.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-305">CALCITE-305</a>]
  Unit test failure on release candidates
* [<a href="https://issues.apache.org/jira/browse/CALCITE-325">CALCITE-325</a>]
  Use Java list instead of Guava list to avoid null checks in case of
  `SqlTypeExplicitPrecedenceList`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-326">CALCITE-326</a>]
  Fix `RelOptUtil` `ANY` type check.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-303">CALCITE-303</a>]
  Migrate issue URLs
* [<a href="https://issues.apache.org/jira/browse/CALCITE-331">CALCITE-331</a>]
  Precision/scale compatibility checks should always succeed for `ANY` type
* In `SqlRun`, allow `!plan` after `!ok` for same SQL statement.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-318">CALCITE-318</a>]
  Add unit test for `SqlRun`
* Fix a bug where composite `SELECT DISTINCT` would return duplicate rows.

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.8">0.8</a> / 2014-06-27
{: #v0-8}

#### New features
{: #new-features-0-8}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-310">CALCITE-310</a>]
   Implement LEAD, LAG and NTILE windowed aggregates
* Reduce `COUNT(not-null-expression)` to `COUNT()`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-292">CALCITE-292</a>]
   Improve windowed aggregate return types
* [<a href="https://issues.apache.org/jira/browse/CALCITE-302">CALCITE-302</a>]
   Use heuristic rule to plan queries with large numbers of joins
* [<a href="https://issues.apache.org/jira/browse/CALCITE-283">CALCITE-283</a>]
  Add TPC-DS data generator
* [<a href="https://issues.apache.org/jira/browse/CALCITE-294">CALCITE-294</a>]
  Implement DENSE_RANK windowed aggregate function
* SqlRun utility
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-290">CALCITE-290</a>]
    Add `SqlRun`, an idempotent utility for running SQL test scripts
  * Add "!skip" command to SqlRun.
  * Add MySQL formatting mode to SqlRun.

#### API changes
{: #api-0-8}

* Re-organize planner initialization,
  to make it easier to use heuristic join order.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-301">CALCITE-301</a>]
  Add `Program` interface, a planner phase more general than current `RuleSet`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-263">CALCITE-263</a>]
  Add operand type that will cause a rule to fire when a new subset is created
* Clean up and document SqlKind.
  * Add `IS_NOT_TRUE` and `IS_NOT_FALSE` `SqlKind` enums.
  * Add `SqlKind.IS_NOT_NULL` enum value, and use where possible,
    including for `IS_NOT_UNKNOWN` operator.

#### Bug-fixes and internal changes
{: #fixes-0-8}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-312">CALCITE-312</a>]
  Trim non-required fields before `WindowRel`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-311">CALCITE-311</a>]
  Wrong results when filtering the results of windowed aggregation
* More tests for `WITH ... ORDER BY`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-309">CALCITE-309</a>]
  `WITH ... ORDER BY` query gives `AssertionError`
* Enable `MultiJoinRel` and some other planner rule tests.
* Add `ImmutableNullableList` and `UnmodifiableArrayList`,
  and remove calls to `Arrays.asList`.
* Add method `IntPair.zip`.
* Reimplement regular and windowed aggregates
* Switch from github to Apache JIRA for issues tracking.
  * In release history, update issue URLs from github to Apache JIRA
* The Apache mailing list is now the official mailing list. Add presentations.
* Add test for overloaded UDF.
* Add tests for `NOT IN` where sub-query returns NULL values.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-288">CALCITE-288</a>]
  Add tests for windowed aggregation based on Postgres reference queries
* [<a href="https://issues.apache.org/jira/browse/CALCITE-286">CALCITE-286</a>]
  Error casting MongoDB date
* [<a href="https://issues.apache.org/jira/browse/CALCITE-284">CALCITE-284</a>]
  Window functions range defaults to `CURRENT ROW`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-285">CALCITE-285</a>]
  Window functions throw exception without `ORDER BY`
* Test case for
  [<a href=“https://issues.apache.org/jira/browse/CALCITE-285”>CALCITE-285</a>].
* [<a href="https://issues.apache.org/jira/browse/CALCITE-281">CALCITE-281</a>]
  `EXTRACT` function's SQL return type is `BIGINT` but implemented as Java `int`

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.7">0.7</a> / 2014-05-13
{: #v0-7}

#### New features
{: #new-features-0-7}

* Implement table functions.
* Arrays and multi-sets:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-267">CALCITE-267</a>]
    Improve support for ARRAY data type
  * Better type information for JDBC Array; nested array now possible.
  * Implement `JOIN LATERAL` and `JOIN UNNEST`.
  * Implement the `UNNEST` relational operator, and various improvements
    to `ARRAY` and `MULTISET` data types.
  * Represent `ARRAY` columns as Java lists.
  * Implement `CARDINALITY(ARRAY)` SQL operator.
* Implement scalar sub-query in `SELECT` clause.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-273">CALCITE-273</a>]
  Support column alias in WITH queries (common table expressions)
* Windowed aggregates:
  * Aggregate over constants, e.g. `SUM(1) OVER (ROWS 10 PRECEDING)`;
  * `UNBOUNDED PRECEDING` window range;
  * Windowed aggregates computed over primitive scalars.
* Fix return type inference for aggregate calls. If the `GROUP BY` clause is
  empty, `SUM` may return null.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-37">CALCITE-37</a>]
  Document JSON model file format (as <a href="{{ site.sourceRoot }}/site/_docs/model.md">model.md</a>).
* [<a href="https://issues.apache.org/jira/browse/CALCITE-238">CALCITE-238</a>]
  Add adapter that generates TPC-H data
* Improve exception message in `AvaticaConnection`; add
  `ExceptionMessageTest`.
* Implement micro-benchmarks via
  <a href="https://openjdk.java.net/projects/code-tools/jmh/">JMH</a>.

#### API changes
{: #api-0-7}

* Provide an option to create root schema without the "metadata" schema.
* Schema SPI:
  * [<a href="https://issues.apache.org/jira/browse/CALCITE-175">CALCITE-175</a>]
    Modify Schema SPI to allow caching
  * Get sub-schemas defined by a Schema SPI, and cache their `OptiqSchema`
    wrappers. (Tobi Vollebregt and Julian Hyde)
* SqlAdvisor callable from client via JDBC.

#### Bug-fixes and internal changes
{: #fixes-0-7}

* Add Apache incubator proposal.
* Rename RELEASE.md to HISTORY.md.
* Upgrade maven-release-plugin.
* Upgrade to linq4j-0.3.
* Code generation improvements:
 * Move code-generation optimizer to linq4j;
 * Improve translation of strict functions;
 * Mark most methods in `SqlFunctions` as `@Deterministic`;
 * Support `static final` constants generated by linq4j.
 * Avoid excessive box and unbox of primitives when using `Object[]` storage.
 * In JDBC result set, avoid row computation on each accessor call.
* Test composite join conditions in various flavors of outer join.
* Use `fromTrait` of the just previously converted `RelNode` instead
  of the original `RelNode`.
* Disable a MongoDB test, pending
  [<a href="https://issues.apache.org/jira/browse/CALCITE-270">CALCITE-270</a>].
* Hush warnings from `SplunkAdapterTest` if Splunk is not available.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-252">CALCITE-252</a>]
  Scalar sub-query that returns 0 rows should become NULL value
* `SplunkAdapterTest` now uses the same Foodmart database as `JdbcTest`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-242">CALCITE-242</a>]
  SplunkAdapterTest fails
* Remove some obsolete classes.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-205">CALCITE-205</a>]
  Suspicious map.get in VolcanoPlanner.reregister

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.6">0.6</a> / 2014-04-11
{: #v0-6}

#### New features
{: #new-features-0-6}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-214">CALCITE-214</a>]
  Modify Frameworks to allow Schema to be re-used
  Obsoletes `name` field of `ReflectiveSchema`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-237">CALCITE-237</a>]
  Allow user-defined aggregate functions (UDAs) to be defined in a model
* [<a href="https://issues.apache.org/jira/browse/CALCITE-227">CALCITE-227</a>]
  Extend `EXTRACT` function to support `DATE`, `TIME` and `TIMESTAMP` values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-222">CALCITE-222</a>]
  User-defined table macros
* [<a href="https://issues.apache.org/jira/browse/CALCITE-179">CALCITE-179</a>]
  Optiq on Windows
  * Add `sqlline.bat` and fix issues running `sqlline` under Cygwin.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-195">CALCITE-195</a>]
  Push aggregation into MongoDB adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-193">CALCITE-193</a>]
  Implement OFFSET and LIMIT in MongoDB adapter
* [<a href="https://issues.apache.org/jira/browse/CALCITE-164">CALCITE-164</a>]
  Improve query performance of optiq over MongoDB
* Add Phoenix (HBase) SQL dialect (Bruno Dumon)

#### API changes
{: #api-0-6}

* Obsolete `RexImpTable.AggregateImplementor` and rename `AggImplementor2`.
  (**This is a breaking change**.)
* Convert `CombinedParser.jj` into freemarker template to allow
  custom parser implementations. (Venki Korukanti)
* Extend `Planner` to pass a custom `ConvertletTable` and custom SQL parser.
* In `Frameworks`, add a way to specify list of `TraitDef`s that will be used
  by planner. (Jinfeng Ni)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-198">CALCITE-198</a>]
  Use `RexExecutor` to evaluate projections and filters
* [<a href="https://issues.apache.org/jira/browse/CALCITE-219">CALCITE-219</a>]
  Parse `ALTER scope SET option = value` statement
* [<a href="https://issues.apache.org/jira/browse/CALCITE-215">CALCITE-215</a>]
  A Schema should not have to remember its name and parent
  (**This is a breaking change**.)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-180">CALCITE-180</a>]
  Common base class for TableFunction, ScalarFunction
  (**This is a breaking change**.)
* Add methods for dealing with symbols; deprecate
  `SqlLiteral.booleanValue(SqlNode)`, `SqlLiteral.symbolValue(SqlNode)`.
* Add `RelOptPlanner.clear()`; now it is safe to call `transform` twice.
  (Jinfeng Ni)
* Remove APIs deprecated for 0.5.
* Move around some operator classes and singletons.

#### Bug-fixes and internal changes
{: #fixes-0-6}

* Upgrade to linq4j-0.2.
* `FETCH` and `LIMIT` are ignored during SQL-to-RelNode translation.
  (Venki Korukanti)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-245">CALCITE-245</a>]
  Off-by-one translation of ON clause of JOIN
* [<a href="https://issues.apache.org/jira/browse/CALCITE-191">CALCITE-191</a>]
  Rotate time/date/timestamp vals to local timezone
* [<a href="https://issues.apache.org/jira/browse/CALCITE-244">CALCITE-244</a>]
  `RelOptTableImpl.create` always expects `QueryableTable` type in
  `OptiqSchema.TableEntry`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-225">CALCITE-225</a>]
  Optiq doesn't correctly decorrelate queries
* Clean up package-info.  Remove duplicates in test packages so they
  don't conflict with those in non-test packages.
* Add `Pair.adjacents(Iterable)`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-199">CALCITE-199</a>]
  Various `ANY` type conditions aren't correctly being considered
  (Jacques Nadeau)
* Add files to `.gitignore` that shouldn't be checked in when using
  Eclipse. (Jacques Nadeau)
* Add class `ControlFlowException`, and make it base class of
  existing control-flow exception classes.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-232">CALCITE-232</a>]
  Sum and avg of empty set should be null as per SQL specification
* Add `SqlUnresolvedFunction`, to improve how return type of
  user-defined functions is resolved. (Vladimir Sitnikov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-228">CALCITE-228</a>]
  Error while compiling generated Java code when using UDF in expression
* [<a href="https://issues.apache.org/jira/browse/CALCITE-226">CALCITE-226</a>]
  User-defined functions should work without explicit schema prefix
* [<a href="https://issues.apache.org/jira/browse/CALCITE-229">CALCITE-229</a>]
  Join between different JDBC schemas not implementable
* [<a href="https://issues.apache.org/jira/browse/CALCITE-230">CALCITE-230</a>]
  RemoveSortRule derives trait set from sort, should derive it from sort's child
* Test view and sub-query with `ORDER BY` and `LIMIT`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-223">CALCITE-223</a>]
  Add `NOTICE` and `LICENSE` files in all generated JAR files
* [<a href="https://issues.apache.org/jira/browse/CALCITE-209">CALCITE-209</a>]
  Consistent strategy for line-endings in tests
  Convert uses of `NL` in tests to Linux newline "\n".
  This makes string constants simpler.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-218">CALCITE-218</a>]
  Functions case sensitive when using `Lex.MYSQL`
* Add tests that a query with aggregate expressions in the `SELECT`
  clause is considered an aggregate query, even if there is no `GROUP BY`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-216">CALCITE-216</a>]
  Inconsistent use of provided operator table causes inability to
  add aggregate functions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-200">CALCITE-200</a>]
  Javadoc generation fails under JDK 1.8
* Add class `XmlOutput` (based on `org.eigenbase.xom.XMLOutput`) and remove
  dependency on eigenbase-xom.
* Performance: Don't create stack-trace for exceptions used for control-flow.
  (Vladimir Sitnikov)
* Performance: Tune `RexProgramBuilder` by using `Pair` rather than `String` as
  expression key. (Vladimir Sitnikov)
* Fix NPE using TRIM function with JDBC. (Bruno Dumon)
* Add dependency on
  <a href="https://github.com/julianhyde/hydromatic-resource">hydromatic-resource-maven-plugin</a>
  and obsolete our copy of the resource framework.
* Fix race condition in `SpaceList`.
* In planner, use `RelTrait.subsumes` rather than `equals` in an assert.
  (Jinfeng Ni)

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.5">0.5</a> / 2014-03-14
{: #v0-5}

#### New features
{: #new-features-0-5}

* Allow `quoting`, `quotedCasing`, `unquotedCasing`, and `caseSensitive`
  properties to be specified explicitly (Vladimir Sitnikov)
* Recognize more kinds of materializations, including filter-on-project (where
  project contains expressions) and some kinds of aggregation.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-128">CALCITE-128</a>]
  Support `WITH` queries (common table expressions)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-53">CALCITE-53</a>]
  Allow `WHEN` clause in simple `CASE` expression to have multiple values
* [<a href="https://issues.apache.org/jira/browse/CALCITE-156">CALCITE-156</a>]
  Optiq should recognize 'SYSTEM TABLE', 'JOIN', 'INDEX' as table types
* Support querying ARRAY columns from JDBC source. (Gabriel Reid)

#### API changes
{: #api-0-5}

* Add
  `ProjectRelBase.copy(RelTraitSet, RelNode, List<RexNode>, RelDataType)`
  and make `ProjectRelBase.copy(RelTraitSet, RelNode)` final.
  (**This is a breaking change** for sub-classes of `ProjectRelBase`.)
* Change `RexBuilder.makeRangeReference` parameter type.
* `RexBuilder.makeInputRef` replaces `RelOptUtil.createInputRef`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-160">CALCITE-160</a>]
  Allow comments in schema definitions
* [<a href="https://issues.apache.org/jira/browse/CALCITE-147">CALCITE-147</a>]
  Create a new kind of `SqlCall` that keeps operands in fields, not an operands
  array
  * Very widely used parse tree nodes with complex operands, including
    `SqlSelect`, `SqlJoin`, `SqlInsert`, and a new node type `SqlOrderBy`, are
    now sub-classes of `SqlCall` but not `SqlBasicCall`.
  * (**This is a breaking change** to code that assumes that, say,
    `SqlSelect` has an `operands` field.)
* Convert all enum constants to upper-case.
  (**This is a breaking change**.)

#### Bug-fixes and internal changes
{: #fixes-0-5}

* Generate optiq-core-VERSION-tests.jar not parent-VERSION-tests.jar.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-176">CALCITE-176</a>]
  ORDER BY expression doesn't work with SELECT \*
* Fix VARCHAR casts sent to hsqldb source (Bruno Dumon)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-143">CALCITE-143</a>]
  Remove dependency on eigenbase-resgen
* [<a href="https://issues.apache.org/jira/browse/CALCITE-173">CALCITE-173</a>]
  Case-insensitive table names are not supported for `Casing.UNCHANGED`
* `DATE.getLimit` now returns `Calendar` in GMT time zone (Vladimir Sitnikov)
* Set `en_US` locale in tests that match against error numbers, dates
  (Vladimir Sitnikov)
* Use 1 test thread per CPU to avoid thread starvation on dual core CPUs
  (Vladimir Sitnikov)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-174">CALCITE-174</a>]
  Move hsqldb to test scope
* Add unit tests for `RexExecutorImpl`.
* Correct JSON model examples in Javadoc comments. (Karel Vervaeke)
* Move test reference logs from `src/test/java` to `src/test/resources`
  (reduces the number of 'untracked files' reported by git)
* Tune `Util.SpaceList`, fix race condition, and move into new utility class
  `Spaces`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-163">CALCITE-163</a>]
  Equi-join warning
* [<a href="https://issues.apache.org/jira/browse/CALCITE-157">CALCITE-157</a>]
  Handle `SQLFeatureNotSupported` when calling `setQueryTimeout`
  (Karel Vervaeke)
* Fix Optiq on Windows. (All tests and checkstyle checks pass.)
* In checkstyle, support Windows-style file separator, otherwise build fails in
  Windows due to suppressions not used. (Vladimir Sitnikov)
* Enable MongoDB tests when `-Dcalcite.test.mongodb=true`.
* Cleanup cache exception-handling and an assert.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-153">CALCITE-153</a>]
  Error using MongoDB adapter: Failed to set setXIncludeAware(true)
* Disable spark engine unless Spark libraries are on the class path and
  `spark=true` is specified in the connect string.
* Fix path to `mongo-zips-model.json` in HOWTO. (Mariano Luna)
* Fix bug deriving the type of a join-key.
* Fix the value of `ONE_MINUS_EPSILON`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-158">CALCITE-158</a>]
  Optiq fails when call `Planner.transform()` multiple times, each with
  different ruleset
* [<a href="https://issues.apache.org/jira/browse/CALCITE-148">CALCITE-148</a>]
 Less verbose description of collation. Also, optimize `RelTraitSet` creation
 and amortize `RelTraitSet.toString()`.
* Add generics to SQL parser.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-145">CALCITE-145</a>]
  Unexpected upper-casing of keywords when using java lexer
* Remove duplicate `maven-source-plugin`.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-141">CALCITE-141</a>]
  Downgrade to guava-11.0.2. (This is necessary for Hadoop compatibility.
  Later versions of Guava can also be used.)
* Upgrade to spark-0.9.0. (Because this version of spark is available from
  maven-central, we can make optiq-spark part of the regular build, and remove
  the spark profile.)

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.4.18">0.4.18</a> / 2014-02-14
{: #v0-4-18}

#### API and functionality changes
{: #api-0-4-18}

* Configurable lexical policy
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-33">CALCITE-33</a>]
      SQL parser should allow different identifier quoting
    * [<a href="https://issues.apache.org/jira/browse/CALCITE-34">CALCITE-34</a>]
      Policy for case-sensitivity of identifiers should be configurable
    * New connect-string parameter "lex", with allowable values
      "ORACLE", "MYSQL", "SQL_SERVER", "JAVA" sets policy to be like those
      databases, in terms of quote string, whether quoted and unquoted
      identifiers are converted to upper/lower case, and whether
      identifiers are matched case-sensitively. "JAVA" is case-sensitive,
      even for unquoted identifiers. It should be possible
      for each connection to have its own settings for these. Objects
      shared between sessions (views, materialized views) might
      require more work.
    * Added various internals to make it easy for developers to do the
      right thing. When you need to look up a schema, table or
      column/field name, you should use a catalog reader, and it will
      apply the right case-sensitivity policy.
    * Enable optiq consumer to utilize different lexical settings in
      Frameworks/Planner. (Jacques Nadeau)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-135">CALCITE-115</a>]
  Add a PARSE_TREE hook point with SqlNode parameter
* Change planner rules to use `ProjectFactory` for creating
  projects. (John Pullokkaran)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-131">CALCITE-131</a>]
  Add interfaces for metadata (statistics)
  (**This is a breaking change**.)
* Update Avatica to allow `Cursor` & `Accessor` implementations to throw
  `SQLException`. (Jacques Nadeau)
* Separate cost model (`RelOptCostFactory`) from planner. Allow
  `VolcanoPlanner` to be sub-classed with different cost factory.
    * Remove references to VolcanoCost from RelSubset, so clients can
      use a different `RelOptCost`. (Harish Butani)
    * Make `VolcanoCost` immutable.
* Break `SqlTypeStrategies` into `OperandTypes`, `ReturnTypes` and
  `InferTypes`, and rename its static members to upper-case, per
  checkstyle. (**This is a breaking change**.)
* Add a mechanism for defining configuration parameters and have them
  appear in the responses to `AvaticaDatabaseMetaData` methods.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-113">CALCITE-113</a>]
  User-defined scalar functions
* Add rules to short-cut a query if `LIMIT 0` is present. Also remove
  sort, aggregation, join if their inputs are known to be empty, and
  propagate the fact that the relational expressions are known to be
  empty up the tree. (We already do this for union, filter, project.)
* `RexNode` and its sub-classes are now immutable.

#### Bug-fixes and internal changes
{: #fixes-0-4-18}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-61">CALCITE-16</a>]
  Upgrade to janino-2.7
* Upgrade to guava-15.0 (guava-14.0.1 still allowed), sqlline-1.1.7,
  maven-surefire-plugin-2.16, linq4j-0.1.13.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-136">CALCITE-136</a>]
  Support Hive dialect
* [<a href="https://issues.apache.org/jira/browse/CALCITE-138">CALCITE-138</a>]
  SqlDataTypeSpec.clone handles collection types wrong
* [<a href="https://issues.apache.org/jira/browse/CALCITE-137">CALCITE-137</a>]
  If a subset is created that is subsumed by an existing subset, its
  'best' is not assigned
    * If best rel in a Volcano subset doesn't have metadata, see if
      other rels have metadata.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-127">CALCITE-127</a>]
  EnumerableCalcRel can't support 3+ AND conditions (Harish Butani)
* Fix push-down of datetime literals to JDBC data sources.
* Add `Util.startsWith(List, List)` and `Util.hashCode(double)`.
* Add maven-checkstyle-plugin, enable in "verify" phase, and fix exceptions.
* Fix `SqlValidator` to rely on `RelDataType` to do field name matching.  Fix
  `RelDataTypeImpl` to correctly use the case sensitive flag rather than
  ignoring it.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-119">CALCITE-119</a>]
  Comparing Java type long with SQL type INTEGER gives wrong answer
* Enable multi-threaded testing, and fix race conditions.
    * Two of the race conditions involved involving trait caches. The
      other was indeterminacy in type system when precision was not
      specified but had a default; now we canonize TIME to TIME(0), for
      instance.
* Convert files to `us-ascii`.
* Work around
  [<a href="https://jira.codehaus.org/browse/JANINO-169">JANINO-169</a>].
* Refactor SQL validator testing infrastructure so SQL parser is
  configurable.
* Add `optiq-mat-plugin` to README.
* Fix the check for duplicate subsets in a rule match.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-112">CALCITE-112</a>]
  Java boolean column should be treated as SQL boolean
* Fix escaped unicode characters above 0x8000. Add tests for unicode
  strings.

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.4.17">0.4.17</a> / 2014-01-13
{: #v0-4-17}

#### API changes
{: #fixes-0-4-17}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-106">CALCITE-106</a>]
  Make `Schema` and `Table` SPIs simpler to implement, and make them
  re-usable across connections
  (**This is a breaking change**.)
* Make it easier to define sub-classes of rule operands. The new class
  `RelOptRuleOperandChildren` contains the children of an operand and
  the policy for dealing with them. Existing rules now use the new
  methods to construct operands: `operand()`, `leaf()`, `any()`, `none()`,
  `unordered()`. The previous methods are now deprecated and will be
  removed before 0.4.18. (**This is a breaking change**.)
* [<a href="https://issues.apache.org/jira/browse/CALCITE-101">CALCITE-101</a>]
  Enable phased access to the Optiq engine
* List-handling methods in `Util`: add methods `skipLast`, `last`, `skip`;
  remove `subList`, `butLast`.
* Convert `SqlIdentifier.names` from `String[]` to `ImmutableList<String>`.
* Rename `OptiqAssert.assertThat()` to `that()`, to avoid clash with junit's
  `Assert.assertThat()`.
* Usability improvements for `RelDataTypeFactory.FieldInfoBuilder`. It
  now has a type-factory, so you can just call `build()`.
* Rework `HepProgramBuilder` into a fluent API.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-105">CALCITE-105</a>]
  Externalize RelNode to and from JSON

#### Tuning
{: #tuning-0-4-17}

* If `EnumerableAggregateRel` has no aggregate functions, generate a
   call to `Enumerable.distinct()`, thereby saving the effort of
   building trivial accumulators.
* Default rule set now does not introduce `CalcRel` until a later phase
  of planning. This reduces the number of trivial projects and calcs
  created, merged, and elimated.
* Reduce the amount of time spent creating record types that
  already exist.
* More efficient implementation of `Util.isDistinct` for small lists.
* When an internal record has 0 fields, rather than generating a
  synthetic class and lots of instances that are all the same, use the
  new `Unit` class, which is a singleton.
* To take advantage of asymmetric hash join added recently in linq4j,
  tweak cost of `EnumerableJoinRel` so that join is cheaper if the
  larger input is on the left, and more expensive if it is a cartesian
  product.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-70">CALCITE-70</a>]
  Joins seem to be very expensive in memory
* Make planning process more efficient by not sorting the list of
  matched rules each cycle. It is sorted if tracing is enabled;
  otherwise we scan to find the most important element. For this list,
  replace `LinkedList` with `ChunkList`, which has an O(1) remove and add,
  a fast O(n) get, and fast scan.

#### Other
{: #other-0-4-17}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-87">CALCITE-87</a>]
  Constant folding
  * Rules for constant-expression reduction, and to simplify/eliminate
    `VALUES` operator.
* Graph algorithms: Implement breadth-first iterator and cycle-detector.
* Fix bug in planner which occurred when two `RelNode`s have identical
  digest but different row-type.
* Fix link to optiq-csv tutorial.
* Fix bugs in `RemoveTrivialProjectRule.strip`, `JdbcProjectRel.implement`
  and `SortRel.computeSelfCost`.
* Reformat code, and remove `@author` tags.
* Upgrade to eigenbase-xom-1.3.4, eigenbase-properties-1.1.4,
  eigenbase-resgen-1.3.6.
* Upgrade to linq4j-0.1.12.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-97">CALCITE-97</a>]
  Correlated EXISTS
* Fix a bug in `VolcanoCost`.
* Add class `FoodMartQuerySet`, that contains the 6,700 foodmart queries.
* Fix factory class names in `UnregisteredDriver`
* [<a href="https://issues.apache.org/jira/browse/CALCITE-96">CALCITE-96</a>]
  LIMIT against a table in a clone schema causes UnsupportedOperationException
* Disable spark module by default.
* Allow `CloneSchema` to be specified in terms of url, driver, user,
  password; not just dataSource.
* Wrap internal error in `SQLException`.

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.4.16">0.4.16</a> / 2013-11-24
{: #v0-4-16}

* [<a href="https://issues.apache.org/jira/browse/CALCITE-69">CALCITE-69</a>]
  Can't join on string columns and other problems with expressions in the join
  condition
* [<a href="https://issues.apache.org/jira/browse/CALCITE-74">CALCITE-74</a>]
  JOIN ... USING fails in 3-way join with UnsupportedOperationException.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-65">CALCITE-65</a>]
  Fix issues in the JDBC driver, and in particular to DatabaseMetaData methods,
  to make Squirrel-SQL run better.
* Fix JDBC column, table, schema names for when the table is not in a schema of
  depth 1.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-85">CALCITE-85</a>]
  Adding a table to the root schema causes breakage in OptiqPrepareImpl
* [<a href="https://issues.apache.org/jira/browse/CALCITE-84">CALCITE-84</a>]
  Extract Optiq's JDBC driver as a new JDBC driver framework, Avatica.
  Other projects can use this to implement a JDBC driver by implementing
  just a few methods. If you wish to use Optiq's JDBC driver, you will
  now need to include optiq-avatica.jar in addition to optiq-core.jar.
  Avatica does not depend on anything besides the standard Java library.
* Support for parameters in PreparedStatement.
* First steps in recognizing complex materializations. Internally we introduce a
  concept called a "star table", virtual table composed of real tables joined
  together via many-to-one relationships. The queries that define
  materializations and end-user queries are canonized in terms of star tables.
  Matching (not done yet) will then be a matter of looking for sort, groupBy,
  project. It is not yet possible to define a star in an Optiq model file.
* Add section to <a href="{{ site.sourceRoot }}/site/_docs/howto.md">HOWTO</a>
  on implementing adapters.
* Fix data type conversions when creating a clone table in memory.
* Fix how strings are escaped in JsonBuilder.
* Test suite now depends on an embedded hsqldb database, so you can run
  <code>mvn test</code> right after pulling from git. You can instead use a
  MySQL database if you specify '-Dcalcite.test.db=mysql', but you need to
  manually populate it.
* Fix a planner issue which occurs when the left and right children of join are
  the same relational expression, caused by a self-join query.
* [<a href="https://issues.apache.org/jira/browse/CALCITE-76">CALCITE-76</a>]
  Precedence of the item operator, <code>map[index]</code>; remove the space
  before '[' when converting parse tree to string.
* Allow <code>CAST(expression AS ANY)</code>, and fix an issue with the ANY type
  and NULL values.
* Handle null timestamps and dates coming out of JDBC adapter.
* Add <code>jdbcDriver</code> attribute to JDBC schema in model, for drivers
  that do not auto-register.
* Allow join rules to match any subclass of JoinRelBase.
* Push projects, filters and sorts down to MongoDB. (Fixes
  [<a href="https://issues.apache.org/jira/browse/CALCITE-57">CALCITE-57</a>],
  [<a href="https://issues.apache.org/jira/browse/CALCITE-60">CALCITE-60</a>] and
  [<a href="https://issues.apache.org/jira/browse/CALCITE-72">CALCITE-72</a>].)
* Add instructions for loading FoodMart data set into MongoDB, and how to enable
  tracing.
* Now runs on JDK 1.8 (still runs on JDK 1.6 and JDK 1.7).
* Upgrade to junit-4.11 (avoiding the dodgy junit-4.1.12).
* Upgrade to linq4j-0.1.11.

## <a href="https://github.com/apache/calcite/releases/tag/optiq-parent-0.4.15">0.4.15</a> / 2013-10-14
{: #v0-4-15}

* Lots of good stuff that this margin is too small to contain. See
  <a href="{{ site.sourceRoot }}/site/_docs/reference.md">SQL language reference</a> and
  <a href="{{ site.sourceRoot }}/site/_docs/model.md">JSON model reference</a>.

# Optiq-csv release history

Optiq-csv-0.3 was the last independent release of optiq-csv. From
calcite-0.9.2 onwards, the code was included as the
calcite-example-csv module.

* Upgrade to calcite-0.9.1
* Support gzip-compressed CSV and JSON files (recognized by '.gz' suffix)
* Cleanup, and fix minor timezone issue in a test
* Support for date types (date, time, timestamp) (Martijn van den Broek)
* Upgrade to optiq-0.8, optiq-avatica-0.8, linq4j-0.4
* Add support for JSON files (recognized by '.json' suffix)
* Upgrade maven-release-plugin to version 2.4.2
* Upgrade to optiq-0.6, linq4j-0.2
* Add NOTICE and LICENSE files in generated JAR file

## <a href="https://github.com/julianhyde/optiq-csv/releases/tag/optiq-csv-0.3">0.3</a> / 2014-03-21
{: #csv-v0-3}

* Upgrade to optiq-0.5
* Add workaround to
  [<a href="https://github.com/jline/jline2/issues/62">JLINE2-62</a>]
  to `sqlline.bat` (windows) and `sqlline` (windows using cygwin)
* Fix classpath construction: `sqlline.bat` copies dependencies to
  `target/dependencies`; `sqlline` constructs `target/classpath.txt`
* Build, checkstyle and tests now succeed on windows (both native and cygwin)
* Models can now contain comments
* [<a href="https://github.com/julianhyde/optiq-csv/issues/2">OPTIQ-CSV-2</a>]
  Update tutorial to reflect changes to Optiq's JDBC adapter

## <a href="https://github.com/julianhyde/optiq-csv/releases/tag/optiq-csv-0.2">0.2</a> / 2014-02-18
{: #csv-v0-2}

* Add test case for
  [<a href="https://issues.apache.org/jira/browse/CALCITE-112">CALCITE-112</a>]
* Add `sqlline.bat`, Windows SQL shell (based on fix for
  [<a href="https://issues.apache.org/jira/browse/DRILL-338">DRILL-338</a>])
* Upgrade to optiq-0.4.18, sqlline-1.1.7
* Return a single object for single-col enumerator (Gabriel Reid)
* Enable maven-checkstyle-plugin; fix checkstyle exceptions

## <a href="https://github.com/julianhyde/optiq-csv/releases/tag/optiq-csv-0.1">0.1</a> / 2014-01-13
{: #csv-v0-1}

* Add release notes and history
* Enable maven-release-plugin
* Upgrade to optiq-0.4.17, linq4j-0.1.12, sqlline-1.1.6
* Upgrade tutorial for new Schema and Table SPIs
* Fixes for optiq SPI changes in
  [<a href="https://issues.apache.org/jira/browse/CALCITE-106">CALCITE-106</a>]
* Enable oraclejdk8 in Travis CI
* Fix bug where non-existent directory would give NPE; instead print warning
* Add an example of a planner rule
* Add `CsvTableFactory`, an example of a custom table
* Add a view to tutorial
* Split into scenario with a "simple" schema that generates tables
  (`CsvTable`) that just execute and a "smart" schema that generates
  tables (`CsvSmartTable`) that undergo optimization
* Make `CsvEnumerator` a top-level class
* Implement the algorithms to sniff names and types from the first
  row, and to return an enumerator of all rows
* Read column types from header of CSV file

# Linq4j release history

Linq4j-0.4 was the last independent release of linq4j. From
calcite-0.9.2 onwards, the code was included as calcite-linq4j, and
features added to linq4j in a particular calcite release are described
with the other changes in that release.

## <a href="https://github.com/julianhyde/linq4j/releases/tag/linq4j-0.4">0.4</a> / 2014-05-28
{: #linq4j-v0-4}

* Fix <a href="https://github.com/julianhyde/linq4j/issues/27">#27</a>,
  "Incorrectly inlines non-final variable".
* Maven build process now deploys web site.
* Implement `Enumerable` methods: `any`, `all`,
  `contains` with `EqualityComparer`, `first`, `first` with predicate.

## <a href="https://github.com/julianhyde/linq4j/releases/tag/linq4j-0.3">0.3</a> / 2014-04-21
{: #linq4j-v0-3}

* Move optimizer visitor from optiq to linq4j; add
  `ExpressionType.modifiesLvalue` to avoid invalid inlining.
* Fix <a href="https://github.com/julianhyde/linq4j/issues/17">#17</a>,
  "Assign constant expressions to 'static final' members";
  add `@Deterministic` annotation to help deduce which expressions are
  constant.
* Multi-pass optimization: some of the variables might be avoided and
  inlined after the first pass.
* Various other peephole optimizations: `Boolean.valueOf(const)`,
  'not' expressions (`!const`, `!!a`, `!(a==b)`, `!(a!=b)`, `!(a>b)`,
  etc.),
  '?' expressions coming from `CASE` (`a ? booleanConstant : b` and `a
  ? b : booleanConstant`).
* Implement left, right and full outer join.
* Clean build on cygwin/Windows.

## <a href="https://github.com/julianhyde/linq4j/releases/tag/linq4j-0.2">0.2</a> / 2014-04-11
{: #linq4j-v0-2}

* Fix <a href="https://github.com/julianhyde/linq4j/issues/8">#8</a>,
  "Javadoc generation fails under JDK 1.8".
* Fix <a href="https://github.com/julianhyde/linq4j/issues/15">#15</a>,
  "`Expressions.ifThenElse` does not work".
* Use `HashMap` for searching of declarations to reuse; consider both
  `optimizing` and `optimize` flags when reusing.
* Implement `equals` and `hashCode` for expressions. Hash codes for
  complex expressions are cached into a field of the expression.
* Add example, `com.example.Linq4jExample`.
* Fix optimizing away parameter declarations in assignment target.
* Support Windows path names in checkstyle-suppresions.
* Support `Statement.toString` via `ExpressionWriter`.
* Use `AtomicInteger` for naming of `ParameterExpression`s to avoid
  conflicts in multithreaded usage
* Cleanup: use `Functions.adapt` rather than `new AbstractList`
* Add `NOTICE` and `LICENSE` files in generated JAR file.
* Optimize `select()` if selector is identity.
* Enable checkstyle.

## <a href="https://github.com/julianhyde/linq4j/releases/tag/linq4j-0.1.13">0.1.13</a> / 2014-01-20
{: #linq4j-v0-1-13}

* Remove spurious "null" generated when converting expression to string.
* Allow a field declaration to not have an initializer.
* Add `Primitive.defaultValue`.
* Enable `oraclejdk8` in <a href="https://travis-ci.org/julianhyde/linq4j">Travis CI</a>.

## <a href="https://github.com/julianhyde/linq4j/releases/tag/linq4j-0.1.12">0.1.12</a> / 2013-12-07
{: #linq4j-v0-1-12}

* Add release notes.
* Fix implementation of `Enumerable.asEnumerable` in
  `DefaultQueryable` (inherited by most classes that implement
  `Queryable`).

## <a href="https://github.com/julianhyde/linq4j/releases/tag/linq4j-0.1.11">0.1.11</a> / 2013-11-06
{: #linq4j-v0-1-11}

* Initial commit
