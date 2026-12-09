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
plugins {
    `java-platform`
}

// Note: Gradle allows to declare dependency on "bom" as "api",
// and it makes the constraints to be transitively visible
// However Maven can't express that, so the approach is to use Gradle resolution
// and generate pom files with resolved versions
// See https://github.com/gradle/gradle/issues/9866

javaPlatform {
    allowDependencies()
}

dependencies {
    api(platform(libs.jackson.bom)) {
        endorseStrictVersions()
    }

    constraints {
        // api means "the dependency is for both compilation and runtime"
        // runtime means "the dependency is only for runtime, not for compilation"
        // In other words, marking dependency as "runtime" would avoid accidental
        // dependency on it during compilation
        api(libs.hutool.all)
        api(libs.innodb.java.reader)
        api(libs.jcommander)
        api(libs.cassandra.java.driver.core)
        api(libs.embedded.redis)
        api(libs.oshi.core)
        api(libs.jcip.annotations)
        api(libs.errorprone.annotations)
        api(libs.errorprone.type.annotations)
        api(libs.guava)
        api(libs.protobuf.java)
        api(libs.uzaygezen.core)
        api(libs.h2)
        api(libs.json.path)
        api(libs.natty)
        api(libs.ojdbc8)
        api(libs.tpcds.teradata)
        api(libs.sketches.core)
        api(libs.commons.codec)
        api(libs.commons.io)
        api(libs.jts.core)
        api(libs.jts.io.common)
        api(libs.proj4j.core)
        api(libs.proj4j.epsg)
        api(libs.mongo.server.all)
        api(libs.mongo.server.core)
        api(libs.mongo.server.memory.backend)
        api(libs.tpch)
        api(libs.servlet.api)
        api(libs.joda.time)
        api(libs.junit4)
        api(libs.mysql.connector.java)
        api(libs.aggdesigner.algorithm)
        api(libs.chinook.data.hsqldb)
        api(libs.foodmart.data.hsqldb)
        api(libs.foodmart.data.json)
        api(libs.foodmart.queries)
        api(libs.quidem)
        api(libs.scott.data.hsqldb)
        api(libs.sql.logic.test)
        api(libs.steelwheels.data.hsqldb)
        api(libs.tpcds.hydromatic)
        api(libs.json.smart)
        api(libs.jna.core)
        api(libs.jna.platform)
        api(libs.opencsv)
        api(libs.arrow.memory.netty)
        api(libs.arrow.vector)
        api(libs.arrow.jdbc)
        api(libs.avatica.core)
        api(libs.avatica.server)
        api(libs.cassandra.all)
        api(libs.commons.dbcp2)
        api(libs.commons.math3)
        api(libs.commons.pool2)
        api(libs.commons.collections4)
        api(libs.commons.text)
        api(libs.geode.core)
        api(libs.hadoop.client)
        api(libs.hadoop.common)
        api(libs.httpclient)
        api(libs.httpcore)
        api(libs.kafka.clients)
        api(libs.kerb.client)
        api(libs.kerb.core)
        api(libs.kerb.simplekdc)
        api(libs.log4j2.api)
        api(libs.log4j2.core)
        api(libs.log4j2.slf4j.impl)
        api(libs.pig.core)
        api(libs.pig.unit)
        api(libs.spark.core.scala213)
        api(libs.apiguardian.api)
        api(libs.byte.buddy)
        api(libs.cassandra.unit)
        api(libs.janino.commons.compiler)
        api(libs.janino.core)
        api(libs.elasticsearch.lang.painless)
        api(libs.jetty.http)
        api(libs.jetty.security)
        api(libs.jetty.server)
        api(libs.jetty.util)
        api(libs.elasticsearch.rest.client)
        api(libs.elasticsearch.transport.netty4.client)
        api(libs.elasticsearch.server)
        api(libs.immutables.annotations)
        api(libs.immutables.processor)
        api(libs.hamcrest.date)
        api(libs.hamcrest.unified)
        api(libs.hamcrest.core)
        api(libs.hamcrest.library)
        api(libs.hsqldb)
        api(libs.java.diff)
        api(libs.jandex)
        api(libs.joou.java6)
        api(libs.jspecify)
        api(libs.jsoup)
        api(libs.junit.bom)
        api(libs.mockito.core)
        api(libs.mongodb.driver.sync)
        api(libs.asm.core)
        api(libs.asm.all)
        api(libs.asm.analysis)
        api(libs.asm.commons)
        api(libs.asm.tree)
        api(libs.asm.util)
        api(libs.postgresql)
        api(libs.scala.library)
        api(libs.slf4j.api)
        // TODO: https://issues.apache.org/jira/browse/CALCITE-4862
        // Eventually we should get rid of slf4j-log4j12 dependency but currently it is not possible
        // since certain modules (Pig, Piglet) have dependencies using directly Log4j 1.x APIs
        runtime(libs.slf4j.log4j12)
        api(libs.testcontainers)
        api(libs.jedis)
        api(libs.sqlline)
        runtime(libs.jmh.core)
        api(libs.jmh.generator.annprocess)
        runtime(libs.xalan)
        runtime(libs.xerces.impl)
        api(libs.jsr305)
    }
}
