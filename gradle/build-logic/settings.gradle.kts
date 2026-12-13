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
import java.io.StringReader
import java.util.Properties

rootProject.name = "calcite-build-logic"

val rootProperties = providers.fileContents(layout.settingsDirectory.file("../../gradle.properties"))
    .asText.orNull?.let { text -> Properties().apply { load(StringReader(text)) } }

fun rootProperty(key: String): String? = providers.gradleProperty(key).orNull ?: rootProperties?.getProperty(key)

dependencyResolutionManagement {
    repositories {
        if (rootProperty("enableMavenLocal")?.ifBlank { "true" }?.toBoolean() == true) {
            mavenLocal()
        }
        gradlePluginPortal()
        mavenCentral()
    }

    versionCatalogs.create("libs") {
        from(files("../libs.versions.toml"))
        val settingsPlugins = mapOf(
            "foojay-resolver" to "org.gradle.toolchains.foojay-resolver-convention",
            "develocity-core" to "com.gradle.develocity",
            "develocity-custom-user-data" to "com.gradle.common-custom-user-data-gradle-plugin"
        )
        for ((key, pluginId) in settingsPlugins) {
            val override = rootProperty("catalogVersion.$key") ?: rootProperty("$pluginId.version")
            if (override != null) {
                version(key, override)
            }
        }
    }
}
