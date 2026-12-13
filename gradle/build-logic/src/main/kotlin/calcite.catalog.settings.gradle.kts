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
import org.tomlj.Toml

val localCatalog = layout.settingsDirectory.file("gradle/libs.versions.toml")
val isRootBuild = localCatalog.asFile.isFile
val catalogFile = if (isRootBuild) localCatalog else layout.settingsDirectory.file("../gradle/libs.versions.toml")
val catalogName = catalogFile.asFile.name
val catalogText = providers.fileContents(catalogFile).asText
val catalog = Toml.parse(catalogText.get())
require(!catalog.hasErrors()) {
    "Cannot read $catalogName: ${catalog.errors().joinToString("\n")}"
}
val versions = requireNotNull(catalog.getTable("versions"))
val plugins = requireNotNull(catalog.getTable("plugins"))
val pluginDefinitions = plugins.keySet().associateWith { alias ->
    val definition = requireNotNull(plugins.getTable(listOf(alias)))
    val id = requireNotNull(definition.getString("id"))
    val versionKey = requireNotNull(definition.getString("version.ref")) {
        "Plugin alias '$alias' in $catalogName needs a version.ref entry."
    }
    id to versionKey
}

val legacyProperties = pluginDefinitions.values.associate { (id, versionKey) ->
    versionKey to "$id.version"
} + mapOf(
    "avatica" to "calcite.avatica.version",
    "hamcrest-release" to "hamcrest.version",
    "jna-core" to "jna.version",
    "junit-bom" to "junit5.version",
    "kotlin" to "kotlin.version",
    "mongo-server" to "mongo-java-server.version",
    "servlet-api" to "servlet.version",
    "tpcds-hydromatic" to "hydromatic.tpcds.version",
    "tpcds-teradata" to "teradata.tpcds.version",
    "uzaygezen-core" to "uzaygezen.version",
    "vlsi-release-buildsrc" to "com.github.vlsi.vlsi-release-plugins.version",
    "vlsi-release-main" to "com.github.vlsi.vlsi-release-plugins.version",
    "xerces-impl" to "xercesImpl.version"
)

val propertyPrefix = "catalogVersion."
val requestedVersions = providers.gradlePropertiesPrefixedBy(propertyPrefix).get()
    .mapKeys { (property, _) -> property.removePrefix(propertyPrefix) }
val unknownVersions = requestedVersions.keys - versions.keySet()
require(unknownVersions.isEmpty()) {
    val properties = unknownVersions.sorted().joinToString { "$propertyPrefix$it" }
    "Unknown catalog version properties: $properties. Use keys from [versions] in $catalogName."
}

val versionOverrides = versions.keySet().mapNotNull { key ->
    val version = requestedVersions[key] ?: providers.gradleProperty(legacyProperties[key] ?: "$key.version").orNull
    version?.let { key to it }
}.toMap()

dependencyResolutionManagement {
    versionCatalogs.create("libs") {
        if (!isRootBuild) {
            from(files(catalogFile))
        }
        versionOverrides.forEach { (key, value) -> version(key, value) }
    }
}

val (buildSrcPlugins, standardPlugins) = pluginDefinitions.entries.partition { (alias, _) ->
    alias.startsWith("buildsrc-")
}
val defaultPluginVersions = (standardPlugins + if (isRootBuild) emptyList() else buildSrcPlugins)
    .map { it.value }.associate { (id, key) ->
        id to (versionOverrides[key] ?: requireNotNull(versions.getString(listOf(key))))
    }
pluginManagement.resolutionStrategy.eachPlugin {
    if (requested.version == null) {
        defaultPluginVersions[requested.id.id]?.let { useVersion(it) }
    }
}

if (isRootBuild) {
    pluginManager.apply("org.gradle.toolchains.foojay-resolver-convention")
    pluginManager.apply("com.gradle.develocity")
    pluginManager.apply("com.gradle.common-custom-user-data-gradle-plugin")
}
