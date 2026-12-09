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

package org.apache.calcite.buildtools.buildext

import org.gradle.api.JavaVersion
import org.gradle.api.provider.ProviderFactory
import org.gradle.jvm.toolchain.JavaLanguageVersion
import org.gradle.jvm.toolchain.JavaToolchainService
import org.gradle.jvm.toolchain.JavaToolchainSpec
import org.gradle.jvm.toolchain.JvmVendorSpec

class CalciteJavaToolchains(
    service: JavaToolchainService,
    providers: ProviderFactory,
    buildVersion: Int
) {
    private val testVersion = providers.gradleProperty("jdkTestVersion")
    private val testVendor = providers.gradleProperty("jdkTestVendor")

    val hasTestSelection = testVersion.isPresent || testVendor.isPresent
    val testJavaVersion = testVersion.map(String::toInt).getOrElse(JavaVersion.current().majorVersion.toInt())

    val compiler = service.compilerFor {
        languageVersion.set(JavaLanguageVersion.of(buildVersion))
    }

    val testLauncher = service.launcherFor {
        selectTestJdk()
    }.map { launcher ->
        requireSupportedRuntime(launcher.metadata.javaRuntimeVersion)
        launcher
    }

    val javadocTool = service.javadocToolFor {
        selectTestJdk()
    }.map { tool ->
        requireSupportedRuntime(tool.metadata.javaRuntimeVersion)
        tool
    }

    private fun JavaToolchainSpec.selectTestJdk() {
        languageVersion.set(JavaLanguageVersion.of(testJavaVersion))
        testVendor.orNull?.let { vendor.set(vendorSpec(it)) }
    }

    private fun vendorSpec(name: String): JvmVendorSpec =
        when (name.lowercase()) {
            "adoptium", "eclipse", "temurin" -> JvmVendorSpec.ADOPTIUM
            "amazon", "corretto" -> JvmVendorSpec.AMAZON
            "azul", "zulu" -> JvmVendorSpec.AZUL
            "bellsoft", "liberica" -> JvmVendorSpec.BELLSOFT
            "microsoft" -> JvmVendorSpec.MICROSOFT
            else -> JvmVendorSpec.matching(name)
        }
}

fun requireSupportedRuntime(version: String) {
    val update = version.takeIf { it.startsWith("1.8.0_") }
        ?.removePrefix("1.8.0_")
        ?.takeWhile(Char::isDigit)
        ?.toIntOrNull()
    require(update == null || update >= 202) {
        "Apache Calcite requires Java 1.8.0u202 or later. The current Java version is $version"
    }
}
