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
import org.apache.calcite.buildlogic.CalciteJavaToolchains
import org.apache.calcite.buildlogic.requireSupportedRuntime

plugins {
    `java-base`
}

val jdkBuildVersion = providers.gradleProperty("jdkBuildVersion").orNull?.toIntOrNull() ?: 25
val toolchains = CalciteJavaToolchains(the<JavaToolchainService>(), providers, jdkBuildVersion)
extensions.add("calciteJavaToolchains", toolchains)

// Java 8 releases before update 202 can generate invalid bytecode for some annotation usages.
requireSupportedRuntime(System.getProperty("java.version"))

allprojects {
    plugins.withType<JavaPlugin> {
        tasks.withType<JavaCompile>().configureEach {
            javaCompiler.set(toolchains.compiler)
            options.release.set(8)
        }
        if (toolchains.hasTestSelection) {
            tasks.withType<Test>().configureEach {
                javaLauncher.set(toolchains.testLauncher)
            }
        }
    }
    if (toolchains.hasTestSelection) {
        tasks.withType<Javadoc>().configureEach {
            javadocTool.set(toolchains.javadocTool)
        }
    }
}
