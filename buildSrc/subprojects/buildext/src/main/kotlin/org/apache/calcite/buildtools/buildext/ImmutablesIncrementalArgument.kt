/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.calcite.buildtools.buildext

import org.gradle.api.tasks.Input
import org.gradle.api.tasks.compile.CompileOptions
import org.gradle.process.CommandLineArgumentProvider

/**
 * Passes `-Aimmutables.gradle.incremental` to a compilation whose processor path holds the
 * Immutables processor, which then declares itself isolating, so Gradle compiles incrementally.
 * A compilation that runs other processors does not get the option: javac warns about an option
 * that no processor claims, and `-Werror` makes the warning an error.
 */
class ImmutablesIncrementalArgument(private val options: CompileOptions) : CommandLineArgumentProvider {
    @get:Input
    val immutablesOnProcessorPath: Boolean
        get() = options.annotationProcessorPath?.any { IMMUTABLES_PROCESSOR_JAR.matches(it.name) } == true

    override fun asArguments(): Iterable<String> =
        if (immutablesOnProcessorPath) listOf("-Aimmutables.gradle.incremental") else listOf()

    private companion object {
        // Matches value-2.8.8.jar and not value-annotations-2.8.8.jar
        val IMMUTABLES_PROCESSOR_JAR = Regex("""value-\d.*\.jar""")
    }
}
