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
package org.apache.calcite.test;

import org.junit.jupiter.api.Test;

import static org.apache.calcite.test.Matchers.containsWithEpsilon;

import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;

/**
 * Tests for {@link Matchers}.
 */
class MatchersTest {
  /** Tests {@link Matchers#containsWithEpsilon(String, double)}. */
  @Test void testContainsWithEpsilon() {
    final String expected = "Sort(sort0=[$0]): cost = {7.0048032234040472E16 rows, 84006.35 cpu}";

    // The same doubles, as JDK 19 prints them
    final String jdk19 =
        "PLAN=Sort(sort0=[$0]): cost = {7.004803223404047E16 rows, 84006.35 cpu}\n";
    assertThat(jdk19, containsWithEpsilon(expected, 1e-9));

    // The first number differs by 1 percent
    final String otherCost =
        "PLAN=Sort(sort0=[$0]): cost = {7.074851255638087E16 rows, 84006.35 cpu}\n";
    assertThat(otherCost, not(containsWithEpsilon(expected, 1e-9)));
    assertThat(otherCost, containsWithEpsilon(expected, 0.02));

    // The numbers are equal, but the text between them differs
    final String otherPlan =
        "PLAN=Sort(sort0=[$1]): cost = {7.004803223404047E16 rows, 84006.35 cpu}\n";
    assertThat(otherPlan, not(containsWithEpsilon(expected, 1e-9)));

    // The second occurrence matches
    assertThat("x=0.1 x=0.5", containsWithEpsilon("x=0.5", 1e-9));
  }
}
