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
package org.apache.calcite.materialize;

import org.apache.calcite.adapter.java.ReflectiveSchema;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.test.schemata.hr.HrSchema;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Pair;

import com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Tests {@link MaterializationService}. */
class MaterializationServiceTest {
  @Test void testDefineTileReusesWiderTileForRollUp() {
    final CalciteSchema root = CalciteSchema.createRootSchema(false);
    final CalciteSchema hr = root.add("hr", new ReflectiveSchema(new HrSchema()));
    final Lattice.Builder builder = Lattice.builder(hr, "select * from \"emps\"");
    final Lattice lattice = builder.build();
    final ImmutableList<Lattice.Measure> measures =
        ImmutableList.of(builder.resolveMeasure("count", false, null));
    final ImmutableBitSet wider = ImmutableBitSet.of(0, 1);
    final ImmutableBitSet narrower = ImmutableBitSet.of(1);

    MaterializationService.setThreadLocal();
    final MaterializationService service = MaterializationService.instance();
    final Pair<CalciteSchema.TableEntry, TileKey> existing =
        service.defineTile(lattice, wider, measures, hr, true, false);
    assertNotNull(existing, "create a tile for {0, 1}");
    assertNull(service.defineTile(lattice, narrower, measures, hr, false, true),
        "exact lookup for {1}");
    assertEquals(existing, service.defineTile(lattice, narrower, measures, hr, false, false),
        "roll-up lookup for {1}");
  }
}
