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
package org.apache.calcite.adapter.geode.rel;

import org.apache.calcite.adapter.geode.util.GeodeUtils;
import org.apache.calcite.runtime.SpatialTypeFunctions;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.SchemaFactory;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.ScalarFunctionImpl;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;

import static org.apache.calcite.adapter.geode.util.GeodeUtils.createClientCache;
import static org.apache.calcite.linq4j.Nullness.castNonNull;

import static java.lang.Integer.parseInt;
import static java.util.Objects.requireNonNull;

/**
 * Factory that creates a {@link GeodeSchema}.
 */
@SuppressWarnings("UnusedDeclaration")
public class GeodeSchemaFactory implements SchemaFactory {

  public static final String LOCATOR_HOST = "locatorHost";
  public static final String LOCATOR_PORT = "locatorPort";
  public static final String REGIONS = "regions";
  public static final String PDX_SERIALIZABLE_PACKAGE_PATH = "pdxSerializablePackagePath";
  public static final String ALLOW_SPATIAL_FUNCTIONS = "spatialFunction";
  public static final String COMMA_DELIMITER = ",";

  public GeodeSchemaFactory() {
    // Do Nothing
  }

  @Override public synchronized Schema create(SchemaPlus parentSchema, String name,
      Map<String, Object> operand) {
    Map map = (Map) operand;
    String locatorHost = castNonNull((String) map.get(LOCATOR_HOST));
    int locatorPort = parseInt(castNonNull((String) map.get(LOCATOR_PORT)));
    String[] regionNames =
        requireNonNull((String) map.get(REGIONS),
            () -> "operand '" + REGIONS + "' is required for schema " + name)
            .split(COMMA_DELIMITER);
    String pdxSerializablePackagePath = (String) map.get(PDX_SERIALIZABLE_PACKAGE_PATH);
    // The operand is disabled by default; see CalciteSystemProperty.GEODE_PDX_PACKAGE_PATH_ALLOWED
    GeodeUtils.checkPdxPackagePathOperand(pdxSerializablePackagePath);

    boolean allowSpatialFunctions = true;
    if (map.containsKey(ALLOW_SPATIAL_FUNCTIONS)) {
      allowSpatialFunctions = Boolean.valueOf((String) map.get(ALLOW_SPATIAL_FUNCTIONS));
    }

    if (allowSpatialFunctions) {
      ScalarFunctionImpl.functions(SpatialTypeFunctions.class).forEach((fnName, function) ->
          parentSchema.add(fnName.toUpperCase(Locale.ROOT), function));
    }

    return new GeodeSchema(
        createClientCache(locatorHost, locatorPort, pdxSerializablePackagePath, true),
        Arrays.asList(regionNames));
  }
}
