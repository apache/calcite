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
package org.apache.calcite.runtime;

import org.apache.calcite.adapter.enumerable.JavaRowFormat;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.function.Experimental;
import org.apache.calcite.rel.type.RelDataType;

import org.jspecify.annotations.Nullable;

/**
 * A cursor input with a known row type and lazily supplied rows.
 *
 * <p>Represents a {@code CURSOR(query)} argument during execution. Each row is an
 * {@code Object[]} in {@link JavaRowFormat#ARRAY} format, including rows with a
 * single column. Array entries follow the field order of {@link #getRowType()},
 * and SQL {@code NULL} values are represented by {@code null}.
 *
 * <p>Values use Calcite's internal Java representations. For example, the default
 * type factory represents {@code DATE} as an {@code Integer} number of days since
 * 1970-01-01 and {@code TIMESTAMP} as a {@code Long} number of milliseconds since
 * 1970-01-01. Custom type factories may use different Java representations.
 *
 * <p>Obtain a new enumerator from {@link #rows()} for each traversal. Support for
 * repeated enumeration depends on the backing {@link Enumerable}, and a new
 * enumeration may execute the input query again. The consumer must close every
 * enumerator it opens, including on early termination or failure.
 */
@Experimental
public interface CursorInput {
  /** Returns the column names and types in row array order. */
  RelDataType getRowType();

  /** Returns rows in Calcite's internal representation. */
  Enumerable<@Nullable Object[]> rows();
}
