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

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.util.Util;

/**
 * Type factory whose {@link #createTypeWithNullableFields(RelDataType)}
 * makes each field nullable, but keeps the nullability of the fields inside
 * a ROW.
 *
 * <p>For example, it changes
 * {@code RecordType(INTEGER NOT NULL X, RecordType(INTEGER NOT NULL A) NOT NULL R)}
 * to {@code RecordType(INTEGER X, RecordType(INTEGER NOT NULL A) R)}.
 */
public class ShallowNullableTypeFactory extends JavaTypeFactoryImpl {
  public ShallowNullableTypeFactory(RelDataTypeSystem typeSystem) {
    super(typeSystem);
  }

  @Override public RelDataType createTypeWithNullableFields(RelDataType rowType) {
    return createStructType(rowType.getStructKind(),
        Util.transform(rowType.getFieldList(),
            field -> enforceTypeWithNullability(field.getType(), true)),
        rowType.getFieldNames());
  }
}
