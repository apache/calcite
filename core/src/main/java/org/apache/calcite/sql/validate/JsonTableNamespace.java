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
package org.apache.calcite.sql.validate;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJsonEmptyOrError;
import org.apache.calcite.sql.SqlJsonTable;
import org.apache.calcite.sql.SqlJsonTableColumn;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

import java.util.ArrayList;
import java.util.List;

import static org.apache.calcite.util.Static.RESOURCE;

import static java.util.Objects.requireNonNull;

/**
 * Namespace for a {@code JSON_TABLE} table reference.
 *
 * <p>The row type has one field for each column of the {@code COLUMNS}
 * clause, in the order in which they are declared. The columns of a
 * {@code NESTED PATH} clause are included in the row type at the position of
 * the {@code NESTED} clause.
 *
 * <p>A {@code FOR ORDINALITY} column has type {@code INTEGER NOT NULL}, unless
 * it is in a nested clause. All other columns are nullable: a column is
 * {@code NULL} if its path does not match, and the columns of a nested clause
 * are {@code NULL} if the nested path does not match anything.
 *
 * <p>The first argument is validated in the scope that is passed to the
 * constructor, which contains the items that appear to the left of the
 * {@code JSON_TABLE} in the {@code FROM} clause. {@code JSON_TABLE} is
 * implicitly lateral, so the argument may refer to them.
 */
class JsonTableNamespace extends AbstractNamespace {
  private final SqlJsonTable jsonTable;
  private final SqlValidatorScope scope;

  JsonTableNamespace(SqlValidatorImpl validator, SqlJsonTable jsonTable,
      SqlValidatorScope scope, SqlNode enclosingNode) {
    super(validator, enclosingNode);
    this.jsonTable = requireNonNull(jsonTable, "jsonTable");
    this.scope = requireNonNull(scope, "scope");
  }

  @Override public SqlJsonTable getNode() {
    return jsonTable;
  }

  @Override protected RelDataType validateImpl(RelDataType targetRowType) {
    validateJsonValue();
    final RelDataTypeFactory.Builder builder =
        validator.getTypeFactory().builder();
    addColumns(jsonTable.columns, false, builder, new ArrayList<>());
    return builder.build();
  }

  /** Validates the first argument, which must be a character string (or of
   * unknown type) that contains a JSON document. */
  private void validateJsonValue() {
    final RelDataTypeFactory typeFactory = validator.getTypeFactory();
    validator.inferUnknownTypes(typeFactory.createSqlType(SqlTypeName.VARCHAR),
        scope, jsonTable.jsonValue);
    final SqlNode expanded = validator.expand(jsonTable.jsonValue, scope);
    jsonTable.setOperand(0, expanded);
    final RelDataType type = validator.deriveType(scope, expanded);
    if (!SqlTypeUtil.isCharacter(type)
        && type.getSqlTypeName() != SqlTypeName.ANY) {
      throw validator.newValidationError(expanded,
          RESOURCE.jsonTableInvalidJsonValueType(type.toString()));
    }
  }

  /** Validates the columns, and adds a field for each to a row type.
   *
   * @param columns Column definitions
   * @param nested Whether the columns are in a NESTED clause
   * @param builder Builder for the row type
   * @param names Names of the fields added so far, to detect duplicates
   */
  private void addColumns(SqlNodeList columns, boolean nested,
      RelDataTypeFactory.Builder builder, List<String> names) {
    final RelDataTypeFactory typeFactory = validator.getTypeFactory();
    for (SqlNode node : columns) {
      final SqlJsonTableColumn column = (SqlJsonTableColumn) node;
      final RelDataType type;
      switch (column.columnType) {
      case ORDINALITY:
        type =
            typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.INTEGER), nested);
        break;
      case REGULAR:
      case EXISTS:
        type =
            typeFactory.createTypeWithNullability(
                requireNonNull(column.dataType, "dataType")
                    .deriveType(validator),
                true);
        validateBehaviors(column, type);
        break;
      case NESTED:
        addColumns(requireNonNull(column.nestedColumns, "nestedColumns"),
            true, builder, names);
        continue;
      default:
        throw new AssertionError(column.columnType);
      }
      final SqlIdentifier id = requireNonNull(column.name, "name");
      final String name = id.getSimple();
      if (validator.catalogReader.nameMatcher().indexOf(names, name) >= 0) {
        throw validator.newValidationError(id,
            RESOURCE.duplicateColumnName(name));
      }
      names.add(name);
      builder.add(name, type);
    }
  }

  /** Validates the ON EMPTY and ON ERROR behaviors of a column.
   *
   * <p>The behaviors are held in a flat list; see {@link SqlJsonTableColumn}.
   * Each clause may occur at most once, and the expression of each DEFAULT
   * behavior is validated.
   *
   * @param column Column
   * @param columnType Type of the column, used to infer the type of any
   *                   dynamic parameter in a DEFAULT expression
   */
  private void validateBehaviors(SqlJsonTableColumn column,
      RelDataType columnType) {
    final SqlNodeList behaviors = column.behaviors;
    int emptyCount = 0;
    int errorCount = 0;
    for (int i = 0; i < behaviors.size(); i++) {
      final SqlNode behavior = behaviors.get(i);
      if (behavior instanceof SqlLiteral
          && ((SqlLiteral) behavior).getTypeName() == SqlTypeName.SYMBOL) {
        final Object symbol = ((SqlLiteral) behavior).getValue();
        if (symbol == SqlJsonEmptyOrError.EMPTY) {
          ++emptyCount;
        } else if (symbol == SqlJsonEmptyOrError.ERROR) {
          ++errorCount;
        }
      } else {
        // The expression of a DEFAULT behavior.
        validator.inferUnknownTypes(columnType, scope, behavior);
        final SqlNode expanded = validator.expand(behavior, scope);
        behaviors.set(i, expanded);
        validator.deriveType(scope, expanded);
      }
    }
    final SqlIdentifier id = requireNonNull(column.name, "name");
    if (emptyCount > 1) {
      throw validator.newValidationError(id,
          RESOURCE.jsonTableDuplicateBehavior(id.getSimple(), "ON EMPTY"));
    }
    if (errorCount > 1) {
      throw validator.newValidationError(id,
          RESOURCE.jsonTableDuplicateBehavior(id.getSimple(), "ON ERROR"));
    }
  }
}
