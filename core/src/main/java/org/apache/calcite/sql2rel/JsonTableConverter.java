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
package org.apache.calcite.sql2rel;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlJsonTable;
import org.apache.calcite.sql.SqlJsonTableColumn;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.fun.SqlInternalOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;

import com.google.common.collect.ImmutableList;

import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import static org.apache.calcite.util.Static.RESOURCE;

import static java.util.Objects.requireNonNull;

/**
 * Converts a {@link SqlJsonTable} to relational algebra, by expanding it into
 * existing operators, so that no new kind of relational expression is needed.
 *
 * <p>Each level of the {@code JSON_TABLE} (the {@code JSON_TABLE} itself, and
 * each {@code NESTED PATH} clause that it contains) generates a collection of
 * rows, which is unnested. The rows are strings that contain JSON, and the
 * columns of that level are evaluated against them. For example,
 *
 * <blockquote><pre>{@code
 * JSON_TABLE(j, '$.a[*]' COLUMNS (
 *   n FOR ORDINALITY,
 *   x INTEGER PATH '$.x',
 *   NESTED PATH '$.b[*]' COLUMNS (y INTEGER PATH '$.y')))
 * }</pre></blockquote>
 *
 * <p>becomes
 *
 * <blockquote><pre>{@code
 * Project(n=[$1], x=[JSON_VALUE($0, '$.x')], y=[JSON_VALUE($2, '$.y')])
 *   Uncollect(passthrough=[0, 1], collection=[2], ordinality, outer)
 *     Project(row0, ordinality0, rows1=[$JSON_TABLE_ROWS($0, '$.b[*]')])
 *       Uncollect(ordinality)
 *         Project(rows0=[$JSON_TABLE_ROWS(j, '$.a[*]')])
 *           Values(1 row)
 * }</pre></blockquote>
 *
 * <p>The first argument of the {@code JSON_TABLE} can refer to items that are
 * to the left of it in the {@code FROM} clause. The reference is a
 * correlation variable, as for an {@code UNNEST}, and
 * {@link SqlToRelConverter} joins the result to the items on its left.
 *
 * <p>A column of a nested level is {@code NULL} if the nested path does not
 * match, because the nested {@code Uncollect} is an outer one.
 *
 * <p>More than one {@code NESTED PATH} at the same level is not supported (it
 * is the optional feature T827 of the SQL standard).
 */
class JsonTableConverter {
  /** Matches a path that has a mode, {@code lax} or {@code strict}. */
  private static final Pattern MODE_PATTERN =
      Pattern.compile("^\\s*(lax|strict)\\s+.+$",
          Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

  private final SqlToRelConverter.Blackboard bb;
  private final RelBuilder relBuilder;
  private final RexBuilder rexBuilder;
  private final SqlJsonTable jsonTable;
  /** Row type of the JSON_TABLE, as derived by the validator. */
  private final RelDataType rowType;

  JsonTableConverter(SqlToRelConverter.Blackboard bb, RelBuilder relBuilder,
      SqlJsonTable jsonTable, RelDataType rowType) {
    this.bb = requireNonNull(bb, "bb");
    this.relBuilder = requireNonNull(relBuilder, "relBuilder");
    this.rexBuilder = relBuilder.getRexBuilder();
    this.jsonTable = requireNonNull(jsonTable, "jsonTable");
    this.rowType = requireNonNull(rowType, "rowType");
  }

  /** Converts the JSON_TABLE. */
  RelNode convert() {
    // The paths and the columns at each level, outermost first.
    final List<SqlNode> paths = new ArrayList<>();
    final List<SqlNodeList> columnLists = new ArrayList<>();
    SqlNode path = jsonTable.rowPath;
    SqlNodeList columns = jsonTable.columns;
    for (;;) {
      paths.add(path);
      columnLists.add(columns);
      final SqlJsonTableColumn nested = findNested(columns);
      if (nested == null) {
        break;
      }
      path = requireNonNull(nested.path, "path");
      columns = requireNonNull(nested.nestedColumns, "nestedColumns");
    }

    // Each level adds two fields, the row and its ordinality, so the fields of
    // level i are at 2 * i and 2 * i + 1.
    final RexNode json = bb.convertExpression(jsonTable.jsonValue);
    relBuilder.push(LogicalValues.createOneRow(relBuilder.getCluster()));
    relBuilder.project(ImmutableList.of(rows(json, paths.get(0))),
        ImmutableList.of("ROWS0"));
    relBuilder.uncollect(ImmutableList.of("ROW0"), true, false, false);
    for (int level = 1; level < paths.size(); level++) {
      relBuilder.projectPlus(rows(relBuilder.field(2 * (level - 1)), paths.get(level)));
      final int rowsField =
          relBuilder.peek().getRowType().getFieldCount() - 1;
      relBuilder.uncollect(ImmutableBitSet.range(rowsField),
          ImmutableBitSet.of(rowsField), true, false, true);
    }

    final List<RexNode> exprs = new ArrayList<>();
    addColumns(columnLists.get(0), 0, exprs);
    relBuilder.project(exprs, rowType.getFieldNames());
    return relBuilder.build();
  }

  /** Returns the NESTED column in a list of columns, or null if there is none.
   *
   * @throws org.apache.calcite.runtime.CalciteContextException if there is
   * more than one */
  private static @Nullable SqlJsonTableColumn findNested(SqlNodeList columns) {
    SqlJsonTableColumn nested = null;
    for (SqlNode node : columns) {
      final SqlJsonTableColumn column = (SqlJsonTableColumn) node;
      if (column.columnType == SqlJsonTableColumn.ColumnType.NESTED) {
        if (nested != null) {
          throw SqlUtil.newContextException(column.getParserPosition(),
              RESOURCE.jsonTableSiblingNestedNotSupported());
        }
        nested = column;
      }
    }
    return nested;
  }

  /** Creates a call that returns the rows of a path in a JSON document. */
  private RexNode rows(RexNode json, SqlNode path) {
    return rexBuilder.makeCall(SqlInternalOperators.JSON_TABLE_ROWS, json,
        rexBuilder.makeLiteral(pathString(path)));
  }

  /** Adds an expression for each column of a level, and for the levels nested
   * in it, in the order in which they were declared. This is the order of the
   * fields of the row type. */
  private void addColumns(SqlNodeList columns, int level,
      List<RexNode> exprs) {
    for (SqlNode node : columns) {
      final SqlJsonTableColumn column = (SqlJsonTableColumn) node;
      switch (column.columnType) {
      case ORDINALITY:
        exprs.add(relBuilder.field(2 * level + 1));
        break;
      case REGULAR:
        exprs.add(jsonValue(column, level, exprs.size()));
        break;
      case EXISTS:
        exprs.add(jsonExists(column, level, exprs.size()));
        break;
      case NESTED:
        addColumns(requireNonNull(column.nestedColumns, "nestedColumns"),
            level + 1, exprs);
        break;
      default:
        throw new AssertionError(column.columnType);
      }
    }
  }

  /** Converts a regular column. It has the semantics of {@code JSON_VALUE}. */
  private RexNode jsonValue(SqlJsonTableColumn column, int level, int ordinal) {
    final List<RexNode> operands = new ArrayList<>();
    operands.add(relBuilder.field(2 * level));
    operands.add(columnPath(column));
    for (SqlNode behavior : column.behaviors) {
      operands.add(behavior(behavior));
    }
    return rexBuilder.makeCall(fieldType(ordinal), SqlStdOperatorTable.JSON_VALUE,
        operands);
  }

  /** Converts an EXISTS column. It has the semantics of
   * {@code JSON_EXISTS}, converted to the type of the column. */
  private RexNode jsonExists(SqlJsonTableColumn column, int level, int ordinal) {
    final RelDataType type = fieldType(ordinal);
    final RelDataTypeFactory typeFactory = rexBuilder.getTypeFactory();
    final List<RexNode> operands = new ArrayList<>();
    operands.add(relBuilder.field(2 * level));
    operands.add(columnPath(column));
    if (!column.behaviors.isEmpty()) {
      // The first element is the behavior; the second is "ON ERROR".
      operands.add(behavior(column.behaviors.get(0)));
    }
    final RexNode exists =
        rexBuilder.makeCall(
            typeFactory.createTypeWithNullability(
                typeFactory.createSqlType(SqlTypeName.BOOLEAN), true),
            SqlStdOperatorTable.JSON_EXISTS, operands);
    final RelDataType notNullType =
        typeFactory.createTypeWithNullability(type, false);
    switch (type.getSqlTypeName()) {
    case BOOLEAN:
      return rexBuilder.makeCast(type, exists);
    case TINYINT:
    case SMALLINT:
    case INTEGER:
    case BIGINT:
    case DECIMAL:
      // CASE WHEN exists THEN 1 WHEN NOT exists THEN 0 ELSE NULL END
      return rexBuilder.makeCall(type, SqlStdOperatorTable.CASE,
          ImmutableList.of(exists,
              rexBuilder.makeExactLiteral(BigDecimal.ONE, notNullType),
              rexBuilder.makeCall(SqlStdOperatorTable.NOT, exists),
              rexBuilder.makeExactLiteral(BigDecimal.ZERO, notNullType),
              rexBuilder.makeNullLiteral(type)));
    default:
      throw SqlUtil.newContextException(column.getParserPosition(),
          RESOURCE.jsonTableExistsTypeNotSupported(
              requireNonNull(column.name, "name").getSimple(), type.toString()));
    }
  }

  /** Returns the type of a field of the row type. */
  private RelDataType fieldType(int ordinal) {
    return rowType.getFieldList().get(ordinal).getType();
  }

  /** Converts the path of a column; if it does not have a PATH clause, the
   * path is derived from the name of the column. */
  private RexNode columnPath(SqlJsonTableColumn column) {
    final String path =
        column.path != null ? pathString(column.path) : withMode(column.defaultPath());
    return rexBuilder.makeLiteral(path);
  }

  /** Converts a symbol, such as {@code ERROR}, to a flag; or the expression
   * of a DEFAULT behavior, to an expression. */
  private RexNode behavior(SqlNode node) {
    if (node instanceof SqlLiteral
        && ((SqlLiteral) node).getTypeName() == SqlTypeName.SYMBOL) {
      return rexBuilder.makeFlag(
          requireNonNull(((SqlLiteral) node).getValueAs(Enum.class)));
    }
    return bb.convertExpression(node);
  }

  /** Returns the text of a path, which has a mode. */
  private static String pathString(SqlNode path) {
    return withMode(SqlLiteral.unchain(path).getValueAs(String.class));
  }

  /** Adds the mode {@code lax} to a path that does not have a mode.
   *
   * <p>The SQL standard, and MySQL, treat a missing member as an empty result,
   * which can trigger {@code ON EMPTY}; {@code strict} would treat it as an
   * error. (The functions {@code JSON_VALUE} and so on, in Calcite, treat a
   * path that does not have a mode as {@code strict}.) */
  private static String withMode(String path) {
    return MODE_PATTERN.matcher(path).matches() ? path : "lax " + path;
  }
}
