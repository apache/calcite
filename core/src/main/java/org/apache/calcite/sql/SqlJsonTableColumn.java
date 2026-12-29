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
package org.apache.calcite.sql;

import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.util.ImmutableNullableList;

import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNull;

/**
 * Parse tree node that represents a column definition in the {@code COLUMNS}
 * clause of a {@link SqlJsonTable}.
 *
 * <p>There are four kinds of column; see {@link ColumnType}.
 * Syntax:
 * <blockquote><pre>{@code
 * column:
 *       name FOR ORDINALITY
 *   |   name type [ PATH path ] [ behavior ON EMPTY ] [ behavior ON ERROR ]
 *   |   name type EXISTS [ PATH path ] [ existsBehavior ON ERROR ]
 *   |   NESTED [ PATH ] path COLUMNS (column [, column]...)
 * }</pre></blockquote>
 *
 * <p>The {@code ON EMPTY} and {@code ON ERROR} behaviors are held in a flat
 * list, in the order in which they were written, in the same format as the
 * operands of {@code JSON_VALUE}: for example
 * {@code DEFAULT 10 ON EMPTY ERROR ON ERROR} is the list
 * <code>[DEFAULT, 10, ON EMPTY, ERROR, ON ERROR]</code>.
 * Whatever was written is preserved, so that the query can be unparsed to
 * the same text; the defaults ({@code NULL ON EMPTY NULL ON ERROR}) are not
 * filled in.
 *
 * <p>As with {@link SqlJsonTable}, the unparse logic is in the operator,
 * so that a dialect can override it.
 */
public class SqlJsonTableColumn extends SqlCall {

  /** The kinds of column that can occur in a {@code JSON_TABLE}. */
  public enum ColumnType implements Symbolizable {
    /** {@code name FOR ORDINALITY}. */
    ORDINALITY,
    /** {@code name type [PATH path] [behaviors]}. */
    REGULAR,
    /** {@code name type EXISTS [PATH path] [behavior ON ERROR]}. */
    EXISTS,
    /** {@code NESTED [PATH] path COLUMNS (...)}. */
    NESTED
  }

  public final ColumnType columnType;
  public final @Nullable SqlIdentifier name;
  public final @Nullable SqlDataTypeSpec dataType;
  public final @Nullable SqlNode path;
  public final SqlNodeList behaviors;
  public final @Nullable SqlNodeList nestedColumns;

  static final Operator OPERATOR = new Operator();

  /** Matches a name that can be used in a path without quotation marks. */
  private static final Pattern SIMPLE_KEY =
      Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]*");

  //~ Constructors -----------------------------------------------------------

  private SqlJsonTableColumn(SqlParserPos pos, ColumnType columnType,
      @Nullable SqlIdentifier name, @Nullable SqlDataTypeSpec dataType,
      @Nullable SqlNode path, SqlNodeList behaviors,
      @Nullable SqlNodeList nestedColumns) {
    super(pos);
    this.columnType = requireNonNull(columnType, "columnType");
    this.name = name;
    this.dataType = dataType;
    this.path = path;
    this.behaviors = requireNonNull(behaviors, "behaviors");
    this.nestedColumns = nestedColumns;
  }

  /** Creates a {@code name FOR ORDINALITY} column. */
  public static SqlJsonTableColumn ordinality(SqlParserPos pos,
      SqlIdentifier name) {
    return new SqlJsonTableColumn(pos, ColumnType.ORDINALITY, name, null, null,
        SqlNodeList.EMPTY, null);
  }

  /** Creates a {@code name type [PATH path] [behaviors]} column. */
  public static SqlJsonTableColumn regular(SqlParserPos pos,
      SqlIdentifier name, SqlDataTypeSpec dataType, @Nullable SqlNode path,
      SqlNodeList behaviors) {
    return new SqlJsonTableColumn(pos, ColumnType.REGULAR, name, dataType,
        path, behaviors, null);
  }

  /** Creates a {@code name type EXISTS [PATH path] [behavior ON ERROR]}
   * column. */
  public static SqlJsonTableColumn exists(SqlParserPos pos, SqlIdentifier name,
      SqlDataTypeSpec dataType, @Nullable SqlNode path,
      SqlNodeList behaviors) {
    return new SqlJsonTableColumn(pos, ColumnType.EXISTS, name, dataType, path,
        behaviors, null);
  }

  /** Creates a {@code NESTED [PATH] path COLUMNS (...)} column. */
  public static SqlJsonTableColumn nested(SqlParserPos pos, SqlNode path,
      SqlNodeList nestedColumns) {
    return new SqlJsonTableColumn(pos, ColumnType.NESTED, null, null, path,
        SqlNodeList.EMPTY, nestedColumns);
  }

  //~ Methods ----------------------------------------------------------------

  @Override public SqlOperator getOperator() {
    return OPERATOR;
  }

  @SuppressWarnings("NullAway")
  @Override public List<SqlNode> getOperandList() {
    return ImmutableNullableList.of(columnType.symbol(pos), name, dataType,
        path, behaviors, nestedColumns);
  }

  /** Returns the path that applies to a column that does not have a
   * {@code PATH} clause: the member of the current object that has the name of
   * the column, as in {@code $.name}. The name is quoted if it is not a simple
   * identifier, as in {@code $."a b"}.
   *
   * <p>The result has no mode ({@code lax} or {@code strict}). */
  public String defaultPath() {
    final String columnName = requireNonNull(name, "name").getSimple();
    if (SIMPLE_KEY.matcher(columnName).matches()) {
      return "$." + columnName;
    }
    return "$.\"" + columnName.replace("\\", "\\\\").replace("\"", "\\\"")
        + "\"";
  }

  /** Unparses a {@code COLUMNS (column, ...)} clause. */
  static void unparseColumns(SqlWriter writer, SqlNodeList columns) {
    writer.keyword("COLUMNS");
    writer.list(SqlWriter.FrameTypeEnum.PARENTHESES, SqlWriter.COMMA, columns);
  }

  /** Operator for {@link SqlJsonTableColumn}. */
  static class Operator extends SqlSpecialOperator {
    Operator() {
      // High precedence, so that a column in a list is not parenthesized.
      super(SqlKind.JSON_TABLE_COLUMN.name(), SqlKind.JSON_TABLE_COLUMN, 100);
    }

    @Override public SqlCall createCall(
        @Nullable SqlLiteral functionQualifier,
        SqlParserPos pos,
        @Nullable SqlNode... operands) {
      assert operands.length == 6;
      final ColumnType columnType =
          requireNonNull((SqlLiteral) operands[0], "columnType")
              .getValueAs(ColumnType.class);
      return new SqlJsonTableColumn(pos, columnType,
          (SqlIdentifier) operands[1], (SqlDataTypeSpec) operands[2],
          operands[3], requireNonNull((SqlNodeList) operands[4], "behaviors"),
          (SqlNodeList) operands[5]);
    }

    @Override public void unparse(SqlWriter writer, SqlCall call,
        int leftPrec, int rightPrec) {
      final SqlJsonTableColumn column = (SqlJsonTableColumn) call;
      switch (column.columnType) {
      case ORDINALITY:
        requireNonNull(column.name, "name").unparse(writer, 0, 0);
        writer.keyword("FOR");
        writer.keyword("ORDINALITY");
        break;
      case REGULAR:
      case EXISTS:
        requireNonNull(column.name, "name").unparse(writer, 0, 0);
        requireNonNull(column.dataType, "dataType").unparse(writer, 0, 0);
        if (column.columnType == ColumnType.EXISTS) {
          writer.keyword("EXISTS");
        }
        if (column.path != null) {
          writer.keyword("PATH");
          column.path.unparse(writer, 0, 0);
        }
        // Each element unparses itself: behavior symbols write their keyword,
        // "ON EMPTY" and "ON ERROR" are single symbols, and the expression
        // after DEFAULT is a normal expression.
        for (SqlNode behavior : column.behaviors) {
          behavior.unparse(writer, 0, 0);
        }
        break;
      case NESTED:
        writer.keyword("NESTED");
        writer.keyword("PATH");
        requireNonNull(column.path, "path").unparse(writer, 0, 0);
        unparseColumns(writer, requireNonNull(column.nestedColumns, "columns"));
        break;
      default:
        throw new AssertionError(column.columnType);
      }
    }
  }
}
