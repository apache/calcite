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
package org.apache.calcite.sql.dialect;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJsonEmptyOrError;
import org.apache.calcite.sql.SqlJsonTable;
import org.apache.calcite.sql.SqlJsonTableColumn;
import org.apache.calcite.sql.SqlJsonValueEmptyOrErrorBehavior;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlWriter;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;

import org.jspecify.annotations.Nullable;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNull;

/**
 * Generates the MySQL syntax for {@code JSON_TABLE}.
 *
 * <p>The syntax is
 * <blockquote><pre>{@code
 * JSON_TABLE(expr, 'path' COLUMNS (column, ...)) [AS] alias
 *
 * column:
 *     name FOR ORDINALITY
 *   | name type PATH 'path' [{NULL | DEFAULT 'json' | ERROR} ON EMPTY]
 *                           [{NULL | DEFAULT 'json' | ERROR} ON ERROR]
 *   | name type EXISTS PATH 'path'
 *   | NESTED [PATH] 'path' COLUMNS (column, ...)
 * }</pre></blockquote>
 *
 * <p>and it differs from the standard syntax, as it is represented by
 * {@link SqlJsonTable}, in these ways:
 * <ul>
 * <li>A path must start with {@code $}. MySQL has no {@code lax} and
 *     {@code strict} modes, so a {@code lax} prefix is removed (MySQL's
 *     behavior is that of {@code lax}), and a {@code strict} path cannot be
 *     converted.
 * <li>{@code PATH} is required. If the column does not have one, the standard
 *     default, {@code '$.name'}, is written.
 * <li>The default value of an {@code ON EMPTY} or {@code ON ERROR} clause is
 *     a string that contains JSON, not an expression. A literal is converted
 *     to its JSON representation; other expressions cannot be converted.
 * <li>An {@code EXISTS} column cannot have an {@code ON ERROR} clause.
 * <li>{@code ON EMPTY} is written before {@code ON ERROR}.
 * <li>A {@code VARCHAR} column must have a length.
 * <li>A list of column aliases, as in {@code AS t (x, y)}, is not allowed.
 * <li>An alias is required; see below.
 * </ul>
 *
 * <p>MySQL requires an alias for {@code JSON_TABLE}. The alias is not part of
 * the {@link SqlJsonTable} node, but of the {@code AS} call that contains it.
 * If a {@code JSON_TABLE} is not the operand of an {@code AS} call, an alias
 * is generated, from the position of the {@code JSON_TABLE} in the original
 * query, such as {@code json_table_1_15}. (If a query has been validated with
 * identifier expansion, every {@code JSON_TABLE} already has an alias.) The
 * position is not unique for nodes that were not created by the parser, which
 * all have position 0, 0.
 *
 * <p>Like the other identifiers that the dialect writes, the names of
 * columns are written as they are in the parse tree, and so is the default
 * path that is derived from a name. MySQL has unquoted identifiers that keep
 * their case, and {@link MysqlSqlDialect#DEFAULT_CONTEXT} says so; a query that
 * was parsed using {@link MysqlSqlDialect#configureParser} therefore has the
 * names that were written in the original query.
 *
 * <p>Things that MySQL cannot represent are reported by throwing
 * {@link UnsupportedOperationException}, as other dialects do, rather than
 * by generating SQL that has a different meaning.
 */
final class MysqlJsonTableUnparser {
  /** Matches a path with a mode, such as {@code lax $.a} or
   * {@code strict$}; group 1 is the mode and group 2 is the rest. */
  private static final Pattern MODE_PATTERN =
      Pattern.compile("^\\s*(lax|strict)\\s*(\\$.*)$",
          Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

  private MysqlJsonTableUnparser() {}

  /** Unparses a JSON_TABLE. */
  static void unparse(SqlWriter writer, SqlJsonTable jsonTable,
      int rightPrec) {
    final boolean needsAlias = !hasAlias(rightPrec);
    final SqlWriter.Frame frame = writer.startFunCall("JSON_TABLE");
    jsonTable.jsonValue.unparse(writer, 0, 0);
    writer.sep(",", true);
    unparseString(writer, toMysqlPath(jsonTable.rowPath));
    unparseColumns(writer, jsonTable.columns);
    writer.endFunCall(frame);
    if (needsAlias) {
      final SqlParserPos pos = jsonTable.getParserPosition();
      writer.keyword("AS");
      writer.identifier("json_table_" + pos.getLineNum() + "_"
          + pos.getColumnNum(), true);
    }
  }

  /** Returns whether the JSON_TABLE that is being written has an alias, which
   * is written by the AS call that contains it.
   *
   * <p>The AS operator unparses its first operand with its own left
   * precedence as the right precedence; the other operators that can contain
   * a table reference, such as joins and SELECT, pass other values. (The
   * writer's current frame does not help: it is the frame that contains the
   * AS call.) */
  private static boolean hasAlias(int rightPrec) {
    return rightPrec == SqlStdOperatorTable.AS.getLeftPrec();
  }

  /** Checks that an AS call can be written in MySQL syntax.
   *
   * <p>MySQL does not allow a list of column aliases after the alias of a
   * JSON_TABLE, as in {@code AS t (x, y)}. (The names of the columns can be
   * changed in the COLUMNS clause.)
   *
   * @throws UnsupportedOperationException if it cannot */
  static void checkAlias(SqlCall asCall) {
    if (asCall.operandCount() > 2
        && asCall.operand(0).getKind() == SqlKind.JSON_TABLE) {
      throw unsupported("a list of column aliases for a JSON_TABLE, such as "
          + "'AS " + asCall.operand(1) + " (...)'");
    }
  }

  /** Unparses a column of a JSON_TABLE. */
  static void unparse(SqlWriter writer, SqlJsonTableColumn column) {
    switch (column.columnType) {
    case ORDINALITY:
      requireNonNull(column.name, "name").unparse(writer, 0, 0);
      writer.keyword("FOR");
      writer.keyword("ORDINALITY");
      break;
    case REGULAR:
      unparseNameAndType(writer, column);
      writer.keyword("PATH");
      unparseColumnPath(writer, column);
      unparseBehaviors(writer, column);
      break;
    case EXISTS:
      if (!column.behaviors.isEmpty()) {
        throw unsupported("an ON ERROR clause for an EXISTS column of "
            + "JSON_TABLE");
      }
      unparseNameAndType(writer, column);
      writer.keyword("EXISTS");
      writer.keyword("PATH");
      unparseColumnPath(writer, column);
      break;
    case NESTED:
      writer.keyword("NESTED");
      writer.keyword("PATH");
      unparseString(writer,
          toMysqlPath(requireNonNull(column.path, "path")));
      unparseColumns(writer,
          requireNonNull(column.nestedColumns, "nestedColumns"));
      break;
    default:
      throw new AssertionError(column.columnType);
    }
  }

  private static void unparseColumns(SqlWriter writer, SqlNodeList columns) {
    writer.keyword("COLUMNS");
    // Each column is unparsed by the dialect, which calls back to this class.
    writer.list(SqlWriter.FrameTypeEnum.PARENTHESES, SqlWriter.COMMA, columns);
  }

  private static void unparseNameAndType(SqlWriter writer,
      SqlJsonTableColumn column) {
    final SqlIdentifier name = requireNonNull(column.name, "name");
    final SqlDataTypeSpec dataType =
        requireNonNull(column.dataType, "dataType");
    // MySQL requires the length of a VARCHAR, and there is no length that
    // is a safe choice (the maximum depends on the character set).
    if (dataType.getTypeNameSpec() instanceof SqlBasicTypeNameSpec) {
      final SqlBasicTypeNameSpec spec =
          (SqlBasicTypeNameSpec) dataType.getTypeNameSpec();
      if (spec.getTypeName().getSimple().equals("VARCHAR")
          && spec.getPrecision() == RelDataType.PRECISION_NOT_SPECIFIED) {
        throw unsupported("a VARCHAR column of JSON_TABLE that does not have "
            + "a length, such as '" + name.getSimple() + "'");
      }
    }
    name.unparse(writer, 0, 0);
    dataType.unparse(writer, 0, 0);
  }

  /** Unparses the path of a column, or the default path if it does not have
   * one. */
  private static void unparseColumnPath(SqlWriter writer,
      SqlJsonTableColumn column) {
    if (column.path != null) {
      unparseString(writer, toMysqlPath(column.path));
    } else {
      unparseString(writer, column.defaultPath());
    }
  }

  /** Unparses the ON EMPTY and ON ERROR behaviors of a regular column.
   *
   * <p>The behaviors are held in a flat list; see {@link SqlJsonTableColumn}.
   * Each behavior is a symbol, followed by a default value if the symbol is
   * DEFAULT, followed by ON EMPTY or ON ERROR. */
  private static void unparseBehaviors(SqlWriter writer,
      SqlJsonTableColumn column) {
    final SqlNodeList list = column.behaviors;
    Behavior onEmpty = null;
    Behavior onError = null;
    for (int i = 0; i < list.size(); i++) {
      final SqlJsonValueEmptyOrErrorBehavior kind =
          ((SqlLiteral) list.get(i))
              .getValueAs(SqlJsonValueEmptyOrErrorBehavior.class);
      final SqlNode defaultValue;
      if (kind == SqlJsonValueEmptyOrErrorBehavior.DEFAULT) {
        defaultValue = list.get(++i);
      } else {
        defaultValue = null;
      }
      final SqlJsonEmptyOrError on =
          ((SqlLiteral) list.get(++i)).getValueAs(SqlJsonEmptyOrError.class);
      final Behavior behavior = new Behavior(kind, defaultValue);
      if (on == SqlJsonEmptyOrError.EMPTY) {
        onEmpty = behavior;
      } else {
        onError = behavior;
      }
    }
    // MySQL requires ON EMPTY to be before ON ERROR.
    if (onEmpty != null) {
      onEmpty.unparse(writer, "EMPTY");
    }
    if (onError != null) {
      onError.unparse(writer, "ERROR");
    }
  }

  /** Writes a string literal, using the quoting rules of the dialect. */
  private static void unparseString(SqlWriter writer, String s) {
    SqlLiteral.createCharString(s, SqlParserPos.ZERO).unparse(writer, 0, 0);
  }

  /** Converts a path to MySQL syntax, by removing the mode. */
  private static String toMysqlPath(SqlNode path) {
    if (path.getKind() != SqlKind.LITERAL
        && path.getKind() != SqlKind.LITERAL_CHAIN) {
      throw unsupported("a JSON_TABLE path that is not a string literal");
    }
    final String s = SqlLiteral.unchain(path).getValueAs(String.class);
    final Matcher matcher = MODE_PATTERN.matcher(s);
    if (!matcher.matches()) {
      return s;
    }
    if (requireNonNull(matcher.group(1), "mode").equalsIgnoreCase("strict")) {
      throw unsupported("strict JSON paths, such as '" + s + "'");
    }
    return requireNonNull(matcher.group(2), "path");
  }

  /** Converts the default value of a column to a JSON string. */
  private static String toJson(SqlNode node) {
    if (node.getKind() == SqlKind.LITERAL
        || node.getKind() == SqlKind.LITERAL_CHAIN) {
      final SqlLiteral literal = SqlLiteral.unchain(node);
      final Object value = literal.getValue();
      switch (literal.getTypeName()) {
      case NULL:
        return "null";
      case BOOLEAN:
        return value == null ? "null" : value.toString();
      case CHAR:
        return jsonString(literal.getValueAs(String.class));
      case DECIMAL:
      case DOUBLE:
        return requireNonNull(literal.toValue(), "value");
      default:
        break;
      }
    }
    throw unsupported("a default value of JSON_TABLE that is not a literal "
        + "of type character, numeric or boolean: " + node);
  }

  private static String jsonString(String s) {
    final StringBuilder b = new StringBuilder("\"");
    for (int i = 0; i < s.length(); i++) {
      final char c = s.charAt(i);
      switch (c) {
      case '"':
        b.append("\\\"");
        break;
      case '\\':
        b.append("\\\\");
        break;
      case '\n':
        b.append("\\n");
        break;
      case '\r':
        b.append("\\r");
        break;
      case '\t':
        b.append("\\t");
        break;
      default:
        if (c < 0x20) {
          b.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
        } else {
          b.append(c);
        }
      }
    }
    return b.append('"').toString();
  }

  private static UnsupportedOperationException unsupported(String what) {
    return new UnsupportedOperationException("MySQL dialect does not support "
        + what);
  }

  /** An ON EMPTY or ON ERROR behavior of a column. */
  private static class Behavior {
    final SqlJsonValueEmptyOrErrorBehavior kind;
    final @Nullable SqlNode defaultValue;

    Behavior(SqlJsonValueEmptyOrErrorBehavior kind,
        @Nullable SqlNode defaultValue) {
      this.kind = kind;
      this.defaultValue = defaultValue;
    }

    void unparse(SqlWriter writer, String on) {
      switch (kind) {
      case NULL:
        writer.keyword("NULL");
        break;
      case ERROR:
        writer.keyword("ERROR");
        break;
      case DEFAULT:
        writer.keyword("DEFAULT");
        unparseString(writer,
            toJson(requireNonNull(defaultValue, "defaultValue")));
        break;
      default:
        throw new AssertionError(kind);
      }
      writer.keyword("ON");
      writer.keyword(on);
    }
  }
}
