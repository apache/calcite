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

import static java.util.Objects.requireNonNull;

/**
 * Parse tree node that represents a {@code JSON_TABLE} table reference.
 *
 * <p>Syntax:
 * <blockquote><pre>{@code
 * JSON_TABLE(jsonValue, rowPath
 *   COLUMNS (column [, column]...))
 * }</pre></blockquote>
 *
 * <p>where each {@code column} is a {@link SqlJsonTableColumn}.
 *
 * <p>The alias, as in {@code FROM bookclub, JSON_TABLE(...) AS jt}, is not part
 * of this node; like any other table reference, it is added by wrapping the
 * node in an {@code AS} call.
 *
 * <p>The unparse logic is in the operator rather than in this class, so that
 * a {@link org.apache.calcite.sql.SqlDialect} can override it by implementing
 * {@link org.apache.calcite.sql.SqlDialect#unparseCall}.
 */
public class SqlJsonTable extends SqlCall {

  public SqlNode jsonValue;
  public final SqlNode rowPath;
  public final SqlNodeList columns;

  static final Operator OPERATOR = new Operator();

  //~ Constructors -----------------------------------------------------------

  public SqlJsonTable(SqlParserPos pos, SqlNode jsonValue, SqlNode rowPath,
      SqlNodeList columns) {
    super(pos);
    this.jsonValue = requireNonNull(jsonValue, "jsonValue");
    this.rowPath = requireNonNull(rowPath, "rowPath");
    this.columns = requireNonNull(columns, "columns");
  }

  //~ Methods ----------------------------------------------------------------

  @Override public SqlOperator getOperator() {
    return OPERATOR;
  }

  @Override public List<SqlNode> getOperandList() {
    return ImmutableNullableList.of(jsonValue, rowPath, columns);
  }

  @SuppressWarnings("NullAway")
  @Override public void setOperand(int i, @Nullable SqlNode operand) {
    // Only 'jsonValue' is mutable. (It is required for validation.)
    switch (i) {
    case 0:
      jsonValue = operand;
      break;
    default:
      super.setOperand(i, operand);
    }
  }

  /** Operator for {@link SqlJsonTable}. */
  static class Operator extends SqlSpecialOperator {
    Operator() {
      // High precedence, as for a function call: the unparsed form is
      // self-delimiting, so it never needs parentheses.
      super(SqlKind.JSON_TABLE.name(), SqlKind.JSON_TABLE, 100);
    }

    @Override public SqlCall createCall(
        @Nullable SqlLiteral functionQualifier,
        SqlParserPos pos,
        @Nullable SqlNode... operands) {
      assert operands.length == 3;
      return new SqlJsonTable(pos, requireNonNull(operands[0], "jsonValue"),
          requireNonNull(operands[1], "rowPath"),
          requireNonNull((SqlNodeList) operands[2], "columns"));
    }

    @Override public void unparse(SqlWriter writer, SqlCall call,
        int leftPrec, int rightPrec) {
      final SqlJsonTable jsonTable = (SqlJsonTable) call;
      final SqlWriter.Frame frame = writer.startFunCall("JSON_TABLE");
      jsonTable.jsonValue.unparse(writer, 0, 0);
      writer.sep(",", true);
      jsonTable.rowPath.unparse(writer, 0, 0);
      SqlJsonTableColumn.unparseColumns(writer, jsonTable.columns);
      writer.endFunCall(frame);
    }
  }
}
