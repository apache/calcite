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
package org.apache.calcite.plan;

import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.linq4j.QueryProvider;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactoryImpl;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.calcite.util.trace.CalciteLogger;

import org.jspecify.annotations.Nullable;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * DataContext for evaluating a RexExpression.
 */
public class VisitorDataContext implements DataContext {
  private static final CalciteLogger LOGGER =
      new CalciteLogger(LoggerFactory.getLogger(VisitorDataContext.class.getName()));

  private final @Nullable Object[] values;

  public VisitorDataContext(@Nullable Object[] values) {
    this.values = values;
  }

  @Override public SchemaPlus getRootSchema() {
    throw new RuntimeException("Unsupported");
  }

  @Override public JavaTypeFactory getTypeFactory() {
    throw new RuntimeException("Unsupported");
  }

  @Override public QueryProvider getQueryProvider() {
    throw new RuntimeException("Unsupported");
  }

  @Override public @Nullable Object get(String name) {
    if (name.equals("inputRecord")) {
      return values;
    } else {
      return null;
    }
  }
  public static @Nullable DataContext of(RelNode targetRel, LogicalFilter queryRel) {
    return of(targetRel.getRowType(), queryRel.getCondition());
  }

  public static @Nullable DataContext of(RelDataType rowType, RexNode rex) {
    final int size = rowType.getFieldList().size();
    final List<RexNode> operands = ((RexCall) rex).getOperands();
    final RexNode firstOperand = operands.get(0);
    final RexNode secondOperand = operands.get(1);
    final Pair<Integer, ?> value = getValue(firstOperand, secondOperand);
    if (value != null) {
      final @Nullable Object[] values = new Object[size];
      int index = value.getKey();
      values[index] = value.getValue();
      return new VisitorDataContext(values);
    } else {
      return null;
    }
  }

  public static @Nullable DataContext of(RelDataType rowType,
      List<? extends Pair<RexInputRef, ? extends @Nullable RexNode>> usageList) {
    final int size = rowType.getFieldList().size();
    final @Nullable Object[] values = new Object[size];
    for (Pair<RexInputRef, ? extends RexNode> elem : usageList) {
      Pair<Integer, ?> value = getValue(elem.getKey(), elem.getValue());
      if (value == null) {
        LOGGER.warn("{} is not handled for {} for checking implication",
            elem.getKey(), elem.getValue());
        return null;
      }
      int index = value.getKey();
      values[index] = value.getValue();
    }
    return new VisitorDataContext(values);
  }

  /**
   * Extracts a value from a RexLiteral for use in DataContext.
   *
   * <p>Returns a Pair of (column index, value) if extraction is successful,
   * or null if the value cannot be extracted or is invalid.
   *
   * <p>Only value- and order-preserving casts may be stripped; other casts are
   * not evaluated or parsed. Returns null when:
   * <ul>
   *   <li>Arguments are not valid RexInputRef and RexLiteral</li>
   *   <li>Type conversion would overflow, truncate or fail to parse</li>
   *   <li>Type combination is unsupported</li>
   * </ul>
   *
   * <p>When null is returned, the containing optimization (e.g.,
   * materialized view substitution) cannot be applied and is skipped.
   *
   * @param inputRef the input reference (column)
   * @param literal the literal value to extract
   * @return a Pair of (column index, value) or null
   */
  public static @Nullable Pair<Integer, ? extends @Nullable Object> getValue(
      @Nullable RexNode inputRef, @Nullable RexNode literal) {
    if (inputRef == null || literal == null) {
      return null;
    }
    inputRef = RexUtil.removeValueAndOrderPreservingCast(inputRef);
    literal = RexUtil.removeValueAndOrderPreservingCast(literal);
    if (!(inputRef instanceof RexInputRef) || !(literal instanceof RexLiteral)
        || ((RexLiteral) literal).isNull()) {
      return null;
    }
    final Object value = convertLiteral(inputRef.getType(), (RexLiteral) literal);
    return value == null ? null : Pair.of(((RexInputRef) inputRef).getIndex(), value);
  }

  /** Converts a non-null comparison bound to the input's runtime type. */
  private static @Nullable Object convertLiteral(RelDataType type, RexLiteral literal) {
    final SqlTypeName kind = type.getSqlTypeName();
    final RelDataType from = literal.getType();
    if (kind == null) {
      return null;
    }
    if (SqlTypeUtil.isNumeric(type)) {
      return SqlTypeUtil.isNumeric(from) ? convertNumeric(type, literal) : null;
    }
    if (from.getSqlTypeName() != kind && !SqlTypeUtil.isCharacter(from)) {
      return null;
    }
    try {
      switch (kind) {
      case DATE:
        return SqlTypeUtil.isCharacter(from)
            ? new DateString(requireNonNull(literal.getValueAs(String.class))).getDaysSinceEpoch()
            : literal.getValueAs(Integer.class);
      case TIME:
        final TimeString time = SqlTypeUtil.isCharacter(from)
            ? new TimeString(requireNonNull(literal.getValueAs(String.class)))
            : requireNonNull(literal.getValueAs(TimeString.class));
        return time.equals(time.round(timePrecision(type))) ? time.getMillisOfDay() : null;
      case TIMESTAMP:
        final TimestampString ts = SqlTypeUtil.isCharacter(from)
            ? new TimestampString(requireNonNull(literal.getValueAs(String.class)))
            : requireNonNull(literal.getValueAs(TimestampString.class));
        return ts.equals(ts.round(timePrecision(type))) ? ts.getMillisSinceEpoch() : null;
      case CHAR:
      case VARCHAR:
        final String s = requireNonNull(literal.getValueAs(String.class));
        if (kind == SqlTypeName.CHAR && RelDataTypeFactoryImpl.isJavaType(type)) {
          return s.length() == 1 ? s.charAt(0) : null;
        }
        return SqlTypeUtil.comparePrecision(type.getPrecision(), s.length()) >= 0 ? s : null;
      default:
        return from.getSqlTypeName() == kind ? literal.getValue() : null;
      }
    } catch (IllegalArgumentException e) {
      LOGGER.debug("Cannot convert literal {} to {}", literal, type, e);
      return null;
    }
  }

  /** Uses exact conversions: getValueAs(Long.class) returns the unscaled
   * value of a DECIMAL, and the other integral conversions truncate or wrap. */
  private static @Nullable Number convertNumeric(RelDataType type, RexLiteral literal) {
    final RelDataType from = literal.getType();
    if (SqlTypeUtil.isApproximateNumeric(type)) {
      final double d = requireNonNull(literal.getValueAs(Double.class));
      if (!Double.isFinite(d)) {
        return null;
      }
      // An exact literal is bound only when its binary value equals the decimal
      // value, for example 10.0 but not 0.1. This is deliberately stricter
      // than SQL's numeric coercion.
      final Object original = literal.getValue();
      if (original instanceof BigDecimal
          && new BigDecimal(d).compareTo((BigDecimal) original) != 0) {
        return null;
      }
      if (type.getSqlTypeName() == SqlTypeName.REAL) {
        final float f = (float) d;
        return f == d ? f : null;
      }
      return d;
    }
    final BigDecimal value;
    if (SqlTypeUtil.isApproximateNumeric(from)) {
      // A widened INTEGER can be compared with 5.0, but not all BIGINT
      // values are distinct as DOUBLEs.
      final double d = requireNonNull(literal.getValueAs(Double.class));
      if (!Double.isFinite(d) || !RexUtil.isValueAndOrderPreservingCast(type, from)) {
        return null;
      }
      value = BigDecimal.valueOf(d);
    } else {
      value = requireNonNull(literal.getValueAs(BigDecimal.class));
    }
    try {
      switch (type.getSqlTypeName()) {
      case TINYINT:
        return value.byteValueExact();
      case SMALLINT:
        return value.shortValueExact();
      case INTEGER:
        return value.intValueExact();
      case BIGINT:
        return value.longValueExact();
      case DECIMAL:
        // A JavaType DECIMAL (from BigDecimal) has no declared precision or
        // scale, so any BigDecimal is representable. A SQL DECIMAL must be
        // able to hold the value without rounding or overflow.
        return (RelDataTypeFactoryImpl.isJavaType(type)
            || SqlTypeUtil.canBeRepresentedExactly(value, type)) ? value : null;
      default:
        return null;
      }
    } catch (ArithmeticException e) {
      return null;
    }
  }

  /** The runtime represents TIME and TIMESTAMP in milliseconds. */
  private static int timePrecision(RelDataType type) {
    final int p = type.getPrecision();
    return p == RelDataType.PRECISION_NOT_SPECIFIED ? 3 : Math.min(p, 3);
  }

}
