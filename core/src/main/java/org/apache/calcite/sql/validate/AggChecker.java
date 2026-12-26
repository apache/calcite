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

import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.util.Litmus;

import com.google.common.collect.Iterables;

import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.apache.calcite.sql.SqlUtil.stripAs;
import static org.apache.calcite.util.Static.RESOURCE;

import static java.util.Objects.requireNonNull;

/**
 * Visitor which throws an exception if any component of the expression is not a
 * group expression.
 */
class AggChecker extends SqlBasicVisitor<@Nullable Void> {
  //~ Instance fields --------------------------------------------------------

  private final Deque<SqlValidatorScope> scopes = new ArrayDeque<>();
  private final List<SqlNode> extraExprs;
  private final List<SqlNode> measureExprs;
  private final List<SqlNode> groupExprs;
  private final boolean distinct;
  private final SqlValidatorImpl validator;

  //~ Constructors -----------------------------------------------------------

  /**
   * Creates an AggChecker.
   *
   * @param validator  Validator
   * @param scope      Scope
   * @param extraExprs Expressions in GROUP BY (or SELECT DISTINCT) clause,
   *                   that are therefore available
   * @param measureExprs Expressions that are the names of measures
   * @param groupExprs Expressions in GROUP BY (or SELECT DISTINCT) clause,
   *                   that are therefore available
   * @param distinct   Whether aggregation checking is because of a SELECT
   *                   DISTINCT clause
   */
  AggChecker(
      SqlValidatorImpl validator,
      AggregatingScope scope,
      List<SqlNode> extraExprs,
      List<SqlNode> measureExprs,
      List<SqlNode> groupExprs,
      boolean distinct) {
    this.validator = validator;
    this.extraExprs = extraExprs;
    this.measureExprs = measureExprs;
    this.groupExprs = groupExprs;
    this.distinct = distinct;
    this.scopes.push(scope);
  }

  //~ Methods ----------------------------------------------------------------

  boolean isGroupExpr(SqlNode e) {
    // Measures are compared exactly (without stripping an AS wrapper from
    // 'e'): a select item such as "count_plus_100 AS x" is not itself a
    // measure expression, and stripping its alias would bypass the
    // naked-measure check in visit(SqlIdentifier).
    for (SqlNode expr : measureExprs) {
      if (expr.equalsDeep(e, Litmus.IGNORE)) {
        return true;
      }
    }
    // A GROUP BY item may be a common column of a NATURAL/USING join that
    // was expanded with an AS wrapper (e.g. "EMP.DEPTNO AS DEPTNO"); an
    // ORDER BY reference to the underlying expression should match, so
    // strip the AS wrapper from both sides before comparing.
    final SqlNode e2 = stripAs(e);
    for (SqlNode expr : Iterables.concat(extraExprs, groupExprs)) {
      if (stripAs(expr).equalsDeep(e2, Litmus.IGNORE)) {
        return true;
      }
    }
    return false;
  }

  boolean isMeasureExp(SqlNode e) {
    for (SqlNode expr : measureExprs) {
      if (expr.equalsDeep(e, Litmus.IGNORE)) {
        return true;
      }
    }
    return false;
  }

  @Override public @Nullable Void visit(SqlIdentifier id) {
    if (id.isStar()) {
      // Star may validly occur in "SELECT COUNT(*) OVER w"
      return null;
    }

    if (!validator.config().nakedMeasuresInAggregateQuery()
        && isMeasureExp(id)) {
      SqlNode originalExpr = validator.getOriginal(id);
      throw validator.newValidationError(originalExpr,
          RESOURCE.measureIllegal());
    }

    if (isGroupExpr(id)) {
      return null;
    }

    // Is it a call to a parentheses-free function?
    final SqlCall call = validator.makeNullaryCall(id);
    if (call != null) {
      return call.accept(this);
    }

    SqlValidatorScope firstScope = scopes.getFirst();
    if (firstScope instanceof SqlLambdaScope) {
      SqlLambdaScope lambdaScope = (SqlLambdaScope) firstScope;
      if (lambdaScope.isParameter(id)) {
        return null;
      }
    }

    // Didn't find the identifier in the group-by list as is, now find
    // it fully-qualified.
    // TODO: It would be better if we always compared fully-qualified
    // to fully-qualified.
    final SqlQualified fqId = firstScope.fullyQualify(id);
    if (isGroupExpr(fqId.identifier)) {
      return null;
    }

    // Outer references are not governed by the GROUP BY list of this
    // aggregate query; they are validated in their own enclosing scope.
    if (isOuterReference(firstScope, fqId)) {
      return null;
    }
    throw notGroupExpr(id);
  }

  private CalciteContextException notGroupExpr(SqlIdentifier id) {
    final SqlNode originalExpr = validator.getOriginal(id);
    final String exprString = originalExpr.toString();
    return validator.newValidationError(originalExpr,
        distinct
            ? RESOURCE.notSelectDistinctExpr(exprString)
            : RESOURCE.notGroupExpr(exprString));
  }

  /** Checks that each column of the outer query that a sub-query uses is a group
   * expression. */
  private void checkSubQuery(SqlCall subQuery) {
    // Validate the sub-query, which resolves its identifiers.
    final SqlValidatorNamespace subQueryNs = validator.getNamespace(subQuery);
    if (subQueryNs != null) {
      subQueryNs.getRowType();
    }
    final SelectScope selectScope =
        requireNonNull(SqlValidatorUtil.getEnclosingSelectScope(scopes.getLast()),
            "selectScope");
    subQuery.accept(new SubQueryAggChecker(selectScope.getChildren()));
  }

  /** Returns whether an identifier refers to a scope outside this aggregate. */
  private boolean isOuterReference(SqlValidatorScope scope, SqlQualified fqId) {
    if (!(scope instanceof AggregatingSelectScope) || fqId.prefixLength <= 0) {
      return false;
    }

    final SqlValidatorScope currentSelectScope = ((AggregatingSelectScope) scope).parent;
    final SqlValidatorScope.ResolvedImpl resolved = new SqlValidatorScope.ResolvedImpl();
    scope.resolve(fqId.prefix(), validator.catalogReader.nameMatcher(), false, resolved);
    return resolved.count() == 1 && !resolved.only().scope.isWithin(currentSelectScope);
  }

  @Override public @Nullable Void visit(SqlCall call) {
    final SqlValidatorScope scope =
        requireNonNull(scopes.peek(), () -> "scope for " + call);
    if (call.getOperator().isAggregator()) {
      if (distinct) {
        if (scope instanceof AggregatingSelectScope) {
          final SqlSelect select = (SqlSelect) scope.getNode();
          SelectScope selectScope =
              requireNonNull(validator.getRawSelectScope(select),
                  () -> "rawSelectScope for " + scope.getNode());
          List<SqlNode> selectList =
              requireNonNull(selectScope.getExpandedSelectList(),
                  () -> "expandedSelectList for " + selectScope);

          // Check if this aggregation function is just an element in the select
          for (SqlNode sqlNode : selectList) {
            if (sqlNode.getKind() == SqlKind.AS) {
              sqlNode = ((SqlCall) sqlNode).operand(0);
            }

            if (validator.expand(sqlNode, scope)
                .equalsDeep(call, Litmus.IGNORE)) {
              return null;
            }
          }
        }

        // Cannot use agg fun in ORDER BY clause if have SELECT DISTINCT.
        SqlNode originalExpr = validator.getOriginal(call);
        final String exprString = originalExpr.toString();
        throw validator.newValidationError(call,
            RESOURCE.notSelectDistinctExpr(exprString));
      }

      // For example, 'sum(sal)' in 'SELECT sum(sal) FROM emp GROUP
      // BY deptno'
      return null;
    }
    switch (call.getKind()) {
    case FILTER:
    case WITHIN_GROUP:
    case RESPECT_NULLS:
    case IGNORE_NULLS:
    case WITHIN_DISTINCT:
      call.operand(0).accept(this);
      return null;
    default:
      break;
    }
    // Visit the operand in window function
    if (call.getKind() == SqlKind.OVER) {
      for (SqlNode operand : call.<SqlCall>operand(0).getOperandList()) {
        operand.accept(this);
      }
      // Check the OVER clause
      final SqlNode over = call.operand(1);
      if (over instanceof SqlCall) {
        over.accept(this);
      } else if (over instanceof SqlIdentifier) {
        // Check the corresponding SqlWindow in WINDOW clause
        final SqlWindow window =
            scope.lookupWindow(((SqlIdentifier) over).getSimple());
        requireNonNull(window, () -> "window for " + call);
        window.getPartitionList().accept(this);
        window.getOrderList().accept(this);
      }
    }
    if (isGroupExpr(call)) {
      // This call matches an expression in the GROUP BY clause.
      return null;
    }

    final SqlCall groupCall =
        SqlStdOperatorTable.convertAuxiliaryToGroupCall(call);
    if (groupCall != null) {
      if (isGroupExpr(groupCall)) {
        // This call is an auxiliary function that matches a group call in the
        // GROUP BY clause.
        //
        // For example TUMBLE_START is an auxiliary of the TUMBLE
        // group function, and
        //   TUMBLE_START(rowtime, INTERVAL '1' HOUR)
        // matches
        //   TUMBLE(rowtime, INTERVAL '1' HOUR')
        return null;
      }
      throw validator.newValidationError(groupCall,
          RESOURCE.auxiliaryWithoutMatchingGroupCall(
              call.getOperator().getName(), groupCall.getOperator().getName()));
    }

    if (call.isA(SqlKind.QUERY)) {
      checkSubQuery(call);
      return null;
    }

    // Switch to new scope.
    SqlValidatorScope newScope = scope.getOperandScope(call);
    scopes.push(newScope);

    // Visit the operands (only expressions).
    call.getOperator()
        .acceptCall(this, call, true, ArgHandlerImpl.instance());

    // Restore scope.
    scopes.pop();
    return null;
  }

  /** Visitor over a sub-query that throws if the sub-query uses a column of the
   * outer query that is not a group expression.
   *
   * <p>The outer query is the query that contains the sub-query, and whose
   * GROUP BY (or SELECT DISTINCT) clause {@link AggChecker} checks. */
  private class SubQueryAggChecker extends SqlBasicVisitor<@Nullable Void> {
    /** Items in the FROM clause of the outer query. */
    private final List<SqlValidatorNamespace> fromItems;

    SubQueryAggChecker(List<SqlValidatorNamespace> fromItems) {
      this.fromItems = fromItems;
    }

    /** Returns whether a resolved identifier is a column of the FROM clause of
     * the outer query, grouped or not. Compares namespaces, not names, because
     * the sub-query can use the same table alias for another table. */
    private boolean isOuterColumn(SqlQualified fqId) {
      return fromItems.stream().anyMatch(ns -> ns == fqId.namespace);
    }

    /** Returns whether all columns that a call in the sub-query uses are columns
     * of the outer query. Also returns true if the call uses no columns, for
     * example {@code COUNT(*)}. */
    private boolean usesOnlyOuterColumns(SqlCall call) {
      final List<SqlQualified> otherColumns = new ArrayList<>();
      call.accept(new SqlBasicVisitor<@Nullable Void>() {
        @Override public @Nullable Void visit(SqlIdentifier id) {
          final SqlQualified fqId = validator.getQualified(id);
          if (fqId != null && !isOuterColumn(fqId)) {
            otherColumns.add(fqId);
          }
          return null;
        }
      });
      return otherColumns.isEmpty();
    }

    @Override public @Nullable Void visit(SqlIdentifier id) {
      final SqlQualified fqId = validator.getQualified(id);
      if (fqId != null
          && isOuterColumn(fqId)
          && !isGroupExpr(fqId.identifier)) {
        throw notGroupExpr(id);
      }
      return null;
    }

    @Override public @Nullable Void visit(SqlCall call) {
      if (call.getKind() == SqlKind.OVER) {
        // A window function always belongs to the sub-query.
        for (SqlNode operand : call.<SqlCall>operand(0).getOperandList()) {
          operand.accept(this);
        }
        call.operand(1).accept(this);
        return null;
      }
      if (call.getOperator().isAggregator() && usesOnlyOuterColumns(call)) {
        // By the SQL standard, an aggregate function belongs to the query that
        // its columns belong to. This one belongs to the outer query, so its
        // arguments need not be group expressions.
        return null;
      }
      return super.visit(call);
    }
  }
}
