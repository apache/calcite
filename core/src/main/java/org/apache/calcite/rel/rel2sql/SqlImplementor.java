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
package org.apache.calcite.rel.rel2sql;

import org.apache.calcite.adapter.jdbc.JdbcCorrelationDataContext;
import org.apache.calcite.config.CalciteSystemProperty;
import org.apache.calcite.linq4j.Ord;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.rel.RelCollation;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.rules.AggregateProjectConstantToDummyJoinRule;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.rules.FullToLeftAndRightJoinRule;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelDataTypeFieldImpl;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexFieldCollation;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexLocalRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexPatternFieldRef;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexUnknownAs;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexWindow;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.JoinType;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlBasicTypeNameSpec;
import org.apache.calcite.sql.SqlBinaryOperator;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLambda;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlMatchRecognize;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOverOperator;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSetOperator;
import org.apache.calcite.sql.SqlTableRef;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.SqlWindowTableFunction;
import org.apache.calcite.sql.fun.SqlCase;
import org.apache.calcite.sql.fun.SqlCountAggFunction;
import org.apache.calcite.sql.fun.SqlInternalOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.fun.SqlSumEmptyIsZeroAggFunction;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.Optionality;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.RangeSets;
import org.apache.calcite.util.Sarg;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.calcite.util.Util;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;

import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.util.AbstractList;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;

import static org.apache.calcite.linq4j.Nullness.castNonNull;

import static java.util.Objects.requireNonNull;

/**
 * State for generating a SQL statement.
 */
public abstract class SqlImplementor {

  // Always use quoted position, the "isQuoted" info is only used when
  // unparsing a SqlIdentifier. For some rex nodes, saying RexInputRef, we have
  // no idea about whether it is quoted or not for the original sql statement.
  // So we just quote it.
  public static final SqlParserPos POS = SqlParserPos.QUOTED_ZERO;

  /** SQL numeric literal {@code 0}. */
  static final SqlNumericLiteral ZERO =
      SqlNumericLiteral.createExactNumeric("0", POS);

  /** SQL numeric literal {@code 1}. */
  static final SqlNumericLiteral ONE =
      SqlLiteral.createExactNumeric("1", POS);

  public final SqlDialect dialect;

  /** If true, literals whose type is not implied by their SQL text are
   * wrapped in CASTs that make the type explicit;
   * see {@link #toSql(RexProgram, RexLiteral, SqlDialect)}. */
  public final boolean preserveLiteralTypes;

  protected final Set<String> aliasSet = new LinkedHashSet<>();

  protected final Map<CorrelationId, Context> correlTableMap = new HashMap<>();

  /**
   * Private RexBuilder for short-lived expressions. It has its own
   * dedicated type factory, so don't trust the types to be canonized.
   *
   * @deprecated Replaced by {@link RexBuilder#DEFAULT}. */
  @Deprecated // to be removed before 2.0
  final RexBuilder rexBuilder =
      new RexBuilder(new SqlTypeFactoryImpl(RelDataTypeSystemImpl.DEFAULT));

  protected SqlImplementor(SqlDialect dialect) {
    this(dialect, false);
  }

  protected SqlImplementor(SqlDialect dialect, boolean preserveLiteralTypes) {
    this.dialect = requireNonNull(dialect, "dialect");
    this.preserveLiteralTypes = preserveLiteralTypes;
  }

  /** Visits a relational expression that has no parent. */
  public final Result visitRoot(RelNode r) {
    List<RelOptRule> rules = new ArrayList<>();
    if (!this.dialect.supportsGroupByLiteral()) {
      rules.add(AggregateProjectConstantToDummyJoinRule.Config.DEFAULT.toRule());
    }

    if (!this.dialect.supportsJoinType(JoinRelType.FULL)) {
      rules.add(FullToLeftAndRightJoinRule.Config.DEFAULT.toRule());
    }

    if (!this.dialect.supportsJoinType(JoinRelType.RIGHT)) {
      rules.add(CoreRules.JOIN_COMMUTE_RIGHT_TO_LEFT);
    }

    if (!this.dialect.supportsOrderByLiteral()) {
      rules.add(CoreRules.SORT_REMOVE_CONSTANT_KEYS);
    }

    RelNode best;
    if (!rules.isEmpty()) {
      HepPlanner hepPlanner =
          new HepPlanner(HepProgram.builder().addRuleCollection(rules).build());
      hepPlanner.setRoot(r);
      best = hepPlanner.findBestExp();
    } else {
      best = r;
    }
    try {
      return visitInput(holder(best), 0);
    } catch (Error | RuntimeException e) {
      throw Util.throwAsRuntime("Error while converting RelNode to SqlNode:\n"
          + RelOptUtil.toString(r), e);
    }
  }

  /** Creates a relational expression that has {@code r} as its input. */
  private static RelNode holder(RelNode r) {
    return new SingleRel(r.getCluster(), r.getTraitSet(), r) {
    };
  }

  // CHECKSTYLE: IGNORE 1
  /** @deprecated Use either {@link #visitRoot(RelNode)} or
   * {@link #visitInput(RelNode, int)}. */
  @Deprecated // to be removed before 2.0
  public final Result visitChild(int i, RelNode e) {
    throw new UnsupportedOperationException();
  }

  /** Visits an input of the current relational expression,
   * deducing {@code anon} using {@link #isAnon()}. */
  public final Result visitInput(RelNode e, int i) {
    return visitInput(e, i, ImmutableSet.of());
  }

  /** Visits an input of the current relational expression,
   * with the given expected clauses. */
  public final Result visitInput(RelNode e, int i, Clause... clauses) {
    return visitInput(e, i, ImmutableSet.copyOf(clauses));
  }

  /** Visits an input of the current relational expression,
   * deducing {@code anon} using {@link #isAnon()}. */
  public final Result visitInput(RelNode e, int i, Set<Clause> clauses) {
    return visitInput(e, i, isAnon(), false, clauses);
  }

  /** Visits the {@code i}th input of {@code e}, the current relational
   * expression.
   *
   * @param e Current relational expression
   * @param i Ordinal of input within {@code e}
   * @param anon Whether to remove trivial aliases such as "EXPR$0"
   * @param ignoreClauses Whether to ignore the expected clauses when deciding
   *   whether a sub-query is required
   * @param expectedClauses Set of clauses that we expect the builder that
   *   consumes this result will create
   * @return Result
   *
   * @see #isAnon()
   */
  public abstract Result visitInput(RelNode e, int i, boolean anon,
      boolean ignoreClauses, Set<Clause> expectedClauses);

  public void addSelect(List<SqlNode> selectList, SqlNode node,
      RelDataType rowType) {
    String name = rowType.getFieldNames().get(selectList.size());
    addSelect(selectList, node, name);
  }

  private void addSelect(List<SqlNode> selectList, SqlNode node,
      String name) {
    String alias = SqlValidatorUtil.alias(node);
    if (alias == null || !alias.equals(name)) {
      node = as(node, name);
    }
    selectList.add(node);
  }

  /** Returns a copy of a row type with different field names. */
  private static RelDataType renameRowTypeFields(RelDataType rowType,
      List<String> fieldNames) {
    assert fieldNames.size() == rowType.getFieldCount();
    final List<RelDataTypeField> fields = new ArrayList<>();
    final List<RelDataTypeField> oldFields = rowType.getFieldList();
    for (int i = 0; i < oldFields.size(); i++) {
      fields.add(
          new RelDataTypeFieldImpl(fieldNames.get(i), i,
          oldFields.get(i).getType()));
    }
    return new RelRecordType(rowType.getStructKind(), fields, rowType.isNullable());
  }

  /** Convenience method for creating column and table aliases.
   *
   * <p>{@code AS(e, "c")} creates "e AS c";
   * {@code AS(e, "t", "c1", "c2"} creates "e AS t (c1, c2)". */
  protected SqlCall as(SqlNode e, String alias, String... fieldNames) {
    final List<SqlNode> operandList = new ArrayList<>();
    operandList.add(e);
    operandList.add(new SqlIdentifier(alias, POS));
    for (String fieldName : fieldNames) {
      operandList.add(new SqlIdentifier(fieldName, POS));
    }
    return SqlStdOperatorTable.AS.createCall(POS, operandList);
  }

  /** Wraps a column reference in an {@code AS} alias when its intrinsic name
   * differs from {@code name}, so that the column is emitted with
   * {@code name}. */
  private SqlNode renameAs(SqlNode fieldNode, String name) {
    final String currentName = fieldNode instanceof SqlIdentifier
        ? Util.last(((SqlIdentifier) fieldNode).names)
        : null;
    return name.equals(currentName)
        ? fieldNode
        : as(fieldNode, name);
  }

  /** Returns whether a list of expressions projects all fields, in order,
   * from the input, with the same names. */
  public static boolean isStar(List<RexNode> exps, RelDataType inputRowType,
      RelDataType projectRowType) {
    assert exps.size() == projectRowType.getFieldCount();
    int i = 0;
    for (RexNode ref : exps) {
      if (!(ref instanceof RexInputRef)) {
        return false;
      } else if (((RexInputRef) ref).getIndex() != i++) {
        return false;
      }
    }
    return i == inputRowType.getFieldCount()
        && inputRowType.getFieldNames().equals(projectRowType.getFieldNames());
  }

  public static boolean isStar(RexProgram program) {
    int i = 0;
    for (RexLocalRef ref : program.getProjectList()) {
      if (ref.getIndex() != i++) {
        return false;
      }
    }
    return i == program.getInputRowType().getFieldCount();
  }

  public Result setOpToSql(SqlSetOperator operator, RelNode rel) {
    SqlNode node = null;
    for (Ord<RelNode> input : Ord.zip(rel.getInputs())) {
      final Result result = visitInput(rel, input.i);
      if (node == null) {
        node = result.maybeExpandStar(result.asSelect());
      } else {
        node =
            operator.createCall(POS, node, result.maybeExpandStar(result.asSelect()));
      }
    }
    if (node == null) {
      throw new AssertionError("set op must have at least one input, operator "
          + operator + ", rel " + rel);
    }
    final List<Clause> clauses =
        Expressions.list(Clause.SET_OP);
    return result(node, clauses, rel, null);
  }

  /**
   * Converts a {@link RexNode} condition into a {@link SqlNode}.
   *
   * @param node            Join condition
   * @param leftContext     Left context
   * @param rightContext    Right context
   *
   * @return SqlNode that represents the condition
   */
  public static SqlNode convertConditionToSqlNode(RexNode node,
      Context leftContext,
      Context rightContext) {
    if (node.isAlwaysTrue()) {
      return SqlLiteral.createBoolean(true, POS);
    }
    if (node.isAlwaysFalse()) {
      return SqlLiteral.createBoolean(false, POS);
    }
    final Context joinContext =
        leftContext.implementor().joinContext(leftContext, rightContext);
    return joinContext.toSql(null, node);
  }

  /** Removes cast from string.
   *
   * <p>For example, {@code x > CAST('2015-01-07' AS DATE)}
   * becomes {@code x > '2015-01-07'}.
   */
  private static RexNode stripCastFromString(RexNode node, SqlDialect dialect) {
    switch (node.getKind()) {
    case EQUALS:
    case IS_NOT_DISTINCT_FROM:
    case NOT_EQUALS:
    case GREATER_THAN:
    case GREATER_THAN_OR_EQUAL:
    case LESS_THAN:
    case LESS_THAN_OR_EQUAL:
      final RexCall call = (RexCall) node;
      final RexNode o0 = call.operands.get(0);
      final RexNode o1 = call.operands.get(1);
      if (o0.getKind() == SqlKind.CAST
          && o1.getKind() != SqlKind.CAST) {
        if (!dialect.supportsImplicitTypeCoercion((RexCall) o0)) {
          // If the dialect does not support implicit type coercion,
          // we definitely can not strip the cast.
          return node;
        }
        final RexNode o0b = ((RexCall) o0).getOperands().get(0);
        return call.clone(call.getType(), ImmutableList.of(o0b, o1));
      }
      if (o1.getKind() == SqlKind.CAST
          && o0.getKind() != SqlKind.CAST) {
        if (!dialect.supportsImplicitTypeCoercion((RexCall) o1)) {
          return node;
        }
        final RexNode o1b = ((RexCall) o1).getOperands().get(0);
        return call.clone(call.getType(), ImmutableList.of(o0, o1b));
      }
      break;
    default:
      break;
    }
    return node;
  }

  public static JoinType joinType(JoinRelType joinType) {
    switch (joinType) {
    case LEFT:
      return JoinType.LEFT;
    case RIGHT:
      return JoinType.RIGHT;
    case INNER:
      return JoinType.INNER;
    case FULL:
      return JoinType.FULL;
    case ASOF:
      return JoinType.ASOF;
    case LEFT_ASOF:
      return JoinType.LEFT_ASOF;
    default:
      throw new AssertionError(joinType);
    }
  }

  /** Creates a result based on a single relational expression. */
  public Result result(SqlNode node, Collection<Clause> clauses,
      RelNode rel, @Nullable Map<String, RelDataType> aliases) {
    assert aliases == null
        || aliases.size() < 2
        || aliases instanceof LinkedHashMap
        || aliases instanceof ImmutableMap
        : "must use a Map implementation that preserves order";
    final String alias2 = SqlValidatorUtil.alias(node);
    final String alias3 = alias2 != null ? alias2 : "t";
    final String alias4 =
        SqlValidatorUtil.uniquify(
            alias3, aliasSet, SqlValidatorUtil.EXPR_SUGGESTER);
    final RelDataType rowType = adjustedRowType(rel, node);
    if (aliases != null
        && !aliases.isEmpty()
        && (!dialect.hasImplicitTableAlias()
          || aliases.size() > 1)) {
      return result(node, clauses, alias4, rowType, aliases);
    }
    final String alias5;
    if (alias2 == null
        || !alias2.equals(alias4)
        || !dialect.hasImplicitTableAlias()) {
      alias5 = alias4;
    } else {
      alias5 = null;
    }
    return result(node, clauses, alias5, rowType,
        ImmutableMap.of(alias4, rowType));
  }

  /** Factory method for {@link Result}.
   *
   * <p>Call this method rather than creating a {@code Result} directly,
   * because sub-classes may override. */
  protected Result result(SqlNode node, Collection<Clause> clauses,
      @Nullable String neededAlias, @Nullable RelDataType neededType,
      Map<String, RelDataType> aliases) {
    return new Result(node, clauses, neededAlias, neededType, aliases);
  }

  /** Returns the row type of {@code rel}, adjusting the field names if
   * {@code node} is "(query) as tableAlias (fieldAlias, ...)". */
  private static RelDataType adjustedRowType(RelNode rel, SqlNode node) {
    final RelDataType rowType = rel.getRowType();
    final RelDataTypeFactory.Builder builder;
    switch (node.getKind()) {
    case UNION:
    case INTERSECT:
    case EXCEPT:
      return adjustedRowType(rel, ((SqlCall) node).getOperandList().get(0));

    case SELECT:
      final SqlNodeList selectList = ((SqlSelect) node).getSelectList();
      if (selectList.equals(SqlNodeList.SINGLETON_STAR)) {
        return rowType;
      }
      builder = rel.getCluster().getTypeFactory().builder();
      Pair.forEach(selectList,
          rowType.getFieldList(),
          (selectItem, field) ->
              builder.add(
                  Util.first(SqlValidatorUtil.alias(selectItem),
                      field.getName()),
                  field.getType()));
      return builder.build();

    case AS:
      final List<SqlNode> operandList = ((SqlCall) node).getOperandList();
      if (operandList.size() <= 2) {
        return rowType;
      }
      builder = rel.getCluster().getTypeFactory().builder();
      Pair.forEach(Util.skip(operandList, 2),
          rowType.getFieldList(),
          (operand, field) ->
              builder.add(operand.toString(), field.getType()));
      return builder.build();

    default:
      return rowType;
    }
  }

  /** Creates a result based on a join. (Each join could contain one or more
   * relational expressions.) */
  public Result result(SqlNode join, Result leftResult, Result rightResult) {
    final Map<String, RelDataType> aliases;
    if (join.getKind() == SqlKind.JOIN) {
      final ImmutableMap.Builder<String, RelDataType> builder =
          ImmutableMap.builder();
      collectAliases(builder, join,
          Iterables.concat(leftResult.aliases.values(),
              rightResult.aliases.values()).iterator());
      aliases = builder.build();
    } else {
      aliases = leftResult.aliases;
    }
    return result(join, ImmutableList.of(Clause.FROM), null, null, aliases);
  }

  private static void collectAliases(ImmutableMap.Builder<String, RelDataType> builder,
      SqlNode node, Iterator<RelDataType> aliases) {
    if (node instanceof SqlJoin) {
      final SqlJoin join = (SqlJoin) node;
      collectAliases(builder, join.getLeft(),  aliases);
      collectAliases(builder, join.getRight(), aliases);
    } else {
      final String alias = requireNonNull(SqlValidatorUtil.alias(node), "alias");
      builder.put(alias, aliases.next());
    }
  }

  /** Returns whether to remove trivial aliases such as "EXPR$0"
   * when converting the current relational expression into a SELECT.
   *
   * <p>For example, INSERT does not care about field names;
   * we would prefer to generate without the "EXPR$0" alias:
   *
   * <pre>{@code INSERT INTO t1 SELECT x, y + 1 FROM t2}</pre>
   *
   * <p>rather than with it:
   *
   * <pre>{@code INSERT INTO t1 SELECT x, y + 1 AS EXPR$0 FROM t2}</pre>
   *
   * <p>But JOIN does care about field names; we have to generate the "EXPR$0"
   * alias:
   *
   * <pre>{@code SELECT *
   * FROM emp AS e
   * JOIN (SELECT x, y + 1 AS EXPR$0) AS d
   * ON e.deptno = d.EXPR$0}
   * </pre>
   *
   * <p>because if we omit "AS EXPR$0" we do not know the field we are joining
   * to, and the following is invalid:
   *
   * <pre>{@code SELECT *
   * FROM emp AS e
   * JOIN (SELECT x, y + 1) AS d
   * ON e.deptno = d.EXPR$0}
   * </pre>
   */
  protected boolean isAnon() {
    return false;
  }

  /** Wraps a node in a SELECT statement that has no clauses:
   * "SELECT ... FROM (node)". */
  SqlSelect wrapSelect(SqlNode node) {
    assert node instanceof SqlJoin
        || node instanceof SqlIdentifier
        || node instanceof SqlMatchRecognize
        || node instanceof SqlTableRef
        || node instanceof SqlCall
            && (((SqlCall) node).getOperator() instanceof SqlSetOperator
                || ((SqlCall) node).getOperator() == SqlStdOperatorTable.AS
                || ((SqlCall) node).getOperator() == SqlStdOperatorTable.VALUES
                || ((SqlCall) node).getOperator() == SqlStdOperatorTable.TABLESAMPLE)
        : node;
    if (requiresAlias(node)) {
      node = as(node, "t");
    }
    return new SqlSelect(POS, SqlNodeList.EMPTY, SqlNodeList.SINGLETON_STAR,
        node, null, null, null, SqlNodeList.EMPTY, null, null, null, null, null);
  }

  /** Returns whether we need to add an alias if this node is to be the FROM
   * clause of a SELECT. */
  private boolean requiresAlias(SqlNode node) {
    if (!dialect.requiresAliasForFromItems()) {
      return false;
    }
    switch (node.getKind()) {
    case IDENTIFIER:
      return !dialect.hasImplicitTableAlias();
    case AS:
    case JOIN:
    case EXPLICIT_TABLE:
      return false;
    default:
      return true;
    }
  }

  /** Returns whether a node is a call to an aggregate function. */
  private static boolean isAggregate(SqlNode node) {
    return node instanceof SqlCall
        && ((SqlCall) node).getOperator() instanceof SqlAggFunction;
  }

  /** Returns whether a node is a call to a windowed aggregate function. */
  private static boolean isWindowedAggregate(SqlNode node) {
    return node instanceof SqlCall
        && ((SqlCall) node).getOperator() instanceof SqlOverOperator;
  }

  /** Returns whether one of an aggregate's group keys contains an OVER expression. */
  private static boolean groupKeysContainOver(Aggregate aggregate) {
    final RelNode input = aggregate.getInput();
    if (!(input instanceof Project)) {
      return false;
    }
    final Project project = (Project) input;
    for (int group : aggregate.getGroupSet()) {
      if (RexOver.containsOver(project.getProjects().get(group))) {
        return true;
      }
    }
    return false;
  }

  /** Context for translating a {@link RexNode} expression (within a
   * {@link RelNode}) into a {@link SqlNode} expression (within a SQL parse
   * tree). */
  public abstract static class Context {
    final SqlDialect dialect;
    final int fieldCount;
    private final boolean ignoreCast;

    /** Identifiers that this context created for references to lambda
     * parameters. */
    private final Set<SqlIdentifier> lambdaRefIdentifiers =
        Collections.newSetFromMap(new IdentityHashMap<>());

    /** Names of the parameters of the lambdas that contain the expression
     * that this context converts. */
    private final List<String> lambdaParameterNames = new ArrayList<>();

    protected Context(SqlDialect dialect, int fieldCount) {
      this(dialect, fieldCount, false);
    }

    protected Context(SqlDialect dialect, int fieldCount, boolean ignoreCast) {
      this.dialect = dialect;
      this.fieldCount = fieldCount;
      this.ignoreCast = ignoreCast;
    }

    public abstract SqlNode field(int ordinal);

    /** Returns whether literals whose type is not implied by their SQL text
     * are wrapped in CASTs;
     * see {@link SqlImplementor#toSql(RexProgram, RexLiteral, SqlDialect)}. */
    protected boolean preservesLiteralTypes() {
      return false;
    }

    /** Creates a reference to a field to be used in an ORDER BY clause.
     *
     * <p>By default, it returns the same result as {@link #field}.
     *
     * <p>If the field has an alias, uses the alias.
     * If the field is an unqualified column reference which is the same an
     * alias, switches to a qualified column reference.
     */
    public SqlNode orderField(int ordinal) {
      final SqlNode node = field(ordinal);
      if (node instanceof SqlNumericLiteral
          && dialect.getConformance().isSortByOrdinal()) {
        // An integer literal will be wrongly interpreted as a field ordinal.
        // Convert it to a character literal, which will have the same effect.
        final String strValue = ((SqlNumericLiteral) node).toValue();
        return SqlLiteral.createCharString(strValue, node.getParserPosition());
      }
      if (node instanceof SqlCall
          && dialect.getConformance().isSortByOrdinal()) {
        // If the field is expression and sort by ordinal is set in dialect,
        // convert it to ordinal.
        return SqlLiteral.createExactNumeric(
            Integer.toString(ordinal + 1), SqlParserPos.ZERO);
      }
      return node;
    }

    /** Converts a lambda, keeping the names of its parameters. */
    private SqlLambda lambdaToSqlWithNames(@Nullable RexProgram program,
        RexLambda lambda) {
      final SqlNodeList parameters = new SqlNodeList(POS);
      for (RexLambdaRef parameter : lambda.getParameters()) {
        parameters.add(toSql(program, parameter));
        lambdaParameterNames.add(parameter.getName());
      }
      try {
        final SqlNode expression = toSql(program, lambda.getExpression());
        return new SqlLambda(POS, parameters, expression);
      } finally {
        // Remove the names added above: outside the body of the lambda, its
        // parameters are not in scope
        final int size = lambdaParameterNames.size();
        lambdaParameterNames.subList(size - lambda.getParameters().size(), size)
            .clear();
      }
    }

    /** Converts a lambda. Renames a parameter if its name is the name of
     * a parameter of an enclosing lambda, or the first name of an identifier
     * in the body that is not a parameter, such as a column; else, in the
     * generated SQL, the parameter would hide that name. */
    private SqlNode lambdaToSql(@Nullable RexProgram program,
        RexLambda lambda) {
      // Upper-case names that the parameters must not have
      final Set<String> usedNames = new HashSet<>();
      for (String name : lambdaParameterNames) {
        usedNames.add(name.toUpperCase(Locale.ROOT));
      }
      final SqlLambda sqlLambda = lambdaToSqlWithNames(program, lambda);
      sqlLambda.getExpression().accept(new SqlBasicVisitor<@Nullable Void>() {
        @Override public @Nullable Void visit(SqlIdentifier id) {
          if (!lambdaRefIdentifiers.contains(id)) {
            usedNames.add(id.names.get(0).toUpperCase(Locale.ROOT));
          }
          return null;
        }
      });
      boolean clash = false;
      for (RexLambdaRef parameter : lambda.getParameters()) {
        clash |= usedNames.contains(parameter.getName().toUpperCase(Locale.ROOT));
      }
      if (!clash) {
        return sqlLambda;
      }
      // A new name must also differ from the names of the parameters of this
      // lambda, and be fresh (see RexLambda.withParameterNames): else it
      // would capture references
      final Set<String> avoidedNames = new HashSet<>(usedNames);
      for (RexLambdaRef parameter : lambda.getParameters()) {
        avoidedNames.add(parameter.getName().toUpperCase(Locale.ROOT));
      }
      for (String name : lambda.getUsedNames()) {
        avoidedNames.add(name.toUpperCase(Locale.ROOT));
      }
      // A parameter without a clash keeps its name
      final List<String> names = new ArrayList<>();
      for (RexLambdaRef parameter : lambda.getParameters()) {
        String name = parameter.getName();
        if (usedNames.contains(name.toUpperCase(Locale.ROOT))) {
          for (int i = 0; avoidedNames.contains(name.toUpperCase(Locale.ROOT));
               i++) {
            name = parameter.getName() + i;
          }
          avoidedNames.add(name.toUpperCase(Locale.ROOT));
        }
        names.add(name);
      }
      return lambdaToSqlWithNames(program, lambda.withParameterNames(names));
    }

    /** Converts an expression from {@link RexNode} to {@link SqlNode}
     * format.
     *
     * @param program Required only if {@code rex} contains {@link RexLocalRef}
     * @param rex Expression to convert
     */
    public SqlNode toSql(@Nullable RexProgram program, RexNode rex) {
      rex = dialect.prepareUnparse(rex);
      final RexSubQuery subQuery;
      final SqlNode sqlSubQuery;
      final RexLiteral literal;
      switch (rex.getKind()) {
      case LOCAL_REF:
        final int index = ((RexLocalRef) rex).getIndex();
        return toSql(program, requireNonNull(program, "program").getExprList().get(index));

      case INPUT_REF:
        return field(((RexInputRef) rex).getIndex());

      case FIELD_ACCESS:
        final Deque<RexFieldAccess> accesses = new ArrayDeque<>();
        RexNode referencedExpr = rex;
        while (referencedExpr.getKind() == SqlKind.FIELD_ACCESS) {
          accesses.offerLast((RexFieldAccess) referencedExpr);
          referencedExpr = ((RexFieldAccess) referencedExpr).getReferenceExpr();
        }
        SqlIdentifier sqlIdentifier;
        switch (referencedExpr.getKind()) {
        case CORREL_VARIABLE:
          final RexCorrelVariable variable = (RexCorrelVariable) referencedExpr;
          final Context correlAliasContext = getAliasContext(variable);
          final RexFieldAccess lastAccess = requireNonNull(accesses.pollLast());
          SqlNode node  = correlAliasContext
              .field(lastAccess.getField().getIndex());
          if (node instanceof SqlDynamicParam) {
            return node;
          }
          sqlIdentifier = (SqlIdentifier) node;
          break;
        case ROW:
        case ITEM:
          // The referenced expression (e.g. an array/map ITEM access) must be
          // unparsed as its own SqlNode so that the target dialect quotes each
          // part correctly. Combine it with the accessed field names using the
          // DOT operator instead of collapsing everything into a single
          // identifier name (which would get quoted as one token).
          SqlNode dotNode = toSql(program, referencedExpr);
          RexFieldAccess dotAccess;
          while ((dotAccess = accesses.pollLast()) != null) {
            dotNode =
                SqlStdOperatorTable.DOT.createCall(POS, dotNode,
                    new SqlIdentifier(dotAccess.getField().getName(), POS));
          }
          return dotNode;
        default:
          sqlIdentifier = (SqlIdentifier) toSql(program, referencedExpr);
        }

        int nameIndex = sqlIdentifier.names.size();
        RexFieldAccess access;
        while ((access = accesses.pollLast()) != null) {
          sqlIdentifier = sqlIdentifier.add(nameIndex++, access.getField().getName(), POS);
        }
        return sqlIdentifier;

      case PATTERN_INPUT_REF:
        final RexPatternFieldRef ref = (RexPatternFieldRef) rex;
        String pv = ref.getAlpha();
        SqlNode refNode = field(ref.getIndex());
        final SqlIdentifier id = (SqlIdentifier) refNode;
        if ("*".equals(pv)) {
          // The universal variable "*" is not a valid qualifier; emit the plain column reference.
          return refNode;
        }
        if (id.names.size() > 1) {
          return id.setName(0, pv);
        } else {
          return new SqlIdentifier(ImmutableList.of(pv, id.names.get(0)), POS);
        }

      case LITERAL:
        literal = (RexLiteral) rex;
        return preservesLiteralTypes()
            || (literal.isNull() && SqlTypeUtil.containsGeography(literal.getType()))
            ? SqlImplementor.toSql(program, literal, dialect)
            : SqlImplementor.toSql(program, literal);

      case CASE:
        final RexCall caseCall = (RexCall) rex;
        final List<SqlNode> caseNodeList =
            toSql(program, caseCall.getOperands());
        final SqlNode valueNode;
        final List<SqlNode> whenList = Expressions.list();
        final List<SqlNode> thenList = Expressions.list();
        final SqlNode elseNode;
        if (caseNodeList.size() % 2 == 0) {
          // switched:
          //   "case x when v1 then t1 when v2 then t2 ... else e end"
          valueNode = caseNodeList.get(0);
          for (int i = 1; i < caseNodeList.size() - 1; i += 2) {
            whenList.add(caseNodeList.get(i));
            thenList.add(caseNodeList.get(i + 1));
          }
        } else {
          // other: "case when w1 then t1 when w2 then t2 ... else e end"
          valueNode = null;
          for (int i = 0; i < caseNodeList.size() - 1; i += 2) {
            whenList.add(caseNodeList.get(i));
            thenList.add(caseNodeList.get(i + 1));
          }
        }
        elseNode = caseNodeList.get(caseNodeList.size() - 1);

        if (caseCall.getType().getSqlTypeName() == SqlTypeName.BOOLEAN
            && !dialect.supportBooleanCaseWhen()) {
          // Transformed when expressions of boolean type in SqlCase
          // For example, given
          //     CASE WHEN x > 1 THEN y > 1 ELSE y < 10 END
          // Transformed:
          //     (CASE WHEN x > 1 THEN (CASE WHEN y > 1 THEN 1 ELSE 0 END)
          // ELSE (CASE WHEN y < 10 THEN 1 ELSE 0 END) END) = 1
          final List<SqlNode> thenList2 = thenList.stream()
              .map(
                  thenNode -> new SqlCase(POS, null, SqlNodeList.of(thenNode),
                      SqlNodeList.of(ONE), SqlNodeList.of(ZERO)))
              .collect(SqlNode.toList());
          final SqlNode elseNode2 =
              new SqlCase(POS, null, SqlNodeList.of(elseNode),
                  SqlNodeList.of(ONE), SqlNodeList.of(ZERO));

          final SqlCase sqlCase =
              new SqlCase(POS, valueNode,
                  new SqlNodeList(whenList, POS),
                  new SqlNodeList(thenList2, POS), elseNode2);
          return SqlStdOperatorTable.EQUALS.createCall(POS, sqlCase, ONE);
        }

        return new SqlCase(POS, valueNode, new SqlNodeList(whenList, POS),
            new SqlNodeList(thenList, POS), elseNode);

      case DYNAMIC_PARAM:
        final RexDynamicParam caseParam = (RexDynamicParam) rex;
        if (caseParam.getIndex() >= JdbcCorrelationDataContext.OFFSET) {
          throw new AssertionError("More than "
              + JdbcCorrelationDataContext.OFFSET
              + " dynamic parameters used in query");
        }
        return new SqlDynamicParam(caseParam.getIndex(), POS);

      case IN:
      case SOME:
      case ALL:
        if (rex instanceof RexSubQuery) {
          subQuery = (RexSubQuery) rex;
          registerSubQueryCorrelations(subQuery);
          sqlSubQuery = implementor().visitRoot(subQuery.rel).asQueryOrValues();
          final List<RexNode> operands = subQuery.operands;
          SqlNode op0;
          if (operands.size() == 1) {
            op0 = toSql(program, operands.get(0));
          } else {
            final List<SqlNode> cols = toSql(program, operands);
            op0 = new SqlNodeList(cols, POS);
          }
          return subQuery.getOperator().createCall(POS, op0, sqlSubQuery);
        }
        return callToSql(program, (RexCall) rex, false);

      case SEARCH:
        final RexCall search = (RexCall) rex;
        if (search.operands.get(1).getKind() == SqlKind.LITERAL) {
          literal = (RexLiteral) search.operands.get(1);
          final Sarg sarg = castNonNull(literal.getValueAs(Sarg.class));
          //noinspection unchecked
          return toSql(program, search.operands.get(0), literal.getType(), sarg);
        }
        return toSql(program, RexUtil.expandSearch(RexBuilder.DEFAULT, program, search));

      case EXISTS:
      case UNIQUE:
      case SCALAR_QUERY:
        subQuery = (RexSubQuery) rex;
        registerSubQueryCorrelations(subQuery);
        sqlSubQuery =
            implementor().visitRoot(subQuery.rel).asQueryOrValues();
        return subQuery.getOperator().createCall(POS, sqlSubQuery);

      case NOT:
        RexNode operand = ((RexCall) rex).operands.get(0);
        final SqlNode node = toSql(program, operand);
        final SqlOperator inverseOperator = getInverseOperator(operand);
        if (inverseOperator != null) {
          switch (operand.getKind()) {
          case IN:
            assert operand instanceof RexSubQuery
                : "scalar IN is no longer allowed in RexCall: " + rex;
            break;
          default:
            break;
          }
          return inverseOperator.createCall(POS,
              ((SqlCall) node).getOperandList());
        } else {
          return SqlStdOperatorTable.NOT.createCall(POS, node);
        }

      case LAMBDA:
        return lambdaToSql(program, (RexLambda) rex);

      case LAMBDA_REF:
        final RexLambdaRef lambdaRef = (RexLambdaRef) rex;
        final SqlIdentifier lambdaRefIdentifier =
            new SqlIdentifier(lambdaRef.getName(), POS);
        lambdaRefIdentifiers.add(lambdaRefIdentifier);
        return lambdaRefIdentifier;

      default:
        if (rex instanceof RexOver) {
          return toSql(program, (RexOver) rex);
        }

        return callToSql(program, (RexCall) rex, false);
      }
    }

    private void registerSubQueryCorrelations(RexSubQuery subQuery) {
      for (CorrelationId id : RelOptUtil.getVariablesUsed(subQuery.rel)) {
        implementor().correlTableMap.putIfAbsent(id, this);
      }
    }

    private SqlNode callToSql(@Nullable RexProgram program, RexCall call0,
        boolean not) {
      final RexCall call1 = reverseCall(call0);
      final RexCall call = (RexCall) stripCastFromString(call1, dialect);
      SqlOperator op = call.getOperator();
      switch (op.getKind()) {
      case SUM0:
        op = SqlStdOperatorTable.SUM;
        break;
      case NOT:
        RexNode operand = call.operands.get(0);
        if (getInverseOperator(operand) != null) {
          return callToSql(program, (RexCall) operand, !not);
        }
        break;
      default:
        break;
      }
      if (not) {
        op =
            requireNonNull(getInverseOperator(call),
                () -> "unable to negate " + call.getKind());
      }
      final List<SqlNode> nodeList = toSql(program, call.getOperands());
      switch (call.getKind()) {
      case CAST:
      case SAFE_CAST:
        // CURSOR is used inside CAST, like 'CAST ($0): CURSOR NOT NULL',
        // convert it to sql call of {@link SqlStdOperatorTable#CURSOR}.
        final RelDataType dataType = call.getType();
        if (dataType.getSqlTypeName() == SqlTypeName.CURSOR) {
          final RexNode operand0 = call.operands.get(0);
          assert operand0 instanceof RexInputRef;
          int ordinal = ((RexInputRef) operand0).getIndex();
          SqlNode fieldOperand = field(ordinal);
          return SqlStdOperatorTable.CURSOR.createCall(SqlParserPos.ZERO, fieldOperand);
        }
        // Ideally the UNKNOWN type would never exist in a fully-formed, validated rel node, but
        // it can be useful in certain situations where determining the type of an expression is
        // infeasible, such as inserting arbitrary user-provided SQL snippets into an otherwise
        // manually-constructed (as opposed to parsed) rel node.
        // In such a context, assume that casting anything to UNKNOWN is a no-op.
        if (ignoreCast || call.getType().getSqlTypeName() == SqlTypeName.UNKNOWN) {
          assert nodeList.size() == 1;
          return nodeList.get(0);
        } else {
          nodeList.add(castNonNull(dialect.getCastSpec(call.getType())));
        }
        break;
      default:
        break;
      }
      return SqlUtil.createCall(op, POS, nodeList);
    }

    /** Reverses the order of a call, while preserving semantics, if it improves
     * readability.
     *
     * <p>In the base implementation, this method does nothing;
     * in a join context, reverses a call such as
     * "e.deptno = d.deptno" to
     * "d.deptno = e.deptno"
     * if "d" is the left input to the join
     * and "e" is the right. */
    protected RexCall reverseCall(RexCall call) {
      return call;
    }

    /** If {@code node} is a {@link RexCall}, extracts the operator and
     * finds the corresponding inverse operator using {@link SqlOperator#not()}.
     * Returns null if {@code node} is not a {@link RexCall},
     * or if the operator has no logical inverse. */
    private static @Nullable SqlOperator getInverseOperator(RexNode node) {
      if (node instanceof RexCall) {
        return ((RexCall) node).getOperator().not();
      } else {
        return null;
      }
    }

    /** Converts a Sarg to SQL, generating "operand IN (c1, c2, ...)" if the
     * ranges are all points. */
    private <C extends Comparable<C>> SqlNode toSql(@Nullable RexProgram program,
        RexNode operand, RelDataType type, Sarg<C> sarg) {
      final List<SqlNode> orList = new ArrayList<>();
      final SqlNode operandSql = toSql(program, operand);
      if (sarg.nullAs == RexUnknownAs.TRUE) {
        orList.add(SqlStdOperatorTable.IS_NULL.createCall(POS, operandSql));
      }
      if (sarg.isPoints()) {
        // generate 'x = 10' or 'x IN (10, 20, 30)'
        orList.add(
            toIn(operandSql, SqlStdOperatorTable.EQUALS,
                SqlStdOperatorTable.IN, program, type, sarg.rangeSet));
      } else if (sarg.isComplementedPoints()) {
        // generate 'x <> 10' or 'x NOT IN (10, 20, 30)'
        orList.add(
            toIn(operandSql, SqlStdOperatorTable.NOT_EQUALS,
                SqlStdOperatorTable.NOT_IN, program, type,
                sarg.rangeSet.complement()));
      } else {
        final RangeSets.Consumer<C> consumer =
            new RangeToSql<>(operandSql, orList, v ->
                toSql(program,
                    RexBuilder.DEFAULT.makeLiteral(v, type)));
        RangeSets.forEach(sarg.rangeSet, consumer);
      }
      return SqlUtil.createCall(SqlStdOperatorTable.OR, POS, orList);
    }

    private <C extends Comparable<C>> SqlNode toIn(SqlNode operandSql,
        SqlBinaryOperator eqOp, SqlBinaryOperator inOp,
        @Nullable RexProgram program, RelDataType type, RangeSet<C> rangeSet) {
      final SqlNodeList list = rangeSet.asRanges().stream()
          .map(range ->
              toSql(program,
                  RexBuilder.DEFAULT.makeLiteral(range.lowerEndpoint(),
                      type, true, true)))
          .collect(SqlNode.toList());
      switch (list.size()) {
      case 1:
        return eqOp.createCall(POS, operandSql, list.get(0));
      default:
        return inOp.createCall(POS, operandSql, list);
      }
    }

    /** Converts an expression from {@link RexWindowBound} to {@link SqlNode}
     * format.
     *
     * @param rexWindowBound Expression to convert
     */
    public SqlNode toSql(RexWindowBound rexWindowBound) {
      final SqlNode offsetLiteral =
          rexWindowBound.getOffset() == null
              ? null
              : SqlLiteral.createCharString(rexWindowBound.getOffset().toString(),
                  SqlParserPos.ZERO);
      if (rexWindowBound.isPreceding()) {
        return offsetLiteral == null
            ? SqlWindow.createUnboundedPreceding(POS)
            : SqlWindow.createPreceding(offsetLiteral, POS);
      } else if (rexWindowBound.isFollowing()) {
        return offsetLiteral == null
            ? SqlWindow.createUnboundedFollowing(POS)
            : SqlWindow.createFollowing(offsetLiteral, POS);
      } else {
        assert rexWindowBound.isCurrentRow();
        return SqlWindow.createCurrentRow(POS);
      }
    }

    public SqlLiteral toSql(RexWindowExclusion exclude) {
      switch (exclude) {
      case EXCLUDE_CURRENT_ROW: return SqlWindow.createExcludeCurrentRow(POS);
      case EXCLUDE_GROUP: return SqlWindow.createExcludeGroup(POS);
      case EXCLUDE_TIES: return SqlWindow.createExcludeTies(POS);
      case EXCLUDE_NO_OTHER: return SqlWindow.createExcludeNoOthers(POS);
      default: throw new AssertionError("Unsupported Window Exclusion: " + exclude);
      }
    }

    public List<SqlNode> toSql(Window.Group group, ImmutableList<RexLiteral> constants,
        int inputFieldCount) {
      final List<SqlNode> rexOvers = new ArrayList<>();
      final List<SqlNode> partitionKeys = new ArrayList<>();
      final List<SqlNode> orderByKeys = new ArrayList<>();
      for (int partition : group.keys) {
        partitionKeys.add(this.field(partition));
      }
      for (RelFieldCollation collation : group.orderKeys.getFieldCollations()) {
        // A window ORDER BY has no ordinal notion; resolve via field().
        this.addOrderItem(orderByKeys, collation, false);
      }
      SqlLiteral isRows = SqlLiteral.createBoolean(group.isRows, POS);
      SqlNode lowerBound = null;
      SqlNode upperBound = null;

      final SqlLiteral allowPartial = null;

      for (Window.RexWinAggCall winAggCall : group.aggCalls) {
        SqlAggFunction aggFunction = (SqlAggFunction) winAggCall.getOperator();
        final SqlWindow sqlWindow =
                SqlWindow.create(null, null,
                    new SqlNodeList(partitionKeys, POS),
                    new SqlNodeList(orderByKeys, POS),
                    isRows, lowerBound, upperBound, allowPartial,
                    toSql(group.exclude), POS);
        if (aggFunction.allowsFraming()) {
          lowerBound = createSqlWindowBound(group.lowerBound);
          upperBound = createSqlWindowBound(group.upperBound);
          sqlWindow.setLowerBound(lowerBound);
          sqlWindow.setUpperBound(upperBound);
        }

        RexShuttle replaceConstants = new RexShuttle() {
          @Override public RexNode visitInputRef(RexInputRef inputRef) {
            int index = inputRef.getIndex();
            RexNode ref;
            if (index > inputFieldCount - 1) {
              ref = constants.get(index - inputFieldCount);
            } else {
              ref = inputRef;
            }
            return ref;
          }
        };
        RexCall aggCall = (RexCall) winAggCall.accept(replaceConstants);
        List<SqlNode> operands = toSql(null, aggCall.operands);
        final SqlCall overCall =
            createOverCall(aggFunction, operands, sqlWindow,
                winAggCall.distinct, winAggCall.ignoreNulls);
        rexOvers.add(overCall);
      }
      return rexOvers;
    }

    protected Context getAliasContext(RexCorrelVariable variable) {
      throw new UnsupportedOperationException();
    }

    private SqlCall toSql(@Nullable RexProgram program, RexOver rexOver) {
      final RexWindow rexWindow = rexOver.getWindow();
      final SqlNodeList partitionList =
          new SqlNodeList(toSql(program, rexWindow.partitionKeys), POS);

      List<SqlNode> orderNodes = Expressions.list();
      for (RexFieldCollation rfc : rexWindow.orderKeys) {
        addOrderItem(orderNodes, program, rfc);
      }

      SqlAggFunction sqlAggregateFunction = rexOver.getAggOperator();

      // Inverse distribution functions such as PERCENTILE_CONT/DISC take their
      // sort key from a "WITHIN GROUP (ORDER BY ...)" clause rather than the
      // window's ORDER BY, as in
      // "PERCENTILE_CONT(x) WITHIN GROUP (ORDER BY y) OVER (PARTITION BY z)".
      // Route the window's order keys into a WITHIN GROUP wrapper and leave the
      // OVER clause with only the partition.
      final SqlNodeList groupOrderList;
      if (sqlAggregateFunction.requiresGroupOrder() == Optionality.MANDATORY
          && !orderNodes.isEmpty()) {
        groupOrderList = new SqlNodeList(orderNodes, POS);
        orderNodes = Expressions.list();
      } else {
        groupOrderList = null;
      }
      final SqlNodeList orderList =
          new SqlNodeList(orderNodes, POS);

      final SqlLiteral isRows =
          SqlLiteral.createBoolean(rexWindow.isRows(), POS);

      // null defaults to true.
      // During parsing the allowPartial == false (e.g. disallow partial)
      // is expand into CASE expression and is handled as a such.
      // Not sure if we can collapse this CASE expression back into
      // "disallow partial" and set the allowPartial = false.
      final SqlLiteral allowPartial = null;

      SqlNode lowerBound = null;
      SqlNode upperBound = null;
      SqlLiteral exclude = toSql(rexWindow.getExclude());

      if (sqlAggregateFunction.allowsFraming()) {
        lowerBound = createSqlWindowBound(rexWindow.getLowerBound());
        upperBound = createSqlWindowBound(rexWindow.getUpperBound());
      }

      final SqlWindow sqlWindow =
          SqlWindow.create(null, null, partitionList,
              orderList, isRows, lowerBound, upperBound, allowPartial, exclude, POS);

      final List<SqlNode> nodeList = toSql(program, rexOver.getOperands());
      return createOverCall(sqlAggregateFunction, nodeList, sqlWindow,
          rexOver.isDistinct(), rexOver.ignoreNulls(), groupOrderList);
    }

    private static SqlCall createOverCall(SqlAggFunction op, List<SqlNode> operands,
        SqlWindow window, boolean isDistinct, boolean ignoreNulls) {
      return createOverCall(op, operands, window, isDistinct, ignoreNulls, null);
    }

    private static SqlCall createOverCall(SqlAggFunction op, List<SqlNode> operands,
        SqlWindow window, boolean isDistinct, boolean ignoreNulls,
        @Nullable SqlNodeList groupOrderList) {
      if (op instanceof SqlSumEmptyIsZeroAggFunction) {
        // Rewrite "SUM0(x) OVER w" to "COALESCE(SUM(x) OVER w, 0)"
        final SqlCall node =
            createOverCall(SqlStdOperatorTable.SUM, operands, window, isDistinct, ignoreNulls,
                groupOrderList);
        return SqlStdOperatorTable.COALESCE.createCall(POS, node, ZERO);
      }
      SqlCall aggFunctionCall;
      if (isDistinct) {
        aggFunctionCall =
            op.createCall(SqlSelectKeyword.DISTINCT.symbol(POS), POS, operands);
      } else {
        aggFunctionCall = op.createCall(POS, operands);
      }
      if (ignoreNulls) {
        aggFunctionCall =
            SqlStdOperatorTable.IGNORE_NULLS.createCall(null, POS, aggFunctionCall);
      }
      if (groupOrderList != null && !groupOrderList.isEmpty()) {
        aggFunctionCall =
            SqlStdOperatorTable.WITHIN_GROUP.createCall(POS, aggFunctionCall,
                groupOrderList);
      }
      return SqlStdOperatorTable.OVER.createCall(POS, aggFunctionCall,
          window);
    }

    private SqlNode toSql(@Nullable RexProgram program, RexFieldCollation rfc) {
      SqlNode node = toSql(program, rfc.left);
      switch (rfc.getDirection()) {
      case DESCENDING:
      case STRICTLY_DESCENDING:
        node = SqlStdOperatorTable.DESC.createCall(POS, node);
        break;
      default:
        break;
      }
      if (rfc.getNullDirection()
              != dialect.defaultNullDirection(rfc.getDirection())) {
        switch (rfc.getNullDirection()) {
        case FIRST:
          node = SqlStdOperatorTable.NULLS_FIRST.createCall(POS, node);
          break;
        case LAST:
          node = SqlStdOperatorTable.NULLS_LAST.createCall(POS, node);
          break;
        default:
          break;
        }
      }
      return node;
    }

    private SqlNode createSqlWindowBound(RexWindowBound rexWindowBound) {
      if (rexWindowBound.isCurrentRow()) {
        return SqlWindow.createCurrentRow(POS);
      }
      if (rexWindowBound.isPreceding()) {
        if (rexWindowBound.isUnbounded()) {
          return SqlWindow.createUnboundedPreceding(POS);
        } else {
          SqlNode literal =
              toSql(null,
                  requireNonNull(rexWindowBound.getOffset(),
                      () -> "offset for window bound " + rexWindowBound));
          return SqlWindow.createPreceding(literal, POS);
        }
      }
      if (rexWindowBound.isFollowing()) {
        if (rexWindowBound.isUnbounded()) {
          return SqlWindow.createUnboundedFollowing(POS);
        } else {
          SqlNode literal =
              toSql(null,
                  requireNonNull(rexWindowBound.getOffset(),
                      () -> "offset for window bound " + rexWindowBound));
          return SqlWindow.createFollowing(literal, POS);
        }
      }

      throw new AssertionError("Unsupported Window bound: "
          + rexWindowBound);
    }

    private List<SqlNode> toSql(@Nullable RexProgram program, List<RexNode> operandList) {
      final List<SqlNode> list = new ArrayList<>();
      for (RexNode rex : operandList) {
        list.add(toSql(program, rex));
      }
      return list;
    }

    public List<SqlNode> fieldList() {
      return new AbstractList<SqlNode>() {
        @Override public SqlNode get(int index) {
          return field(index);
        }

        @Override public int size() {
          return fieldCount;
        }
      };
    }

    void addOrderItem(List<SqlNode> orderByList, RelFieldCollation field) {
      addOrderItem(orderByList, field, true);
    }

    /** Adds an ORDER BY item, optionally allowing an expression key to be
     * emitted as a positional ordinal. Ordinals are valid only in a
     * statement-level ORDER BY; callers such as a window's ORDER BY must pass
     * {@code allowsOrdinal = false}. */
    void addOrderItem(List<SqlNode> orderByList, RelFieldCollation field,
        boolean allowsOrdinal) {
      if (field.nullDirection != RelFieldCollation.NullDirection.UNSPECIFIED) {
        final boolean first =
            field.nullDirection == RelFieldCollation.NullDirection.FIRST;
        SqlNode nullDirectionNode =
            dialect.emulateNullDirection(field(field.getFieldIndex()),
                first, field.direction.isDescending());
        if (nullDirectionNode != null) {
          orderByList.add(nullDirectionNode);
          field =
              new RelFieldCollation(field.getFieldIndex(), field.getDirection(),
                  RelFieldCollation.NullDirection.UNSPECIFIED);
        }
      }
      orderByList.add(toSql(field, allowsOrdinal));
    }

    /** Converts a RexFieldCollation to an ORDER BY item. */
    private void addOrderItem(List<SqlNode> orderByList,
        @Nullable RexProgram program, RexFieldCollation field) {
      SqlNode node = toSql(program, field.left);
      SqlNode nullDirectionNode = null;
      if (field.getNullDirection() != RelFieldCollation.NullDirection.UNSPECIFIED) {
        final boolean first =
            field.getNullDirection() == RelFieldCollation.NullDirection.FIRST;
        nullDirectionNode =
            dialect.emulateNullDirection(node, first,
                field.getDirection().isDescending());
      }
      if (nullDirectionNode != null) {
        orderByList.add(nullDirectionNode);
        switch (field.getDirection()) {
        case DESCENDING:
        case STRICTLY_DESCENDING:
          node = SqlStdOperatorTable.DESC.createCall(POS, node);
          break;
        default:
          break;
        }
        orderByList.add(node);
      } else {
        orderByList.add(toSql(program, field));
      }
    }

    /** Converts a call to an aggregate function to an expression. */
    public SqlNode toSql(AggregateCall aggCall) {
      return toSql(aggCall.getAggregation(), aggCall.isDistinct(),
          Util.transform(aggCall.rexList, e -> toSql(null, e)),
          Util.transform(aggCall.getArgList(), this::field),
          aggCall.filterArg, aggCall.distinctKeys, aggCall.collation,
          aggCall.isApproximate());
    }

    /** Converts a call to an aggregate function, with a given list of operands,
     * to an expression. */
    private SqlNode toSql(SqlOperator op, boolean distinct,
        List<SqlNode> preOperandList, List<SqlNode> operandList,
        int filterArg, @Nullable ImmutableBitSet distinctKeys,
        RelCollation collation, boolean approximate) {
      final SqlLiteral qualifier =
          distinct ? SqlSelectKeyword.DISTINCT.symbol(POS) : null;

      if (op == SqlInternalOperators.LITERAL_AGG) {
        return preOperandList.get(0);
      }

      if (op instanceof SqlSumEmptyIsZeroAggFunction) {
        final SqlNode node =
            toSql(SqlStdOperatorTable.SUM, distinct, preOperandList,
                operandList, filterArg, distinctKeys, collation, approximate);
        return SqlStdOperatorTable.COALESCE.createCall(POS, node, ZERO);
      }

      // Handle filter on dialects that do support FILTER by generating CASE.
      if (filterArg >= 0 && !dialect.supportsAggregateFunctionFilter()) {
        // SUM(x) FILTER(WHERE b)  ==>  SUM(CASE WHEN b THEN x END)
        // COUNT(*) FILTER(WHERE b)  ==>  COUNT(CASE WHEN b THEN 1 END)
        // COUNT(x) FILTER(WHERE b)  ==>  COUNT(CASE WHEN b THEN x END)
        // COUNT(x, y) FILTER(WHERE b)  ==>  COUNT(CASE WHEN b THEN x END, y)
        final SqlNodeList whenList = SqlNodeList.of(field(filterArg));
        final SqlNodeList thenList =
            SqlNodeList.of(operandList.isEmpty()
                ? ONE
                : operandList.get(0));
        final SqlNode elseList = SqlLiteral.createNull(POS);
        final SqlCall caseCall =
            SqlStdOperatorTable.CASE.createCall(null, POS, null, whenList,
                thenList, elseList);
        final List<SqlNode> newOperandList = new ArrayList<>();
        newOperandList.add(caseCall);
        if (operandList.size() > 1) {
          newOperandList.addAll(Util.skip(operandList));
        }
        return toSql(op, distinct, preOperandList, newOperandList, -1,
            distinctKeys, collation, approximate);
      }

      if (op instanceof SqlCountAggFunction && operandList.isEmpty()) {
        // If there is no parameter in "count" function, add a star identifier
        // to it.
        operandList = ImmutableList.of(SqlIdentifier.STAR);
      }
      final SqlCall call0 =
          distinct && approximate && dialect.supportsApproxCountDistinct()
              ? SqlStdOperatorTable.APPROX_COUNT_DISTINCT.createCall(POS, operandList)
              : op.createCall(qualifier, POS, operandList);
      final SqlCall call1 = distinctKeys == null
          ? call0
          : SqlStdOperatorTable.WITHIN_DISTINCT.createCall(POS, call0,
              new SqlNodeList(Util.transform(distinctKeys.asList(), this::field),
                  POS));

      // Handle collation by generating WITHIN GROUP (ORDER BY ...)
      final SqlCall call2 = withOrder(call1, collation);

      // Handle filter by generating FILTER (WHERE ...)
      if (filterArg < 0) {
        return call2;
      }
      assert dialect.supportsAggregateFunctionFilter(); // we checked above
      return SqlStdOperatorTable.FILTER.createCall(POS, call2,
          field(filterArg));
    }

    /** Wraps a call in a {@link SqlKind#WITHIN_GROUP} call, if
     * {@code collation} is non-empty. */
    private SqlCall withOrder(SqlCall call, RelCollation collation) {
      if (collation.getFieldCollations().isEmpty()) {
        return call;
      }
      final List<SqlNode> orderByList = new ArrayList<>();
      for (RelFieldCollation field : collation.getFieldCollations()) {
        addOrderItem(orderByList, field, false);
      }
      return SqlStdOperatorTable.WITHIN_GROUP.createCall(POS, call,
          new SqlNodeList(orderByList, POS));
    }

    /** Converts a collation to an ORDER BY item. */
    public SqlNode toSql(RelFieldCollation collation) {
      return toSql(collation, true);
    }

    /** Converts a collation to an ORDER BY item; see
     * {@link #addOrderItem(List, RelFieldCollation, boolean)}. */
    public SqlNode toSql(RelFieldCollation collation, boolean allowsOrdinal) {
      SqlNode node = allowsOrdinal
          ? orderField(collation.getFieldIndex())
          : field(collation.getFieldIndex());
      switch (collation.getDirection()) {
      case DESCENDING:
      case STRICTLY_DESCENDING:
        node = SqlStdOperatorTable.DESC.createCall(POS, node);
        break;
      default:
        break;
      }
      if (collation.nullDirection != dialect.defaultNullDirection(collation.direction)) {
        switch (collation.nullDirection) {
        case FIRST:
          node = SqlStdOperatorTable.NULLS_FIRST.createCall(POS, node);
          break;
        case LAST:
          node = SqlStdOperatorTable.NULLS_LAST.createCall(POS, node);
          break;
        default:
          break;
        }
      }
      return node;
    }

    public abstract SqlImplementor implementor();

    /** Converts a {@link Range} to a SQL expression.
     *
     * @param <C> Value type */
    private static class RangeToSql<C extends Comparable<C>>
        implements RangeSets.Consumer<C> {
      private final List<SqlNode> list;
      private final Function<C, SqlNode> literalFactory;
      private final SqlNode arg;

      RangeToSql(SqlNode arg, List<SqlNode> list,
          Function<C, SqlNode> literalFactory) {
        this.arg = arg;
        this.list = list;
        this.literalFactory = literalFactory;
      }

      private void addAnd(SqlNode... nodes) {
        list.add(
            SqlUtil.createCall(SqlStdOperatorTable.AND, POS,
                ImmutableList.copyOf(nodes)));
      }

      private SqlNode op(SqlOperator op, C value) {
        return op.createCall(POS, arg, literalFactory.apply(value));
      }

      @Override public void all() {
        list.add(SqlLiteral.createBoolean(true, POS));
      }

      @Override public void atLeast(C lower) {
        list.add(op(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, lower));
      }

      @Override public void atMost(C upper) {
        list.add(op(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, upper));
      }

      @Override public void greaterThan(C lower) {
        list.add(op(SqlStdOperatorTable.GREATER_THAN, lower));
      }

      @Override public void lessThan(C upper) {
        list.add(op(SqlStdOperatorTable.LESS_THAN, upper));
      }

      @Override public void singleton(C value) {
        list.add(op(SqlStdOperatorTable.EQUALS, value));
      }

      @Override public void closed(C lower, C upper) {
        addAnd(op(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, lower),
            op(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, upper));
      }

      @Override public void closedOpen(C lower, C upper) {
        addAnd(op(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, lower),
            op(SqlStdOperatorTable.LESS_THAN, upper));
      }

      @Override public void openClosed(C lower, C upper) {
        addAnd(op(SqlStdOperatorTable.GREATER_THAN, lower),
            op(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, upper));
      }

      @Override public void open(C lower, C upper) {
        addAnd(op(SqlStdOperatorTable.GREATER_THAN, lower),
            op(SqlStdOperatorTable.LESS_THAN, upper));
      }
    }
  }

  /** Converts a {@link RexLiteral} in the context of a {@link RexProgram}
   * to a {@link SqlNode}. */
  public static SqlNode toSql(@Nullable RexProgram program, RexLiteral literal) {
    switch (literal.getTypeName()) {
    case SYMBOL:
      final Enum symbol = (Enum) literal.getValue();
      return SqlLiteral.createSymbol(symbol, POS);

    case ROW:
      //noinspection unchecked
      final List<RexLiteral> list = castNonNull(literal.getValueAs(List.class));
      return SqlStdOperatorTable.ROW.createCall(POS,
          list.stream().map(e -> toSql(program, e))
              .collect(toImmutableList()));

    case SARG:
      final Sarg arg = literal.getValueAs(Sarg.class);
      throw new AssertionError("sargs [" + arg
          + "] should be handled as part of predicates, not as literals");

    default:
      return toSql(literal);
    }
  }

  /** Converts a {@link RexLiteral} in the context of a {@link RexProgram}
   * to a {@link SqlNode}, preserving the literal's type.
   *
   * <p>The SQL text of a literal does not always imply the literal's type:
   * {@code 1} parses as INTEGER even if the literal's type is TINYINT, and
   * {@code NULL} loses its type entirely. This method wraps such literals in
   * a CAST that makes the type explicit; {@code dialect} supplies the SQL
   * syntax of the CAST target type. */
  public static SqlNode toSql(@Nullable RexProgram program, RexLiteral literal,
      SqlDialect dialect) {
    switch (literal.getTypeName()) {
    case ROW:
      // Cast the fields rather than the ROW call, because few dialects can
      // parse a cast to a ROW type.
      //noinspection unchecked
      final List<RexLiteral> list = castNonNull(literal.getValueAs(List.class));
      return SqlStdOperatorTable.ROW.createCall(POS,
          list.stream().map(e -> toSql(program, e, dialect))
              .collect(toImmutableList()));

    case SYMBOL:
    case SARG:
      return toSql(program, literal);

    default:
      final SqlNode node = toSql(program, literal);
      // A result that is not a SqlLiteral is already a CAST; for example
      // NaN becomes CAST('NaN' AS DOUBLE).
      return node instanceof SqlLiteral
          ? castIfTypeAmbiguous((SqlLiteral) node, literal.getType(), dialect)
          : node;
    }
  }

  /** Wraps a literal in a CAST to {@code type} if the type that the
   * validator would infer for the literal's SQL text differs from
   * {@code type}. */
  private static SqlNode castIfTypeAmbiguous(SqlLiteral literal, RelDataType type,
      SqlDialect dialect) {
    switch (type.getSqlTypeName()) {
    case NULL:
    case ANY:
    case UNKNOWN:
      // No valid SQL syntax for casts to these types
      return literal;
    default:
      break;
    }
    if (typeMatches(literal, type)) {
      return literal;
    }
    final SqlNode castSpec = dialect.getCastSpec(type);
    if (castSpec == null) {
      return literal;
    }
    return SqlStdOperatorTable.CAST.createCall(POS, literal, castSpec);
  }

  /** Returns whether the type that the validator infers for {@code literal}'s
   * SQL text matches {@code type}. Ignores nullability, and collation. */
  private static boolean typeMatches(SqlLiteral literal, RelDataType type) {
    final RelDataTypeFactory typeFactory = RexBuilder.DEFAULT.getTypeFactory();
    final RelDataType impliedType = literal.createSqlType(typeFactory);
    if (SqlTypeUtil.isCharacter(impliedType) && SqlTypeUtil.isCharacter(type)) {
      return impliedType.getSqlTypeName() == type.getSqlTypeName()
          && impliedType.getPrecision() == type.getPrecision()
          && Objects.equals(impliedType.getCharset(), type.getCharset());
    }
    return SqlTypeUtil.equalSansNullability(typeFactory, impliedType, type);
  }

  /** Converts a {@link RexLiteral} to a {@link SqlLiteral}. */
  public static SqlNode toSql(RexLiteral literal) {
    SqlTypeName typeName = literal.getTypeName();
    switch (typeName) {
    case SYMBOL:
      final Enum symbol = (Enum) literal.getValue();
      return SqlLiteral.createSymbol(symbol, POS);

    case ROW:
      //noinspection unchecked
      final List<RexLiteral> list = castNonNull(literal.getValueAs(List.class));
      return SqlStdOperatorTable.ROW.createCall(POS,
          list.stream().map(SqlImplementor::toSql)
              .collect(toImmutableList()));

    case SARG:
      final Sarg arg = literal.getValueAs(Sarg.class);
      throw new AssertionError("sargs [" + arg
          + "] should be handled as part of predicates, not as literals");
    default:
      break;
    }
    SqlTypeFamily family =
        requireNonNull(typeName.getFamily(),
            () -> "literal " + literal
                + " has null SqlTypeFamily, and is SqlTypeName is " + typeName);
    switch (family) {
    case CHARACTER: {
      final NlsString value = literal.getValueAs(NlsString.class);
      if (value != null) {
        final String defaultCharset = CalciteSystemProperty.DEFAULT_CHARSET.value();
        final String charsetName = value.getCharsetName();
        if (!defaultCharset.equals(charsetName)) {
          // Set the charset only if it is not the same as the default charset
          return SqlLiteral.createCharString(
              value.getValue(), charsetName, POS);
        }
      }
      // Create a string without specifying a charset
      return SqlLiteral.createCharString((String) castNonNull(literal.getValue2()), POS);
    }
    case NUMERIC:
    case EXACT_NUMERIC: {
      if (SqlTypeName.APPROX_TYPES.contains(typeName)) {
        final Double d = castNonNull(literal.getValueAs(Double.class));
        // BigDecimal cannot represent IEEE 754 special values
        // (NaN, ±Infinity) or negative zero.
        if (!Double.isFinite(d)
            || (d == 0 && Double.doubleToRawLongBits(d) != 0L)) {
          final SqlNode strLiteral =
              SqlLiteral.createCharString(d.toString(), POS);
          final SqlDataTypeSpec typeSpec =
              new SqlDataTypeSpec(new SqlBasicTypeNameSpec(typeName, POS), POS);
          return SqlStdOperatorTable.CAST.createCall(POS, strLiteral, typeSpec);
        }
        final String digits = literal.getType().getSqlTypeName() == SqlTypeName.REAL
            ? Float.toString(d.floatValue())
            : d.toString();
        return SqlLiteral.createApproxNumeric(digits, POS);
      } else {
        final BigDecimal bd = castNonNull(literal.getValueAs(BigDecimal.class));
        if (!SqlUtil.isBoundedDecimal(bd)) {
          throw new IllegalStateException(
              "DECIMAL literal exceeds the configured plain-notation bound: " + bd);
        }
        return SqlLiteral.createExactNumeric(bd.toPlainString(), POS);
      }
    }
    case APPROXIMATE_NUMERIC:
      // This case is currently unreachable, because the type family can never be
      // APPROXIMATE_NUMERIC -- see the definition of SqlTypeName.
      throw new AssertionError("Unreachable");
    case BOOLEAN:
      return SqlLiteral.createBoolean(castNonNull(literal.getValueAs(Boolean.class)),
          POS);
    case INTERVAL_YEAR_MONTH:
    case INTERVAL_DAY_TIME:
      final boolean negative = castNonNull(literal.getValueAs(Boolean.class));
      return SqlLiteral.createInterval(negative ? -1 : 1,
          castNonNull(literal.getValueAs(String.class)),
          castNonNull(literal.getType().getIntervalQualifier()), POS);
    case DATE:
      return SqlLiteral.createDate(castNonNull(literal.getValueAs(DateString.class)),
          POS);
    case TIME:
      return SqlLiteral.createTime(castNonNull(literal.getValueAs(TimeString.class)),
          literal.getType().getPrecision(), POS);
    case TIMESTAMP:
      return SqlLiteral.createTimestamp(typeName,
          castNonNull(literal.getValueAs(TimestampString.class)),
          literal.getType().getPrecision(), POS);
    case UUID:
      return SqlLiteral.createUuid(castNonNull(literal.getValueAs(UUID.class)), POS);
    case BINARY:
      return SqlLiteral.createBinaryString(castNonNull(literal.getValueAs(byte[].class)), POS);
    case GEO:
      return SqlLiteral.createCharString(castNonNull(literal.getValue()).toString(), POS);
    case ANY:
    case NULL:
      switch (typeName) {
      case NULL:
        return SqlLiteral.createNull(POS);
      default:
        break;
      }
    // fall through
    default:
      throw new AssertionError(literal + ": " + typeName);
    }
  }

  protected Context getAliasContext(RexCorrelVariable variable) {
    return requireNonNull(
        correlTableMap.get(variable.id),
        () -> "variable " + variable.id + " is not found");
  }

  /** Simple implementation of {@link Context} that cannot handle sub-queries
   * or correlations. Because it is so simple, you do not need to create a
   * {@link SqlImplementor} or {@link org.apache.calcite.tools.RelBuilder}
   * to use it. It is a good way to convert a {@link RexNode} to SQL text. */
  public static class SimpleContext extends Context {
    private final IntFunction<SqlNode> field;
    private final boolean preserveLiteralTypes;

    public SimpleContext(SqlDialect dialect, IntFunction<SqlNode> field) {
      this(dialect, field, false);
    }

    public SimpleContext(SqlDialect dialect, IntFunction<SqlNode> field,
        boolean preserveLiteralTypes) {
      super(dialect, 0, false);
      this.field = field;
      this.preserveLiteralTypes = preserveLiteralTypes;
    }

    @Override protected boolean preservesLiteralTypes() {
      return preserveLiteralTypes;
    }

    @Override public SqlImplementor implementor() {
      throw new UnsupportedOperationException();
    }

    @Override public SqlNode field(int ordinal) {
      return field.apply(ordinal);
    }
  }

  /** Implementation of {@link Context} that has an enclosing
   * {@link SqlImplementor} and can therefore do non-trivial expressions. */
  protected abstract class BaseContext extends Context {
    BaseContext(SqlDialect dialect, int fieldCount) {
      super(dialect, fieldCount);
    }

    @Override protected Context getAliasContext(RexCorrelVariable variable) {
      return SqlImplementor.this.getAliasContext(variable);
    }

    @Override protected boolean preservesLiteralTypes() {
      return preserveLiteralTypes;
    }

    @Override public SqlImplementor implementor() {
      return SqlImplementor.this;
    }
  }

  private static int computeFieldCount(
      Map<String, RelDataType> aliases) {
    int x = 0;
    for (RelDataType type : aliases.values()) {
      x += type.getFieldCount();
    }
    return x;
  }

  public Context selectListContext(SqlNodeList sqlNodeList, boolean aliasRef) {
    return new SelectListContext(dialect, sqlNodeList.size(), aliasRef, sqlNodeList);
  }

  public Context aliasContext(Map<String, RelDataType> aliases,
      boolean qualified) {
    return new AliasContext(dialect, aliases, qualified);
  }

  public Context joinContext(Context leftContext, Context rightContext) {
    return new JoinContext(dialect, leftContext, rightContext);
  }

  public Context matchRecognizeContext(Context context) {
    return new MatchRecognizeContext(dialect, ((AliasContext) context).aliases);
  }

  public Context tableFunctionScanContext(List<SqlNode> inputSqlNodes) {
    return new TableFunctionScanContext(dialect, inputSqlNodes);
  }

  public Context windowTableFunctionScanContext(SqlNode inputTableNode,
      List<SqlNode> inputFieldNodes) {
    return new WindowTableFunctionScanContext(dialect, inputTableNode, inputFieldNodes);
  }

  /** Context for translating MATCH_RECOGNIZE clause. */
  public class MatchRecognizeContext extends AliasContext {
    protected MatchRecognizeContext(SqlDialect dialect,
        Map<String, RelDataType> aliases) {
      super(dialect, aliases, false);
    }

    @Override public SqlNode toSql(@Nullable RexProgram program, RexNode rex) {
      if (rex.getKind() == SqlKind.LITERAL) {
        final RexLiteral literal = (RexLiteral) rex;
        if (literal.getTypeName().getFamily() == SqlTypeFamily.CHARACTER) {
          return new SqlIdentifier(castNonNull(RexLiteral.stringValue(literal)), POS);
        }
      }
      return super.toSql(program, rex);
    }
  }

  /** Implementation of Context that precedes field references with their
   * "table alias" based on the current sub-query's FROM clause. */
  public class AliasContext extends BaseContext {
    private final boolean qualified;
    private final Map<String, RelDataType> aliases;

    /** Creates an AliasContext; use {@link #aliasContext(Map, boolean)}. */
    protected AliasContext(SqlDialect dialect,
        Map<String, RelDataType> aliases, boolean qualified) {
      super(dialect, computeFieldCount(aliases));
      this.aliases = aliases;
      this.qualified = qualified;
    }

    @Override public SqlNode field(int ordinal) {
      for (Map.Entry<String, RelDataType> alias : aliases.entrySet()) {
        final List<RelDataTypeField> fields = alias.getValue().getFieldList();
        if (ordinal < fields.size()) {
          RelDataTypeField field = fields.get(ordinal);
          return new SqlIdentifier(!qualified
              ? ImmutableList.of(field.getName())
              : ImmutableList.of(alias.getKey(), field.getName()),
              POS);
        }
        ordinal -= fields.size();
      }
      throw new AssertionError(
          "field ordinal " + ordinal + " out of range " + aliases);
    }
  }

  /** Context for translating ON clause of a JOIN from {@link RexNode} to
   * {@link SqlNode}. */
  class JoinContext extends BaseContext {
    private final SqlImplementor.Context leftContext;
    private final SqlImplementor.Context rightContext;

    /** Creates a JoinContext; use {@link #joinContext(Context, Context)}. */
    private JoinContext(SqlDialect dialect, Context leftContext,
        Context rightContext) {
      super(dialect, leftContext.fieldCount + rightContext.fieldCount);
      this.leftContext = leftContext;
      this.rightContext = rightContext;
    }

    @Override public SqlNode field(int ordinal) {
      if (ordinal < leftContext.fieldCount) {
        return leftContext.field(ordinal);
      } else {
        return rightContext.field(ordinal - leftContext.fieldCount);
      }
    }

    @Override protected RexCall reverseCall(RexCall call) {
      switch (call.getKind()) {
      case EQUALS:
      case IS_DISTINCT_FROM:
      case IS_NOT_DISTINCT_FROM:
      case GREATER_THAN:
      case GREATER_THAN_OR_EQUAL:
      case LESS_THAN:
      case LESS_THAN_OR_EQUAL:
        assert call.operands.size() == 2;
        final RexNode op0 = call.operands.get(0);
        final RexNode op1 = call.operands.get(1);
        if (op0 instanceof RexInputRef
            && op1 instanceof RexInputRef
            && ((RexInputRef) op1).getIndex() < leftContext.fieldCount
            && ((RexInputRef) op0).getIndex() >= leftContext.fieldCount) {
          // Arguments were of form 'op1 = op0'
          final SqlOperator op2 = requireNonNull(call.getOperator().reverse());
          return (RexCall) RexBuilder.DEFAULT.makeCall(call.getParserPosition(), op2, op1, op0);
        }
        // fall through
      default:
        return call;
      }
    }
  }

  /** Context for translating call of a TableFunctionScan from {@link RexNode} to
   * {@link SqlNode}. */
  class TableFunctionScanContext extends BaseContext {
    private final List<SqlNode> inputSqlNodes;

    TableFunctionScanContext(SqlDialect dialect, List<SqlNode> inputSqlNodes) {
      super(dialect, inputSqlNodes.size());
      this.inputSqlNodes = inputSqlNodes;
    }

    @Override public SqlNode field(int ordinal) {
      return inputSqlNodes.get(ordinal);
    }
  }


  /**
   * Context for translating call of a WindowTableFunction from {@link RexNode} to
   * {@link SqlNode}.*/
  class WindowTableFunctionScanContext extends BaseContext {
    private final SqlNode inputTableNode;
    private final List<SqlNode> inputFieldNodes;

    WindowTableFunctionScanContext(SqlDialect dialect,
            SqlNode inputTableNode,
            List<SqlNode> inputFieldNodes) {
      super(dialect, inputFieldNodes.size());
      this.inputFieldNodes = inputFieldNodes;
      this.inputTableNode = inputTableNode;
    }

    @Override public SqlNode field(int ordinal) {
      return inputFieldNodes.get(ordinal);
    }

    private boolean isWindowTableFunctionRex(RexNode rex) {
      return (rex instanceof RexCall)
          && (((RexCall) rex).getOperator() instanceof SqlWindowTableFunction);
    }

    @Override public SqlNode toSql(@Nullable RexProgram program, RexNode rex) {
      if (isWindowTableFunctionRex(rex)) {
        // Convert SqlWindowTableFunction operator without the PARAM_DATA to sqlNode.
        SqlNode callNode = super.toSql(null, rex);
        // Reconstruct the callNode with inputTableNode as the PARAM_DATA.
        List<SqlNode> operandList = new ArrayList<>();
        operandList.add(inputTableNode);
        operandList.addAll(((SqlBasicCall) callNode).getOperandList());
        callNode =
          new SqlBasicCall(((SqlBasicCall) callNode).getOperator(),
              operandList, callNode.getParserPosition());
        return callNode;
      }
      return super.toSql(program, rex);
    };
  }

  /**
   * A context that uses a select list.
   */
  final class SelectListContext extends BaseContext {
    private final boolean aliasRef;
    private final SqlNodeList selectList;

    /**
     * Creates a SelectListContext.
     *
     * @param dialect    SQL dialect.
     * @param fieldCount Number of fields.
     * @param aliasRef   If true, and a select-list item at a given ordinal has an alias
     *                   (e.g. {@code SUM(x) AS sx}), then a call to {@code field(ordinal)}
     *                   will return the alias ({@code sx}). If false, it will return the
     *                   full expression ({@code SUM(x)}).
     * @param selectList The list of expressions in a SELECT clause.
     */
    SelectListContext(
        SqlDialect dialect, int fieldCount, boolean aliasRef, SqlNodeList selectList) {
      super(dialect, fieldCount);
      this.aliasRef = aliasRef;
      this.selectList = selectList;
    }

    @Override public SqlNode field(int ordinal) {
      final SqlNode selectItem = selectList.get(ordinal);
      switch (selectItem.getKind()) {
      case AS:
        final SqlCall asCall = (SqlCall) selectItem;
        SqlNode alias = asCall.operand(1);
        if (aliasRef && !SqlUtil.isGeneratedAlias(((SqlIdentifier) alias).getSimple())) {
          // For BigQuery, given the query
          //   SELECT SUM(x) AS x FROM t HAVING(SUM(t.x) > 0)
          // we can generate
          //   SELECT SUM(x) AS x FROM t HAVING(x > 0)
          // because 'x' in HAVING resolves to the 'AS x' not 't.x'.
          return alias;
        }
        return asCall.operand(0);
      default:
        break;
      }
      return selectItem;
    }

    @Override public SqlNode orderField(int ordinal) {
      // If the field expression is an unqualified column identifier
      // and matches a different alias, use an ordinal.
      // For example, given
      //    SELECT deptno AS empno, empno AS x FROM emp ORDER BY emp.empno
      // we generate
      //    SELECT deptno AS empno, empno AS x FROM emp ORDER BY 2
      // "ORDER BY empno" would give incorrect result;
      // "ORDER BY x" is acceptable but is not preferred.
      final SqlNode node = super.orderField(ordinal);
      if (node instanceof SqlIdentifier
          && ((SqlIdentifier) node).isSimple()) {
        final String name = ((SqlIdentifier) node).getSimple();
        for (Ord<SqlNode> selectItem : Ord.zip(selectList)) {
          if (selectItem.i != ordinal) {
            final String alias =
                SqlValidatorUtil.alias(selectItem.e);
            if (name.equalsIgnoreCase(alias) && dialect.getConformance().isSortByAlias()) {
              return SqlLiteral.createExactNumeric(
                  Integer.toString(ordinal + 1), SqlParserPos.ZERO);
            }
          }
        }
      }
      return node;
    }
  }

  /** Result of implementing a node. */
  public class Result {
    final SqlNode node;
    final @Nullable String neededAlias;
    private final @Nullable RelDataType neededType;
    private final Map<String, RelDataType> aliases;
    final List<Clause> clauses;
    private final boolean anon;
    /** Whether to treat {@link #expectedClauses} as empty for the
     * purposes of figuring out whether we need a new sub-query. */
    private final boolean ignoreClauses;
    /** Clauses that will be generated to implement current relational
     * expression. */
    private final ImmutableSet<Clause> expectedClauses;
    private final @Nullable RelNode expectedRel;
    private final boolean needNew;

    /**
     * Whether to force explicit alias generation in FROM clause.
     * Set to true when this Result is used in a correlation context
     * where the table alias must be explicit even if the dialect
     * normally supports implicit aliases.
     */
    private final boolean forceExplicitAlias;

    public Result(SqlNode node, Collection<Clause> clauses, @Nullable String neededAlias,
        @Nullable RelDataType neededType, Map<String, RelDataType> aliases) {
      this(node, clauses, neededAlias, neededType, aliases, false, false,
          ImmutableSet.of(), null, false);
    }

    private Result(SqlNode node, Collection<Clause> clauses, @Nullable String neededAlias,
        @Nullable RelDataType neededType, Map<String, RelDataType> aliases, boolean anon,
        boolean ignoreClauses, Set<Clause> expectedClauses,
        @Nullable RelNode expectedRel, boolean forceExplicitAlias) {
      this.node = node;
      this.neededAlias = neededAlias;
      this.neededType = neededType;
      this.aliases = aliases;
      this.clauses = ImmutableList.copyOf(clauses);
      this.anon = anon;
      this.ignoreClauses = ignoreClauses;
      this.expectedClauses = ImmutableSet.copyOf(expectedClauses);
      this.expectedRel = expectedRel;
      this.forceExplicitAlias = forceExplicitAlias;
      final Set<Clause> clauses2 =
          ignoreClauses ? ImmutableSet.of() : expectedClauses;
      this.needNew = expectedRel != null
          && needNewSubQuery(expectedRel, this.clauses, clauses2);
    }

    /** Creates a builder for the SQL of the given relational expression,
     * using the clauses that you declared when you called
     * {@link #visitInput(RelNode, int, Set)}. */
    public Builder builder(RelNode rel) {
      return builder(rel, expectedClauses);
    }

    // CHECKSTYLE: IGNORE 3
    /** @deprecated Provide the expected clauses up-front, when you call
     * {@link #visitInput(RelNode, int, Set)}, then create a builder using
     * {@link #builder(RelNode)}. */
    @Deprecated // to be removed before 2.0
    public Builder builder(RelNode rel, Clause clause, Clause... clauses) {
      return builder(rel, ImmutableSet.copyOf(Lists.asList(clause, clauses)));
    }

    /** Once you have a Result of implementing a child relational expression,
     * call this method to create a Builder to implement the current relational
     * expression by adding additional clauses to the SQL query.
     *
     * <p>You need to declare which clauses you intend to add. If the clauses
     * are "later", you can add to the same query. For example, "GROUP BY" comes
     * after "WHERE". But if they are the same or earlier, this method will
     * start a new SELECT that wraps the previous result.
     *
     * <p>When you have called
     * {@link Builder#setSelect(SqlNodeList)},
     * {@link Builder#setWhere(SqlNode)} etc. call
     * {@link Builder#result(SqlNode, Collection, RelNode, Map)}
     * to fix the new query.
     *
     * @param rel Relational expression being implemented
     * @return A builder
     */
    private Builder builder(RelNode rel, Set<Clause> clauses) {
      assert expectedClauses.containsAll(clauses);
      assert rel.equals(expectedRel);
      final Set<Clause> clauses2 = ignoreClauses ? ImmutableSet.of() : clauses;
      final boolean needNew = needNewSubQuery(rel, this.clauses, clauses2);
      assert needNew == this.needNew;
      final Result input = needNew || node.getKind() != SqlKind.SELECT
          ? forDerivedRelation()
          : this;
      SqlSelect select;
      Expressions.FluentList<Clause> clauseList = Expressions.list();
      if (needNew) {
        select = input.subSelect();
      } else {
        select = input.asSelect();
        clauseList.addAll(input.clauses);
      }
      clauseList.appendAll(clauses);
      final Context newContext;
      Map<String, RelDataType> newAliases = null;
      final SqlNodeList selectList = select.getSelectList();
      if (!selectList.equals(SqlNodeList.SINGLETON_STAR)) {
        final boolean aliasRef = expectedClauses.contains(Clause.HAVING)
            && dialect.getConformance().isHavingAlias();
        newContext = selectListContext(selectList, aliasRef);
      } else {
        boolean qualified =
            !dialect.hasImplicitTableAlias() || input.aliases.size() > 1;
        // basically, we did a subSelect() since needNew is set and neededAlias is not null
        // now, we need to make sure that we need to update the alias context.
        // if our aliases map has a single element:  <neededAlias, rowType>,
        // then we don't need to rewrite the alias but otherwise, it should be updated.
        if (needNew
            && neededAlias != null
            && (input.aliases.size() != 1 || !input.aliases.containsKey(neededAlias))) {
          newAliases =
              ImmutableMap.of(neededAlias, rel.getInput(0).getRowType());
          newContext = aliasContext(newAliases, qualified);
        } else {
          newContext = aliasContext(input.aliases, qualified);
        }
        if (!dialect.supportGenerateSelectStar(rel.getInput(0))) {
          // Rename each expanded column to its (unique) row-type field name.
          // Otherwise a sub-query that wraps a join with duplicate field names
          // (e.g. two columns named DEPTNO) would expose two identically named
          // columns, which is ambiguous when referenced from an outer query.
          final List<String> fieldNames = rel.getRowType().getFieldNames();
          final List<SqlNode> expandedSelectList = new ArrayList<>();
          for (int i = 0; i < newContext.fieldCount; i++) {
            final SqlNode field = newContext.field(i);
            expandedSelectList.add(i < fieldNames.size()
                ? renameAs(field, fieldNames.get(i))
                : field);
          }
          select.setSelectList(new SqlNodeList(expandedSelectList, POS));
        }
      }
      if (input != this) {
        restoreOutputFieldNames(rel, select, newContext);
      }
      return new Builder(rel, clauseList, select, newContext, isAnon(),
          needNew && !input.aliases.containsKey(neededAlias) ? newAliases : input.aliases);
    }

    /** Restores field names after an input was renamed for a derived relation. */
    private void restoreOutputFieldNames(RelNode rel, SqlSelect select,
        Context context) {
      final RelDataType rowType = rel.getRowType();
      if (!select.getSelectList().equals(SqlNodeList.SINGLETON_STAR)
          || context.fieldCount != rowType.getFieldCount()) {
        return;
      }
      final List<String> fieldNames = rowType.getFieldNames();
      // Project internal aliases back to the row type field names.
      for (int i = 0; i < context.fieldCount; i++) {
        final String name = SqlValidatorUtil.alias(context.field(i));
        if (name == null || !name.equals(fieldNames.get(i))) {
          final List<SqlNode> selectList = new ArrayList<>();
          for (int j = 0; j < context.fieldCount; j++) {
            addSelect(selectList, context.field(j), rowType);
          }
          select.setSelectList(new SqlNodeList(selectList, POS));
          return;
        }
      }
    }

    /** Returns whether a new sub-query is required. */
    private boolean needNewSubQuery(
        RelNode rel, List<Clause> clauses,
        Set<Clause> expectedClauses) {
      if (clauses.isEmpty()) {
        return false;
      }
      final Clause maxClause = Collections.max(clauses);
      // If old and new clause are equal and belong to below set,
      // then new SELECT wrap is not required
      final Set<Clause> nonWrapSet = ImmutableSet.of(Clause.SELECT);
      for (Clause clause : expectedClauses) {
        if (maxClause.ordinal() > clause.ordinal()
            || (maxClause == clause
                && !nonWrapSet.contains(clause))) {
          return true;
        }
      }

      if (rel instanceof Project
          && clauses.contains(Clause.HAVING)
          && dialect.getConformance().isHavingAlias()) {
        return true;
      }

      if (rel instanceof Aggregate
          && (clauses.contains(Clause.ORDER_BY)
          || clauses.contains(Clause.FETCH)
          || clauses.contains(Clause.OFFSET))) {
        return true;
      }

      // Cannot merge two window functions
      boolean containsOver = containsOver(node);
      if (rel instanceof Project
          && ((Project) rel).containsOver()
          && containsOver) {
        return true;
      }

      if (rel instanceof Window && containsOver) {
        return true;
      }

      if (rel instanceof Project
          && clauses.contains(Clause.ORDER_BY)
          && dialect.getConformance().isSortByOrdinal()
          && hasSortByOrdinal(node)) {
        // Cannot merge a Project that contains sort by ordinal under it.
        return true;
      }

      if (rel instanceof Project) {
        Project project = (Project) rel;
        RelNode input = project.getInput();
        if (input instanceof Aggregate) {
          // Cannot merge because "select 1 from t"
          // is different from "select 1 from (select count(1) from t)"
          //
          // Some databases don't allow "GROUP BY ()". On those databases,
          //   SELECT MIN(1) FROM t
          // is valid and
          //   SELECT 1 FROM t GROUP BY ()
          // is not. So, if an aggregate has no group keys we can only remove
          // the subquery if there is at least one aggregate function.
          // See RelToSqlConverter.buildAggregate.
          final Aggregate aggregate = (Aggregate) input;
          final ImmutableBitSet fieldsUsed =
              RelOptUtil.InputFinder.bits(project.getProjects(), null);
          final boolean hasAggregate =
              !aggregate.getGroupSet().isEmpty()
                  || !aggregate.getAggCallList().isEmpty();
          if (hasAggregate && fieldsUsed.isEmpty()) {
            return true;
          }
        }
      }

      if (rel instanceof Aggregate) {
        final Aggregate agg = (Aggregate) rel;
        final boolean hasNestedAgg =
            hasNested(agg, SqlImplementor::isAggregate);
        final boolean hasNestedWindowedAgg =
            hasNested(agg, SqlImplementor::isWindowedAggregate);
        if (!dialect.supportsNestedAggregations()
            && (hasNestedAgg || hasNestedWindowedAgg)) {
          return true;
        }

        if (clauses.contains(Clause.GROUP_BY)) {
          // Avoid losing the distinct attribute of inner aggregate.
          return !hasNestedAgg || Aggregate.isNotGrandTotal(agg);
        }

        if (groupKeysContainOver(agg)) {
          return true;
        }

        if (!dialect.supportsGroupByLiteral()
            && hasGroupByLiteral(agg)) {
          return true;
        }
      }

      return false;
    }

    /**
     * Returns whether any grouping key of {@code aggregate} is represented by
     * a literal expression in this result's {@code SELECT} list.
     */
    private boolean hasGroupByLiteral(Aggregate aggregate) {
      if (!(node instanceof SqlSelect)) {
        return false;
      }

      final SqlNodeList selectList = ((SqlSelect) node).getSelectList();
      if (selectList.equals(SqlNodeList.SINGLETON_STAR)) {
        return false;
      }

      for (int groupKey : aggregate.getGroupSet()) {
        if (groupKey >= selectList.size()) {
          return false;
        }
        final SqlNode expression = SqlUtil.stripAs(selectList.get(groupKey));
        // A literal wrapped in a CAST is also considered a literal.
        if (SqlUtil.isLiteral(expression, true)) {
          return true;
        }
      }
      return false;
    }

    /**
     * Return whether the given {@link SqlNode} contains a sort by using an ordinal / numeric
     * literal. Checks recursively if the node is a {@link SqlSelect} or a {@link SqlBasicCall}.
     *
     * @param sqlNode SqlNode to check
     */
    private boolean hasSortByOrdinal(@Nullable SqlNode sqlNode) {
      if (sqlNode == null) {
        return false;
      }
      if (sqlNode instanceof SqlNumericLiteral) {
        return true;
      }
      if (sqlNode instanceof SqlSelect) {
        final SqlNodeList orderList = ((SqlSelect) sqlNode).getOrderList();
        if (orderList == null) {
          return false;
        }
        for (SqlNode child : orderList) {
          if (hasSortByOrdinal(child)) {
            return true;
          }
        }
      } else if (sqlNode instanceof SqlBasicCall) {
        for (SqlNode operand : ((SqlBasicCall) sqlNode).getOperandList()) {
          if (hasSortByOrdinal(operand)) {
            return true;
          }
        }
      }
      return false;
    }

    private boolean containsOver(@Nullable SqlNode node) {
      if (node == null) {
        return false;
      }
      final boolean[] result = {false};
      node.accept(new SqlBasicVisitor<@Nullable Void>() {
        @Override public @Nullable Void visit(SqlCall call) {
          if (result[0]) {
            return null;
          }
          if (call.getKind() == SqlKind.WINDOW) {
            result[0] = true;
            return null;
          }
          for (SqlNode operand : call.getOperandList()) {
            if (operand != null) {
              operand.accept(this);
            }
          }
          return null;
        }
      });
      return result[0];
    }

    /** Returns whether an {@link Aggregate} contains nested operands that
     * match the predicate.
     *
     * @param aggregate Aggregate node
     * @param operandPredicate Predicate for the nested operands
     * @return whether any nested operands matches the predicate */
    private boolean hasNested(
        Aggregate aggregate,
        Predicate<SqlNode> operandPredicate) {
      final boolean[] result = {false};
      if (node instanceof SqlSelect) {
        SqlNodeList selectList = ((SqlSelect) node).getSelectList();
        if (!selectList.equals(SqlNodeList.SINGLETON_STAR)) {
          final Set<Integer> aggregatesArgs =
              RelOptUtil.getAllFields2(ImmutableBitSet.of(),
                  aggregate.getAggCallList());
          for (int aggregatesArg : aggregatesArgs) {
            if (selectList.get(aggregatesArg) instanceof SqlBasicCall) {
              final SqlBasicCall call = (SqlBasicCall) selectList.get(aggregatesArg);
              if (call != null) {
                call.accept(new SqlShuttle() {
                  @Override public @Nullable SqlNode visit(SqlCall call) {
                    result[0] = result[0] || operandPredicate.test(call);
                    return super.visit(call);
                  }
                });
              }
            }
          }
        }
      }
      return result[0];
    }

    /** Returns the highest clause that is in use. */
    @Deprecated
    public Clause maxClause() {
      return Collections.max(clauses);
    }

    /** Returns a node that can be included in the FROM clause or a JOIN. It has
     * an alias that is unique within the query. The alias is implicit if it
     * can be derived using the usual rules (For example, "SELECT * FROM emp" is
     * equivalent to "SELECT * FROM emp AS emp".) */
    public SqlNode asFrom() {
      if (neededAlias != null) {
        final SqlIdentifier id = new SqlIdentifier(neededAlias, POS);
        if (node.getKind() == SqlKind.AS) {
          // If we already have an AS node, we need to replace the alias
          // This is especially relevant for the VALUES clause rendering
          SqlCall sqlCall = (SqlCall) node;
          List<SqlNode> operands = new ArrayList<>(sqlCall.getOperandList());
          operands.set(1, id);
          return SqlStdOperatorTable.AS.createCall(POS, operands);
        } else {
          return SqlStdOperatorTable.AS.createCall(POS, node, id);
        }
      }
      return node;
    }

    public SqlSelect subSelect() {
      return wrapSelect(asFrom());
    }

    /** Converts a non-query node into a SELECT node. Set operators (UNION,
     * INTERSECT, EXCEPT) remain as is. */
    public SqlSelect asSelect() {
      if (node instanceof SqlSelect) {
        SqlSelect select = (SqlSelect) node;
        // Check if we need to add explicit alias to FROM clause
        if (forceExplicitAlias && neededAlias != null) {
          SqlNode from = select.getFrom();

          // Only add alias if FROM doesn't already have one
          if (from != null && from.getKind() != SqlKind.AS) {
            SqlNode newFrom =
                SqlStdOperatorTable.AS.createCall(POS, from,
                new SqlIdentifier(neededAlias, POS));
            select.setFrom(newFrom);
          }
        }
        return select;
      }
      // For non-SELECT nodes, wrap in SELECT *
      if (forceExplicitAlias || !dialect.hasImplicitTableAlias() || hasConflictTableAlias(node)) {
        return wrapSelect(asFrom());
      }
      return wrapSelect(node);
    }

    private boolean hasConflictTableAlias(SqlNode node) {
      if (!(node instanceof SqlIdentifier)) {
        return false;
      }
      if (correlTableMap.isEmpty()) {
        return false;
      }
      if (neededAlias == null) {
        return false;
      }
      final String tableAlias = Util.last(((SqlIdentifier) node).names);
      for (Context context : correlTableMap.values()) {
        if (containsAlias(context, tableAlias)) {
          return true;
        }
      }
      return false;
    }

    private boolean containsAlias(Context context, String alias) {
      if (context instanceof AliasContext) {
        return ((AliasContext) context).aliases.containsKey(alias);
      }
      if (context instanceof JoinContext) {
        final JoinContext joinContext = (JoinContext) context;
        return containsAlias(joinContext.leftContext, alias)
            || containsAlias(joinContext.rightContext, alias);
      }
      return false;
    }

    public void stripTrivialAliases(SqlNode node) {
      switch (node.getKind()) {
      case SELECT:
        final SqlSelect select = (SqlSelect) node;
        final SqlNodeList nodeList = select.getSelectList();
        if (nodeList != null) {
          for (int i = 0; i < nodeList.size(); i++) {
            final SqlNode n = nodeList.get(i);
            if (n.getKind() == SqlKind.AS) {
              final SqlCall call = (SqlCall) n;
              final SqlIdentifier identifier = call.operand(1);
              if (SqlUtil.isGeneratedAlias(identifier.getSimple())) {
                nodeList.set(i, call.operand(0));
              }
            }
          }
        }
        break;

      case UNION:
      case INTERSECT:
      case EXCEPT:
      case INSERT:
      case UPDATE:
      case DELETE:
      case MERGE:
        final SqlCall call = (SqlCall) node;
        for (SqlNode operand : call.getOperandList()) {
          if (operand != null) {
            stripTrivialAliases(operand);
          }
        }
        break;
      default:
        break;
      }
    }

    /** Strips trivial aliases if anon. */
    private SqlNode maybeStrip(SqlNode node) {
      if (anon) {
        stripTrivialAliases(node);
      }
      return node;
    }

    /** Converts a non-query node into a SELECT node. Set operators (UNION,
     * INTERSECT, EXCEPT) and DML operators (INSERT, UPDATE, DELETE, MERGE)
     * remain as is. */
    public SqlNode asStatement() {
      switch (node.getKind()) {
      case UNION:
      case INTERSECT:
      case EXCEPT:
      case INSERT:
      case UPDATE:
      case DELETE:
      case MERGE:
        return maybeStrip(node);
      default:
        return maybeStrip(maybeExpandStar(asSelect()));
      }
    }

    /** If the dialect does not support {@code SELECT *} and the select list
     * is {@link SqlNodeList#SINGLETON_STAR}, replaces it with explicit column
     * references derived from the result's aliases. */
    SqlSelect maybeExpandStar(SqlSelect select) {
      if (expectedRel != null
          && !expectedRel.getInputs().isEmpty()
          && select.getSelectList().equals(SqlNodeList.SINGLETON_STAR)
          && !dialect.supportGenerateSelectStar(expectedRel.getInput(0))) {
        boolean qualified =
            !dialect.hasImplicitTableAlias() || aliases.size() > 1;
        final Context ctx = aliasContext(aliases, qualified);
        // Rename each expanded column to its (unique) row-type field name.
        // Otherwise a sub-query that wraps a join with duplicate field names
        // (e.g. two columns named DEPTNO) would expose two identically named
        // columns, which is ambiguous when referenced from an outer query.
        final List<String> fieldNames = expectedRel.getRowType().getFieldNames();
        final List<SqlNode> expandedList = new ArrayList<>();
        for (int i = 0; i < ctx.fieldCount; i++) {
          final SqlNode field = ctx.field(i);
          expandedList.add(i < fieldNames.size()
              ? renameAs(field, fieldNames.get(i))
              : field);
        }
        return new SqlSelect(select.getParserPosition(),
            (SqlNodeList) select.getOperandList().get(0),
            new SqlNodeList(expandedList, POS),
            select.getFrom(),
            select.getWhere(),
            select.getGroup(),
            select.getHaving(),
            select.getWindowList(),
            select.getQualify(),
            select.getOrderList(),
            select.getOffset(),
            select.getFetch(),
            select.getHints());
      }
      return select;
    }

    /** Converts a non-query node into a SELECT node. Set operators (UNION,
     * INTERSECT, EXCEPT) and VALUES remain as is. */
    public SqlNode asQueryOrValues() {
      switch (node.getKind()) {
      case UNION:
      case INTERSECT:
      case EXCEPT:
      case VALUES:
        return maybeStrip(node);
      default:
        return maybeStrip(maybeExpandStar(asSelect()));
      }
    }

    /** Returns a context that always qualifies identifiers. Useful if the
     * Context deals with just one arm of a join, yet we wish to generate
     * a join condition that qualifies column names to disambiguate them. */
    public Context qualifiedContext() {
      return aliasContext(aliases, true);
    }

    /** Returns a result for use as a derived relation in the FROM clause of an
     * enclosing query. Field names are made unique according to the dialect so
     * that the enclosing query can reference them. */
    private Result forDerivedRelation() {
      if (neededType == null) {
        return this;
      }
      final List<String> fieldNames =
          SqlValidatorUtil.uniquify(neededType.getFieldNames(),
              dialect.isCaseSensitive());
      if (fieldNames.equals(neededType.getFieldNames())) {
        return this;
      }
      final RelDataType type = renameRowTypeFields(neededType, fieldNames);
      final SqlNode newNode = withOutputFieldNames(fieldNames);
      final ImmutableMap.Builder<String, RelDataType> aliasBuilder =
          ImmutableMap.builder();
      for (Map.Entry<String, RelDataType> alias : aliases.entrySet()) {
        aliasBuilder.put(alias.getKey(),
            alias.getValue() == neededType ? type : alias.getValue());
      }
      return new Result(newNode, clauses, neededAlias, type, aliasBuilder.build(), anon,
          ignoreClauses, expectedClauses, expectedRel, forceExplicitAlias);
    }

    /** Returns this result's SQL node with {@code fieldNames} as its output
     * field names.
     *
     * @param fieldNames Output field names
     */
    private SqlNode withOutputFieldNames(List<String> fieldNames) {
      if (node.getKind() == SqlKind.AS) {
        final SqlCall call = (SqlCall) node;
        final List<SqlNode> operands = call.getOperandList();
        // AS operands have the form [relation, relationAlias, fieldAlias0, ...],
        // so field aliases start at index 2. If there is one alias per output field,
        // replace the field aliases with fieldNames.
        final int fieldAliasStart = 2;
        if (operands.size() == fieldNames.size() + fieldAliasStart) {
          final List<SqlNode> newOperands = new ArrayList<>(operands.size());
          newOperands.add(call.operand(0));
          newOperands.add(call.operand(1));
          for (String fieldName : fieldNames) {
            newOperands.add(new SqlIdentifier(fieldName, POS));
          }
          return SqlStdOperatorTable.AS.createCall(POS, newOperands);
        }
      }
      return withSelectFieldNames(fieldNames);
    }

    /** Returns this result as a SELECT whose items use {@code fieldNames}.
     *
     * @param fieldNames Names for the SELECT items
     */
    private SqlNode withSelectFieldNames(List<String> fieldNames) {
      final SqlSelect select = asSelect();
      final SqlNodeList selectList = select.getSelectList();
      assert selectList.equals(SqlNodeList.SINGLETON_STAR)
          || selectList.size() == fieldNames.size();
      final List<SqlNode> newSelectList = new ArrayList<>();
      final Context context =
          aliasContext(aliases, !dialect.hasImplicitTableAlias() || aliases.size() > 1);
      if (selectList.equals(SqlNodeList.SINGLETON_STAR)) {
        for (int i = 0; i < fieldNames.size(); i++) {
          addSelect(newSelectList, context.field(i), fieldNames.get(i));
        }
      } else {
        for (int i = 0; i < fieldNames.size(); i++) {
          SqlNode selectItem = selectList.get(i);
          if (selectItem.getKind() == SqlKind.AS) {
            selectItem = ((SqlCall) selectItem).operand(0);
          }
          if (selectItem instanceof SqlIdentifier
              && ((SqlIdentifier) selectItem).isSimple()
              && aliases.size() > 1) {
            selectItem = context.field(i);
          }
          addSelect(newSelectList, selectItem, fieldNames.get(i));
        }
      }
      select.setSelectList(new SqlNodeList(newSelectList, POS));
      return select;
    }

    /**
     * In join, when the left and right nodes have been generated,
     * update their alias with 'neededAlias' if not null.
     */
    public Result resetAlias() {
      final Result input = forDerivedRelation();
      if (input.neededAlias == null) {
        return input;
      }
      return new Result(input.node, input.clauses, input.neededAlias, input.neededType,
          ImmutableMap.of(input.neededAlias, castNonNull(input.neededType)), input.anon,
          input.ignoreClauses, input.expectedClauses, input.expectedRel,
          input.forceExplicitAlias);
    }

    /**
     * Sets the alias of the join or correlate just created.
     *
     * @param alias New alias
     * @param type type of the node associated with the alias
     */
    public Result resetAlias(String alias, RelDataType type) {
      final Result input = forDerivedRelation();
      final RelDataType aliasType =
          input.neededType != null && neededType == type ? input.neededType : type;
      return new Result(input.node, input.clauses, alias, input.neededType,
          ImmutableMap.of(alias, aliasType), input.anon, input.ignoreClauses,
          input.expectedClauses, input.expectedRel, input.forceExplicitAlias);
    }

    /**
     * Sets the alias and forces explicit alias generation in FROM clause.
     * Used when correlation requires an explicit table alias.
     *
     * @param alias New alias to use
     * @param type Type of the node associated with the alias
     * @return New Result with forced explicit alias
     */
    public Result resetAliasForCorrelation(String alias, RelDataType type) {
      final Result input = forDerivedRelation();
      final RelDataType aliasType =
          input.neededType != null && neededType == type ? input.neededType : type;
      return new Result(
          input.node,
          input.clauses,
          alias,
          input.neededType,
          ImmutableMap.of(alias, aliasType),
          input.anon,
          input.ignoreClauses,
          input.expectedClauses,
          input.expectedRel,
          true);
    }

    /** Returns a copy of this Result, overriding the value of {@code anon}. */
    Result withAnon(boolean anon) {
      return anon == this.anon ? this
          : new Result(node, clauses, neededAlias, neededType, aliases, anon,
              ignoreClauses, expectedClauses, expectedRel, false);
    }

    /** Returns a copy of this Result, overriding the value of
     * {@code ignoreClauses} and {@code expectedClauses}. */
    Result withExpectedClauses(boolean ignoreClauses,
        Set<? extends Clause> expectedClauses, RelNode expectedRel) {
      return ignoreClauses == this.ignoreClauses
          && expectedClauses.equals(this.expectedClauses)
          && expectedRel == this.expectedRel
          ? this
          : new Result(node, clauses, neededAlias, neededType, aliases, anon,
              ignoreClauses, ImmutableSet.copyOf(expectedClauses), expectedRel, false);
    }
  }

  /** Builder. */
  public class Builder {
    private final RelNode rel;
    final List<Clause> clauses;
    final SqlSelect select;
    public final Context context;
    final boolean anon;
    private final @Nullable Map<String, RelDataType> aliases;

    public Builder(RelNode rel, List<Clause> clauses, SqlSelect select,
        Context context, boolean anon,
        @Nullable Map<String, RelDataType> aliases) {
      this.rel = requireNonNull(rel, "rel");
      this.clauses = ImmutableList.copyOf(clauses);
      this.select = requireNonNull(select, "select");
      this.context = requireNonNull(context, "context");
      this.anon = anon;
      this.aliases = aliases;
    }

    public void setSelect(SqlNodeList nodeList) {
      select.setSelectList(nodeList);
    }

    public void setWhere(SqlNode node) {
      assert clauses.contains(Clause.WHERE);
      select.setWhere(node);
    }

    public void setGroupBy(SqlNodeList nodeList) {
      assert clauses.contains(Clause.GROUP_BY);
      select.setGroupBy(nodeList);
    }

    public void setHaving(SqlNode node) {
      assert clauses.contains(Clause.HAVING);
      select.setHaving(node);
    }

    public void setOrderBy(SqlNodeList nodeList) {
      assert clauses.contains(Clause.ORDER_BY);
      select.setOrderBy(nodeList);
    }

    public void setFetch(SqlNode fetch) {
      assert clauses.contains(Clause.FETCH);
      select.setFetch(fetch);
    }

    public void setOffset(SqlNode offset) {
      assert clauses.contains(Clause.OFFSET);
      select.setOffset(offset);
    }

    public void addOrderItem(List<SqlNode> orderByList,
        RelFieldCollation field) {
      context.addOrderItem(orderByList, field);
    }

    public Result result() {
      return SqlImplementor.this.result(select, clauses, rel, aliases)
          .withAnon(anon);
    }
  }

  /** Clauses in a SQL query. Ordered by evaluation order.
   * SELECT is set only when there is a NON-TRIVIAL SELECT clause. */
  public enum Clause {
    FROM, WHERE, GROUP_BY, HAVING, SELECT, SET_OP, ORDER_BY, FETCH, OFFSET
  }
}
