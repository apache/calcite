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

import org.apache.calcite.adapter.enumerable.CallImplementor;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.Function;
import org.apache.calcite.schema.FunctionParameter;
import org.apache.calcite.schema.ImplementableFunction;
import org.apache.calcite.schema.ScalarFunction;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.TranslatableTable;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AggregateFunctionImpl;
import org.apache.calcite.schema.impl.ReflectiveFunctionBase;
import org.apache.calcite.schema.impl.ScalarFunctionImpl;
import org.apache.calcite.schema.impl.TableFunctionImpl;
import org.apache.calcite.schema.impl.TableMacroImpl;
import org.apache.calcite.schema.impl.ViewTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.Smalls;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Multimap;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * Tests queries that call different user-defined functions that have the same
 * simple name.
 *
 * <p>Schemas {@code S1} (whose functions add 100) and {@code S2} (whose
 * functions add 200, and which is the default schema) contain functions with
 * the same names. If the planner confuses them, a query returns wrong results.
 *
 * <p>This class is public because generated code calls its methods.
 */
public class UdfSameNameTest {
  private static final String T = " from (values (1), (2)) as t (x)";

  /** Calls both functions using qualified names. */
  private static final String QUALIFIED = "select s1.f(x) as a, s2.f(x) as b" + T;

  /** The unqualified name "f" is S1.F in the view, S2.F in the query. */
  private static final String VIEW = "select c as a, f(x) as b from s1.v";

  /** The calls are in two scalar sub-queries that are otherwise identical. */
  private static final String SUB_QUERY = "select"
      + " (select s1.f(x) from (values (1)) as t (x)) as a,"
      + " (select s2.f(x) from (values (1)) as t (x)) as b";

  private static final String[] BOTH_ROWS = {"A=101; B=201", "A=102; B=202"};

  /** Creates a connection where S1 and S2 have a function called "F", and view
   * S1.V calls "f" without a qualifier. */
  private static CalciteAssert.AssertThat with(Function f1, Function f2) {
    return CalciteAssert.that().with(connection -> {
      final CalciteConnection c = connection.unwrap(CalciteConnection.class);
      final SchemaPlus root = c.getRootSchema();
      final SchemaPlus s1 = root.add("S1", new AbstractSchema());
      s1.add("F", f1);
      if (f1 instanceof ScalarFunction) {
        s1.add("V",
            ViewTable.viewMacro(root, "select x, f(x) as c" + T,
                ImmutableList.of("S1"), ImmutableList.of("S1", "V"), false));
      }
      root.add("S2", new AbstractSchema()).add("F", f2);
      c.setSchema("S2");
      return connection;
    });
  }

  private static void checkScalar(Function f1, Function f2) {
    with(f1, f2).query(QUALIFIED).returnsUnordered(BOTH_ROWS);
    with(f1, f2).query(VIEW).returnsUnordered(BOTH_ROWS);
    with(f1, f2).query(SUB_QUERY).returnsUnordered("A=101; B=201");
  }

  @Test void testScalarFunctionImpl() {
    checkScalar(
        requireNonNull(ScalarFunctionImpl.create(Add100.class, "eval")),
        requireNonNull(ScalarFunctionImpl.create(Add200.class, "eval")));
  }

  /** The functions have the same class, which does not override
   * {@code equals}. */
  @Test void testCustomScalarFunction() {
    checkScalar(new AddFunction(100), new AddFunction(200));
  }

  /** The functions have the same class, which overrides {@code equals}. */
  @Test void testCustomScalarFunctionWithEquals() {
    checkScalar(new AddFunctionWithEquals(100), new AddFunctionWithEquals(200));
  }

  @Test void testAggregateFunction() {
    with(requireNonNull(AggregateFunctionImpl.create(Sum100.class)),
        requireNonNull(AggregateFunctionImpl.create(Sum200.class)))
        .query(QUALIFIED)
        .returnsUnordered("A=103; B=203");
  }

  @Test void testTableFunction() {
    with(requireNonNull(TableFunctionImpl.create(Fibonacci3.class, "eval")),
        requireNonNull(TableFunctionImpl.create(Fibonacci5.class, "eval")))
        .query("select sum(n) as s from table(s1.f())\n"
            + "union all\n"
            + "select sum(n) as s from table(s2.f())")
        .returnsUnordered("S=7", "S=12");
  }

  @Test void testTableMacro() {
    with(requireNonNull(TableMacroImpl.create(Macro100.class)),
        requireNonNull(TableMacroImpl.create(Macro200.class)))
        .query("select * from table(s1.f('x'))\n"
            + "union all\n"
            + "select * from table(s2.f('x'))")
        .returnsUnordered("c=x100", "c=x200");
  }

  /** If a schema creates a new function on each lookup, and its class does not
   * override {@code equals}, identical calls are not equal, but queries still
   * return the right results. */
  @Test void testNewFunctionOnEachLookup() {
    checkNewFunctionOnEachLookup(() -> new AddFunction(100));
  }

  @Test void testNewFunctionWithEqualsOnEachLookup() {
    checkNewFunctionOnEachLookup(() -> new AddFunctionWithEquals(100));
  }

  private static void checkNewFunctionOnEachLookup(Supplier<Function> supplier) {
    final CalciteAssert.AssertThat with =
        CalciteAssert.that().with(connection -> {
          final CalciteConnection c = connection.unwrap(CalciteConnection.class);
          c.getRootSchema().add("S3", new AbstractSchema() {
            @Override protected Multimap<String, Function> getFunctionMultimap() {
              return ImmutableMultimap.of("F", supplier.get());
            }
          }).setCacheEnabled(false);
          c.setSchema("S3");
          return connection;
        });
    with.query("select f(x) as a, f(x) as b" + T)
        .returnsUnordered("A=101; B=101", "A=102; B=102");
    with.query("select f(x) as a, count(*) as c" + T + " group by f(x)")
        .returnsUnordered("A=101; C=1", "A=102; C=1");
    with.query("select f(x) as a" + T + " order by f(x) desc")
        .returns("A=102\nA=101\n");
  }

  /** Scalar function that adds 100. */
  public static class Add100 {
    public static int eval(int x) {
      return x + 100;
    }
  }

  /** Scalar function that adds 200. */
  public static class Add200 {
    public static int eval(int x) {
      return x + 200;
    }
  }

  /** Aggregate function that adds 100 to the sum. */
  public static class Sum100 {
    public static int init() {
      return 100;
    }

    public static int add(int accumulator, int x) {
      return accumulator + x;
    }

    public static int result(int accumulator) {
      return accumulator;
    }
  }

  /** Aggregate function that adds 200 to the sum. */
  public static class Sum200 {
    public static int init() {
      return 200;
    }

    public static int add(int accumulator, int x) {
      return accumulator + x;
    }

    public static int result(int accumulator) {
      return accumulator;
    }
  }

  /** Table function that returns Fibonacci numbers up to 3. */
  public static class Fibonacci3 {
    public static ScannableTable eval() {
      return Smalls.fibonacciTableWithLimit(3);
    }
  }

  /** Table function that returns Fibonacci numbers up to 5. */
  public static class Fibonacci5 {
    public static ScannableTable eval() {
      return Smalls.fibonacciTableWithLimit(5);
    }
  }

  /** Table macro that appends "100". */
  public static class Macro100 {
    public static TranslatableTable eval(String s) {
      return Smalls.strView(s + "100");
    }
  }

  /** Table macro that appends "200". */
  public static class Macro200 {
    public static TranslatableTable eval(String s) {
      return Smalls.strView(s + "200");
    }
  }

  /** Scalar function that has state, and does not override {@code equals}. */
  private static class AddFunction implements ScalarFunction,
      ImplementableFunction {
    final int delta;

    AddFunction(int delta) {
      this.delta = delta;
    }

    @Override public List<FunctionParameter> getParameters() {
      return ReflectiveFunctionBase.builder().add(int.class, "x").build();
    }

    @Override public RelDataType getReturnType(RelDataTypeFactory typeFactory) {
      return typeFactory.createSqlType(SqlTypeName.INTEGER);
    }

    @Override public CallImplementor getImplementor() {
      return (translator, call, nullAs) ->
          Expressions.add(
              translator.translateList(call.getOperands(), nullAs).get(0),
              Expressions.constant(delta));
    }
  }

  /** As {@link AddFunction}, but overrides {@code equals}. */
  private static class AddFunctionWithEquals extends AddFunction {
    AddFunctionWithEquals(int delta) {
      super(delta);
    }

    @Override public boolean equals(@Nullable Object obj) {
      return obj instanceof AddFunctionWithEquals
          && delta == ((AddFunctionWithEquals) obj).delta;
    }

    @Override public int hashCode() {
      return delta;
    }
  }
}
