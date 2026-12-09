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
package org.apache.calcite.plan.volcano;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.util.Pair;

import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * A rule queue that manages rule matches for cascades planner.
 */
class TopDownRuleQueue extends RuleQueue {

  private final Map<RelNode, Deque<VolcanoRuleMatch>> matches = new HashMap<>();

  private final Set<String> names = new HashSet<>();

  TopDownRuleQueue(VolcanoPlanner planner) {
    super(planner);
  }

  @Override public void addMatch(VolcanoRuleMatch match) {
    RelNode rel = match.rel(0);
    Deque<VolcanoRuleMatch> queue = matches.
        computeIfAbsent(rel, id -> new ArrayDeque<>());
    addMatch(match, queue);
  }

  private void addMatch(VolcanoRuleMatch match, Deque<VolcanoRuleMatch> queue) {
    if (!names.add(match.toString())) {
      return;
    }

    // The substitution rule would be applied first though it is added at the end of the queue.
    // The process looks like:
    //   1) put the non-substitution rule at the front and substitution rule at the end of the queue
    //   2) get each rule from the queue in order from first to last and generate an ApplyRule task
    //   3) push each ApplyRule task into the task stack
    // As a result, substitution rule is executed first since the ApplyRule(substitution) task is
    // popped earlier than the ApplyRule(non-substitution) task from the stack.
    if (!planner.isSubstituteRule(match)) {
      queue.addFirst(match);
    } else {
      queue.addLast(match);
    }
  }

  public @Nullable VolcanoRuleMatch popMatch(Pair<RelNode, Predicate<VolcanoRuleMatch>> category) {
    final Deque<VolcanoRuleMatch> queue = matches.get(category.left);
    if (queue == null) {
      return null;
    }
    return pop(queue.iterator(), category.right);
  }

  /**
   * Removes and returns the match that is the last in the queue of the rel,
   * among the matches that satisfy the predicate.
   *
   * <p>A task that takes the matches of a rel one by one and applies each
   * of them at once calls this method. The last match is the one that
   * {@link #popMatch(Pair)} returns last. Thus the matches that are in the
   * queue are applied in the same order as when all of them are popped first
   * and the tasks are executed from a stack. A match that is added while the
   * task is in progress is applied by the same task: a substitution match
   * goes next, any other match goes after the matches that are in the queue.
   */
  public @Nullable VolcanoRuleMatch popLastMatch(
      Pair<RelNode, Predicate<VolcanoRuleMatch>> category) {
    final Deque<VolcanoRuleMatch> queue = matches.get(category.left);
    if (queue == null) {
      return null;
    }
    return pop(queue.descendingIterator(), category.right);
  }

  private @Nullable VolcanoRuleMatch pop(Iterator<VolcanoRuleMatch> iterator,
      @Nullable Predicate<VolcanoRuleMatch> predicate) {
    while (iterator.hasNext()) {
      VolcanoRuleMatch next = iterator.next();
      if (predicate != null && !predicate.test(next)) {
        continue;
      }
      iterator.remove();
      if (!skipMatch(next)) {
        return next;
      }
    }
    return null;
  }

  @Override public boolean clear() {
    boolean empty = matches.isEmpty();
    matches.clear();
    names.clear();
    return !empty;
  }
}
