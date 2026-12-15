/*
 * Copyright 2019 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.util;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.error.CouchbaseException;
import org.jspecify.annotations.Nullable;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.function.Predicate;

import static java.util.Collections.newSetFromMap;
import static java.util.Objects.requireNonNull;

@Stability.Internal
public class CbThrowables {
  private CbThrowables() {
    throw new AssertionError("not instantiable");
  }

  /**
   * Walks the causal chain of the given throwable (starting with the given throwable itself)
   * and returns the first throwable that is an instance of the specified type.
   */
  public static <T extends Throwable> Optional<T> findCause(Throwable t, final Class<T> type) {
    for (; t != null; t = t.getCause()) {
      if (type.isAssignableFrom(t.getClass())) {
        return Optional.of(type.cast(t));
      }
    }
    return Optional.empty();
  }

  // Futures that fail inside a dependent stage (e.g. thenApply) complete with the error wrapped in a CompletionException.
  public static Throwable unwrapCompletionException(Throwable t) {
    while (t instanceof CompletionException && t.getCause() != null) {
      t = t.getCause();
    }
    return t;
  }

  // The last throwable in the causal chain (or the given one, if it has no cause).  Stops on a cycle.
  public static Throwable rootCause(Throwable t) {
    Set<Throwable> seen = newSetFromMap(new IdentityHashMap<>());
    while (t.getCause() != null && seen.add(t)) {
      t = t.getCause();
    }
    return t;
  }

  /**
   * Returns true if the given throwable or any throwable in its causal chain is an instance of the given type.
   */
  public static boolean hasCause(Throwable t, final Class<? extends Throwable> type) {
    return findCause(t, type).isPresent();
  }

  /**
   * If the given Throwable is an instance of RuntimeException or Error, throw it.
   * Otherwise do nothing.
   */
  public static void throwIfUnchecked(Throwable t) {
    requireNonNull(t);
    if (t instanceof RuntimeException) {
      throw (RuntimeException) t;
    }
    if (t instanceof Error) {
      throw (Error) t;
    }
  }

  /**
   * If the given Throwable is an instance of the given class, throw it.
   * Otherwise do nothing.
   */
  public static <T extends Throwable> void throwIfInstanceOf(Throwable t, Class<T> clazz) throws T {
    requireNonNull(t);
    if (clazz.isInstance(t)) {
      throw clazz.cast(t);
    }
  }

  /**
   * Throws the given throwable if it is unchecked, otherwise throws
   * a new CouchbaseException with the given exception as a cause.
   *
   * @return this function always throws an exception, and never returns a value
   */
  public static RuntimeException propagate(Throwable t) {
    throwIfUnchecked(t);
    throw new CouchbaseException(t.getMessage(), t);
  }

  public static String getStackTraceAsString(Throwable t) {
    StringWriter w = new StringWriter();
    t.printStackTrace(new PrintWriter(w));
    return w.toString();
  }

  /**
   * Modifies the stack trace of the given throwable by removing elements
   * that do not match the filter predicate.
   * <p>
   * Applies the modification recursively to the throwable's causal chain
   * and suppressed throwables.
   */
  public static void filterStackTrace(
    Throwable t,
    Predicate<StackTraceElement> filter
  ) {
    requireNonNull(t);
    filterStackTraceRecursive(t, filter, newSetFromMap(new IdentityHashMap<>()));
  }

  private static void filterStackTraceRecursive(
    @Nullable Throwable t,
    Predicate<StackTraceElement> filter,
    Set<Throwable> seen
  ) {
    if (t == null || !seen.add(t)) {
      return;
    }

    t.setStackTrace(
      Arrays.stream(t.getStackTrace())
        .filter(filter)
        .toArray(StackTraceElement[]::new)
    );

    filterStackTraceRecursive(t.getCause(), filter, seen);

    for (Throwable suppressed : t.getSuppressed()) {
      filterStackTraceRecursive(suppressed, filter, seen);
    }
  }
}
