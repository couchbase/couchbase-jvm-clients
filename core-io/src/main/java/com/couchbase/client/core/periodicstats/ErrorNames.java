/*
 * Copyright (c) 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.periodicstats;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.error.CasMismatchException;
import com.couchbase.client.core.error.DocumentExistsException;
import com.couchbase.client.core.error.DocumentLockedException;
import com.couchbase.client.core.error.DocumentNotFoundException;
import com.couchbase.client.core.error.subdoc.PathExistsException;
import com.couchbase.client.core.error.subdoc.PathMismatchException;
import com.couchbase.client.core.error.subdoc.PathNotFoundException;
import com.couchbase.client.core.util.CbThrowables;

import java.util.Arrays;
import java.util.List;

// Names operation errors for the periodic stats, and identifies the expected errors that are excluded from them.
@Stability.Internal
final class ErrorNames {
  private ErrorNames() {
  }

  // Expected outcomes that applications commonly use for control flow (currently all KV).  Matched with instanceof,
  // so subclasses (e.g. DocumentNotFoundOnReplicaException) are excluded too.
  private static final List<Class<?>> CONTROL_FLOW = Arrays.asList(
    DocumentNotFoundException.class,
    DocumentExistsException.class,
    CasMismatchException.class,
    DocumentLockedException.class,
    PathNotFoundException.class,
    PathExistsException.class,
    PathMismatchException.class
  );

  private static final String SUFFIX = "Exception";

  static final class Info {
    final String name;
    final boolean controlFlow;

    Info(String name, boolean controlFlow) {
      this.name = name;
      this.controlFlow = controlFlow;
    }
  }

  // Computed once per exception class.
  private static final ClassValue<Info> INFO = new ClassValue<Info>() {
    @Override
    protected Info computeValue(Class<?> type) {
      return new Info(name(type), CONTROL_FLOW.stream().anyMatch(c -> c.isAssignableFrom(type)));
    }
  };

  static Info info(Throwable err) {
    return INFO.get(CbThrowables.unwrapCompletionException(err).getClass());
  }

  // The RFC 0058 name is the exception name without the "Exception" suffix, and the JVM exception names match it.
  // Other exceptions, including non-Couchbase ones, are stripped the same way (e.g. "IllegalArgument").
  static String name(Class<?> type) {
    String simple = type.getSimpleName();
    if (simple.isEmpty()) {
      simple = type.getName();
    }
    if (simple.endsWith(SUFFIX) && simple.length() > SUFFIX.length()) {
      return simple.substring(0, simple.length() - SUFFIX.length());
    }
    return simple;
  }
}
