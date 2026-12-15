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

import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.error.DocumentNotFoundException;
import com.couchbase.client.core.error.DocumentNotFoundOnReplicaException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.error.subdoc.PathMismatchException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ErrorNamesTest {
  @Test
  void stripsExceptionSuffix() {
    assertEquals("UnambiguousTimeout", ErrorNames.name(UnambiguousTimeoutException.class));
    assertEquals("Couchbase", ErrorNames.name(CouchbaseException.class));
    assertEquals("IllegalArgument", ErrorNames.name(IllegalArgumentException.class));
  }

  @Test
  void keepsNamesWithoutSuffix() {
    assertEquals("Exception", ErrorNames.name(Exception.class));
    assertEquals("OutOfMemoryError", ErrorNames.name(OutOfMemoryError.class));
  }

  @Test
  void anonymousClassUsesFullName() {
    Class<?> anonymous = new RuntimeException() {}.getClass();
    assertEquals(anonymous.getName(), ErrorNames.name(anonymous));
  }

  @Test
  void unwrapsCompletionException() {
    ErrorNames.Info info = ErrorNames.info(new CompletionException(new DocumentNotFoundException(null)));
    assertEquals("DocumentNotFound", info.name);
    assertTrue(info.controlFlow);
  }

  @Test
  void controlFlowIncludesSubclasses() {
    ErrorNames.Info info = ErrorNames.info(new DocumentNotFoundOnReplicaException(null));
    assertEquals("DocumentNotFoundOnReplica", info.name);
    assertTrue(info.controlFlow);

    assertTrue(ErrorNames.info(new PathMismatchException(null)).controlFlow);
  }

  @Test
  void otherErrorsAreNotControlFlow() {
    assertFalse(ErrorNames.info(new CouchbaseException("x")).controlFlow);
    assertFalse(ErrorNames.info(new UnambiguousTimeoutException("x", null)).controlFlow);
    assertFalse(ErrorNames.info(new IllegalStateException()).controlFlow);
  }
}
