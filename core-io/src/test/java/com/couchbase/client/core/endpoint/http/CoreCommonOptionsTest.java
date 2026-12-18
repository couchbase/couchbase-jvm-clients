/*
 * Copyright 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.endpoint.http;

import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.retry.BestEffortRetryStrategy;
import com.couchbase.client.core.retry.RetryStrategy;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static com.couchbase.client.core.util.CbCollections.mapOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;

class CoreCommonOptionsTest {

  @Test
  void withParentSpanReplacesOnlyTheParentSpan() {
    RequestSpan originalSpan = mock(RequestSpan.class);
    RequestSpan newSpan = mock(RequestSpan.class);
    CoreCommonOptions original = allOptionsSet(originalSpan);

    CoreCommonOptions result = original.withParentSpan(newSpan);

    assertEquals(Optional.of(newSpan), result.parentSpan());
    assertEquals(original.timeout(), result.timeout());
    assertEquals(original.retryStrategy(), result.retryStrategy());
    assertSame(original.clientContext(), result.clientContext());
  }

  @Test
  void withParentSpanAcceptsNull() {
    CoreCommonOptions result = allOptionsSet(mock(RequestSpan.class)).withParentSpan(null);

    assertEquals(Optional.empty(), result.parentSpan());
  }

  @Test
  void withParentSpanOnDefault() {
    RequestSpan span = mock(RequestSpan.class);

    CoreCommonOptions result = CoreCommonOptions.DEFAULT.withParentSpan(span);

    assertEquals(Optional.of(span), result.parentSpan());
    assertEquals(Optional.empty(), result.timeout());
    assertEquals(Optional.empty(), result.retryStrategy());
    assertEquals(null, result.clientContext());
  }

  /**
   * A new method on CoreCommonOptions (even a default one) must be forwarded by withParentSpan,
   * or the value it returns is silently lost. That's how the client context went missing.
   */
  @Test
  void withParentSpanOverridesEveryMethod() throws Exception {
    Class<?> wrapperClass = CoreCommonOptions.DEFAULT.withParentSpan(null).getClass();

    for (Method method : CoreCommonOptions.class.getMethods()) {
      if (Modifier.isStatic(method.getModifiers()) || method.getName().equals("withParentSpan")) {
        continue;
      }
      Method impl = wrapperClass.getMethod(method.getName(), method.getParameterTypes());
      if (impl.getDeclaringClass() != wrapperClass) {
        fail("withParentSpan() doesn't forward CoreCommonOptions." + method.getName() + "()");
      }
    }
  }

  private static CoreCommonOptions allOptionsSet(RequestSpan parentSpan) {
    Map<String, Object> clientContext = mapOf("user", "context");
    return new CoreCommonOptions() {
      @Override
      public Optional<Duration> timeout() {
        return Optional.of(Duration.ofSeconds(7));
      }

      @Override
      public Optional<RetryStrategy> retryStrategy() {
        return Optional.of(BestEffortRetryStrategy.INSTANCE);
      }

      @Override
      public Optional<RequestSpan> parentSpan() {
        return Optional.of(parentSpan);
      }

      @Override
      public Map<String, Object> clientContext() {
        return clientContext;
      }
    };
  }
}
