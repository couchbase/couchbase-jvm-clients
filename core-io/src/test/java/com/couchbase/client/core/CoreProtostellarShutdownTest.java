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

package com.couchbase.client.core;

import com.couchbase.client.core.env.CoreEnvironment;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static java.util.Collections.emptyList;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CoreProtostellarShutdownTest {
  private static final Duration TIMEOUT = Duration.ofMinutes(1);

  private final RuntimeException coreFailure = new RuntimeException("core");
  private final RuntimeException environmentFailure = new RuntimeException("environment");
  private final List<String> shutDown = new ArrayList<>();

  @Test
  void shutdownShutsDownCoreThenEnvironment() {
    shutdown(Mono.empty(), Mono.empty(), true).block();
    assertEquals(listOf("core", "environment"), shutDown);
  }

  @Test
  void shutdownDoesNotShutDownExternalEnvironment() {
    shutdown(Mono.empty(), Mono.empty(), false).block();
    assertEquals(listOf("core"), shutDown);
  }

  @Test
  void shutdownDoesNotShutDownExternalEnvironmentAfterCoreFailure() {
    assertShutdownFails(coreFailure, shutdown(Mono.error(coreFailure), Mono.empty(), false));
    assertEquals(listOf("core"), shutDown);
  }

  @Test
  void shutdownShutsDownEnvironmentAfterCoreFailure() {
    assertShutdownFails(coreFailure, shutdown(Mono.error(coreFailure), Mono.empty(), true));
    assertEquals(listOf("core", "environment"), shutDown);
  }

  @Test
  void shutdownReportsEnvironmentFailure() {
    assertShutdownFails(environmentFailure, shutdown(Mono.empty(), Mono.error(environmentFailure), true));
    assertEquals(listOf("core", "environment"), shutDown);
  }

  @Test
  void shutdownReportsBothFailures() {
    Throwable t = shutdown(Mono.error(coreFailure), Mono.error(environmentFailure), true)
      .materialize().block(TIMEOUT).getThrowable();
    assertEquals(listOf("core", "environment"), shutDown);
    assertEquals(listOf(coreFailure, environmentFailure), Exceptions.unwrapMultiple(t));
  }

  @Test
  void shutdownContinuesAfterCancellation() {
    Sinks.Empty<Void> coreShutdown = Sinks.empty();
    Disposable subscription = shutdown(coreShutdown.asMono(), Mono.empty(), true).subscribe();
    subscription.dispose();
    assertEquals(listOf("core"), shutDown);

    coreShutdown.tryEmitEmpty().orThrow();
    assertEquals(listOf("core", "environment"), shutDown);
  }

  @Test
  void shutdownDoesNothingUntilSubscribed() {
    shutdown(Mono.empty(), Mono.empty(), true);
    assertEquals(emptyList(), shutDown);
  }

  private static void assertShutdownFails(Throwable expected, Mono<Void> shutdown) {
    // Not block(), because it adds its own suppressed exception.
    assertSame(expected, shutdown.materialize().block(TIMEOUT).getThrowable());
  }

  private Mono<Void> shutdown(
    Mono<Void> coreShutdown,
    Mono<Void> environmentShutdown,
    boolean shutDownEnvironment
  ) {
    CoreEnvironment environment = mock(CoreEnvironment.class);
    when(environment.shutdownReactive(TIMEOUT))
      .thenReturn(environmentShutdown.doOnSubscribe(ignored -> shutDown.add("environment")));

    CoreProtostellar core = mock(CoreProtostellar.class, CALLS_REAL_METHODS);
    doReturn(environment).when(core).environment();
    doReturn(coreShutdown.doOnSubscribe(ignored -> shutDown.add("core"))).when(core).shutdownCore(TIMEOUT);

    return core.shutdown(TIMEOUT, shutDownEnvironment);
  }
}
