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

import com.couchbase.client.core.deps.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.PasswordAuthenticator;
import com.couchbase.client.core.env.SecurityConfig;
import com.couchbase.client.core.util.ConnectionString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;

import static com.couchbase.client.core.env.OwnedOrExternal.external;
import static com.couchbase.client.core.env.OwnedOrExternal.owned;
import static com.couchbase.client.test.Util.waitUntilCondition;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CoreProtostellarShutdownTest {
  private static final Duration TIMEOUT = Duration.ofMinutes(1);

  private final CoreEnvironment env = CoreEnvironment.builder()
    .securityConfig(SecurityConfig.enableTls(true).trustManagerFactory(InsecureTrustManagerFactory.INSTANCE))
    .build();

  @AfterEach
  void shutDownEnvironment() {
    if (!isEnvironmentShutDown()) {
      env.shutdown();
    }
  }

  @Test
  void shutsDownOwnedEnvironment() {
    core(true, Mono.empty()).shutdown(TIMEOUT).block();
    assertTrue(isEnvironmentShutDown());
  }

  @Test
  void doesNotShutDownExternalEnvironment() {
    core(false, Mono.empty()).shutdown(TIMEOUT).block();
    assertFalse(isEnvironmentShutDown());
  }

  @Test
  void shutsDownOwnedEnvironmentAfterCoreFailure() {
    RuntimeException failure = new RuntimeException("oops");
    Mono<Void> shutdown = core(true, Mono.error(failure)).shutdown(TIMEOUT);
    assertSame(failure, shutdown.materialize().block().getThrowable());
    assertTrue(isEnvironmentShutDown());
  }

  @Test
  void ownedEnvironmentWaitsForCoreEvenIfCancelled() {
    Sinks.Empty<Void> coreShutdown = Sinks.empty();
    core(true, coreShutdown.asMono()).shutdown(TIMEOUT).subscribe().dispose();
    assertFalse(isEnvironmentShutDown());

    coreShutdown.tryEmitEmpty().orThrow();
    waitUntilCondition(this::isEnvironmentShutDown);
  }

  private boolean isEnvironmentShutDown() {
    return env.scheduler().isDisposed();
  }

  private CoreProtostellar core(
    boolean ownsEnvironment,
    Mono<Void> afterCoreShutdown
  ) {
    return new CoreProtostellar(
      ownsEnvironment ? owned(env) : external(env),
      PasswordAuthenticator.create("user", "password"),
      ConnectionString.create("couchbase2://127.0.0.1")
    ) {
      @Override
      Mono<Void> shutdownCore(Duration timeout) {
        return super.shutdownCore(timeout).then(afterCoreShutdown);
      }
    };
  }
}
