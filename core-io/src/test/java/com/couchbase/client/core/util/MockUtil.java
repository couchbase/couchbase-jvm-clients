/*
 * Copyright (c) 2024 Couchbase, Inc.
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
package com.couchbase.client.core.util;

import com.couchbase.client.core.Core;
import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.CoreResources;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.RequestTracer;
import com.couchbase.client.core.cnc.apptelemetry.collector.AppTelemetryCollector;
import com.couchbase.client.core.cnc.metrics.AbstractMeter;
import com.couchbase.client.core.cnc.metrics.NoopMeter;
import com.couchbase.client.core.cnc.tracing.NoopRequestTracer;
import com.couchbase.client.core.cnc.tracing.TracingDecorator;
import com.couchbase.client.core.env.Authenticator;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.PasswordAuthenticator;
import com.couchbase.client.core.env.TimeoutConfig;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.retry.BestEffortRetryStrategy;
import org.mockito.stubbing.Answer;

import java.util.ArrayList;
import java.util.function.Function;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MockUtil {
  private MockUtil() {
  }

  /**
   * Returns a mock core with a mock {@link CoreEnvironment} and mock {@link CoreContext}.
   */
  public static Core mockCore() {
    return mockCore(mock(CoreEnvironment.class));
  }

  /**
   * Returns a mock core with the given {@link CoreEnvironment} and mock {@link CoreContext}.
   */
  public static Core mockCore(CoreEnvironment env) {
    return mockCore(env, NoopRequestTracer.INSTANCE);
  }

  /**
   * Returns a mock core that fails every request passed to {@link Core#send}
   * with a {@link CouchbaseException}.
   * <p>
   * The tracer returns the given span for every request, so tests can verify how it was ended.
   * The environment returns the default timeout config and retry strategy,
   * so request constructors work.
   * <p>
   * The request is failed synchronously, inside the call to {@code send}.
   */
  public static Core mockCoreThatFailsRequests(RequestSpan span) {
    CoreEnvironment env = mock(CoreEnvironment.class);
    when(env.timeoutConfig()).thenReturn(TimeoutConfig.create());
    when(env.retryStrategy()).thenReturn(BestEffortRetryStrategy.INSTANCE);

    RequestTracer tracer = mock(RequestTracer.class);
    when(tracer.requestSpan(any(), any())).thenReturn(span);

    Core core = mockCore(env, tracer);
    Answer<Void> fail = invocation -> {
      Request<?> request = invocation.getArgument(0);
      request.fail(new CouchbaseException("simulated failure"));
      return null;
    };
    doAnswer(fail).when(core).send(any(Request.class));
    doAnswer(fail).when(core).send(any(Request.class), anyBoolean());
    return core;
  }

  /**
   * Returns a mock core with the given {@link CoreEnvironment} and {@link RequestTracer},
   * and a mock {@link CoreContext}.
   */
  private static Core mockCore(
    CoreEnvironment env,
    RequestTracer tracer
  ) {
    return mockCore(
      env,
      tracer,
      core -> {
        CoreContext ctx = mock(CoreContext.class);
        Authenticator authenticator = PasswordAuthenticator.create("username", "password");
        CoreEnvironment env1 = core.environment();
        CoreResources resources = core.coreResources();

        when(ctx.core()).thenReturn(core);
        when(ctx.coreResources()).thenReturn(resources);
        when(ctx.id()).thenReturn(1L);
        when(ctx.environment()).thenReturn(env1);
        when(ctx.authenticator()).thenReturn(authenticator);
        return ctx;
      }
    );
  }

  /**
   * Returns a mock core with the given {@link CoreEnvironment} and a mock {@link CoreContext}
   * that uses the given username and password.
   */
  public static Core mockCore(
    CoreEnvironment env,
    String username,
    String password
  ) {
    Core core = mockCore(env);
    CoreContext ctx = core.context();
    when(ctx.authenticator()).thenReturn(PasswordAuthenticator.create(username, password));
    return core;
  }

  /**
   * Returns a mock core with the given {@link CoreEnvironment} and {@link RequestTracer},
   * and a {@link CoreContext} returned by the given factory function.
   */
  private static Core mockCore(
    CoreEnvironment env,
    RequestTracer tracer,
    Function<Core, CoreContext> coreContextFactory
  ) {
    TracingDecorator tracingDecorator = new TracingDecorator(new ArrayList<>());
    AbstractMeter meter = new AbstractMeter(NoopMeter.INSTANCE, new ArrayList<>());
    CoreResources coreResources = new CoreResources(tracer, tracingDecorator, meter);

    Core core = mock(Core.class);
    when(core.coreResources()).thenReturn(coreResources);
    when(core.appTelemetryCollector()).thenReturn(AppTelemetryCollector.NOOP);
    when(core.environment()).thenReturn(env);

    CoreContext ctx = coreContextFactory.apply(core);
    when(core.context()).thenReturn(ctx);

    return core;
  }

  /**
   * Returns a mock subclass of CoreContext linked to the given core.
   * For mocking EndpointContext, ServiceContext, etc.
   */
  public static <T extends CoreContext> T mockCoreContext(Core core, Class<T> contextClass) {
    T ctx = mock(contextClass);
    copyCoreContextProperties(core.context(), ctx);
    return ctx;
  }

  private static void copyCoreContextProperties(CoreContext source, CoreContext dest) {
    Core core = source.core();
    CoreResources resources = source.coreResources();
    long id = source.id();
    CoreEnvironment env = source.environment();
    Authenticator authenticator = source.authenticator();

    when(dest.core()).thenReturn(core);
    when(dest.coreResources()).thenReturn(resources);
    when(dest.id()).thenReturn(id);
    when(dest.environment()).thenReturn(env);
    when(dest.authenticator()).thenReturn(authenticator);
  }
}
