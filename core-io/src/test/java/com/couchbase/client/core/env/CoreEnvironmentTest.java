/*
 * Copyright 2026 Couchbase, Inc.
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

package com.couchbase.client.core.env;

import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.cnc.Event;
import com.couchbase.client.core.deps.io.netty.channel.EventLoopGroup;
import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.msg.Response;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.couchbase.client.test.Util.waitUntilCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CoreEnvironmentTest {

  private static final Duration TIMEOUT = Duration.ofMinutes(1); // for things that should succeed, even on slow CI
  private static final Duration SHORT_TIMEOUT = Duration.ofMillis(100);

  @Test
  void shutdownIsIdempotent() {
    CoreEnvironment env = CoreEnvironment.create();

    env.shutdown(TIMEOUT);

    // Would throw if any of these timed out.
    env.shutdown(TIMEOUT);
    env.shutdownAsync(TIMEOUT).join();
    env.shutdownReactive(TIMEOUT).block();
    env.close();
  }

  @Test
  void shutdownReactiveDoesNothingUntilSubscribed() {
    CoreEnvironment env = CoreEnvironment.create();
    try {
      env.shutdownReactive(TIMEOUT);
      assertFalse(env.scheduler().isDisposed());
      assertTrue(isEventBusRunning(env));
    } finally {
      env.shutdown(TIMEOUT);
    }
  }

  @Test
  void shutdownContinuesAfterCallerTimesOut() throws Exception {
    CoreEnvironment env = CoreEnvironment.create();
    CountDownLatch release = block(task -> env.timer().schedule(task, Duration.ZERO));
    try {
      RuntimeException e = assertThrows(RuntimeException.class, () -> env.shutdown(SHORT_TIMEOUT));

      // Same types of exceptions as Reactor
      RuntimeException expected = assertThrows(RuntimeException.class, () -> Mono.never().timeout(SHORT_TIMEOUT).block());
      assertEquals(expected.getClass(), e.getClass());
      assertEquals(expected.getCause().getClass(), e.getCause().getClass());

      // The other ways to shut down fail the same way.
      waitUntilCondition(() -> isTimerStopping(env)); // so the message is predictable
      RuntimeException reactive = assertThrows(RuntimeException.class, () -> env.shutdownReactive(SHORT_TIMEOUT).block());
      assertEquals(TimeoutException.class, reactive.getCause().getClass());
      String message = reactive.getCause().getMessage();
      assertTrue(message.contains("Still waiting for the timer."), message);

      CompletionException async = assertThrows(CompletionException.class, () -> env.shutdownAsync(SHORT_TIMEOUT).join());
      assertEquals(TimeoutException.class, async.getCause().getClass());
      assertEquals(message, async.getCause().getMessage());
      assertFalse(env.scheduler().isDisposed());

      release.countDown();
      env.shutdown(TIMEOUT);
      assertTrue(env.scheduler().isDisposed());
    } finally {
      release.countDown();
    }
  }

  @Test
  void shutdownContinuesAfterCallerCancels() throws Exception {
    CoreEnvironment env = CoreEnvironment.create();
    CountDownLatch release = block(task -> env.timer().schedule(task, Duration.ZERO));
    try {
      CompletableFuture<Void> cancelled = env.shutdownAsync(TIMEOUT);
      CompletableFuture<Void> other = env.shutdownAsync(TIMEOUT);
      cancelled.cancel(true);

      release.countDown();
      other.join();
      assertTrue(env.scheduler().isDisposed());
    } finally {
      release.countDown();
    }
  }

  @Test
  void failedStepDoesNotPreventOthers() {
    CoreEnvironment env = CoreEnvironment.create();

    // Stopping the timer cancels the request.
    RuntimeException failure = new RuntimeException("oops");
    @SuppressWarnings("unchecked") Request<Response> request = mock(Request.class);
    when(request.timeout()).thenReturn(Duration.ofMinutes(1));
    doThrow(failure).when(request).cancel(any());
    env.timer().register(request);

    for (int i = 0; i < 2; i++) { // later callers get the same result
      RuntimeException e = assertThrows(RuntimeException.class, () -> env.shutdown(TIMEOUT));
      assertEquals(failure.getMessage(), e.getMessage());
      assertTrue(kvEventLoopGroup(env).isTerminated());
      assertTrue(env.scheduler().isDisposed());
    }
  }

  @Test
  void shutdownContinuesAfterCallerIsInterrupted() {
    CoreEnvironment env = CoreEnvironment.create();
    Thread.currentThread().interrupt();
    try {
      RuntimeException expected = assertThrows(RuntimeException.class, () -> Mono.never().block());
      Thread.currentThread().interrupt(); // in case block() cleared it

      RuntimeException e = assertThrows(RuntimeException.class, () -> env.shutdown(TIMEOUT));
      assertEquals(expected.getClass(), e.getClass());
      assertInstanceOf(InterruptedException.class, e.getCause());
    } finally {
      assertTrue(Thread.interrupted()); // also clears it
    }
    env.shutdown(TIMEOUT);
    assertTrue(env.scheduler().isDisposed());
  }

  @Test
  void waitsForEventBusBeforeStoppingScheduler() throws Exception {
    CoreEnvironment env = CoreEnvironment.create();
    CountDownLatch release = block(task -> {
      env.eventBus().subscribe(event -> task.run());
      env.eventBus().publish(new TestEvent());
    });
    checkShutdownWaitsFor(env, release, () -> {
      waitUntilCondition(() -> env.transactionsSchedulers().blockingExecutor().isShutdown());
      assertTrue(kvEventLoopGroup(env).isTerminated());
      assertTrue(isTimerStopping(env));
      assertFalse(env.scheduler().isDisposed()); // the event bus needs it
    });
  }

  @Test
  void waitsForTimerBeforeStoppingOthers() throws Exception {
    CoreEnvironment env = CoreEnvironment.create();
    CountDownLatch release = block(task -> env.timer().schedule(task, Duration.ZERO));
    checkShutdownWaitsFor(env, release, () -> {
      waitUntilCondition(() -> isTimerStopping(env));
      assertTrue(isEventBusRunning(env)); // so events published during the shutdown get logged
      assertFalse(kvEventLoopGroup(env).isShuttingDown());
    });
  }

  @Test
  void waitsForEventLoopBeforeStoppingScheduler() throws Exception {
    CoreEnvironment env = CoreEnvironment.create();
    CountDownLatch release = block(task -> kvEventLoopGroup(env).execute(task));
    checkShutdownWaitsFor(env, release, () -> {
      waitUntilCondition(() -> kvEventLoopGroup(env).isShuttingDown());
      assertTrue(isEventBusRunning(env)); // so events published during the shutdown get logged
      assertFalse(env.scheduler().isDisposed()); // request callbacks might need it
    });
  }

  @Test
  void deliversEventsPublishedDuringShutdown() throws Exception {
    CoreEnvironment env = CoreEnvironment.create();
    CountDownLatch received = new CountDownLatch(1);
    env.eventBus().subscribe(event -> {
      if (event instanceof TestEvent) {
        received.countDown();
      }
    });

    CountDownLatch release = block(task -> env.timer().schedule(() -> {
      task.run();
      env.eventBus().publish(new TestEvent());
    }, Duration.ZERO));
    try {
      CompletableFuture<Void> shutdown = env.shutdownAsync(TIMEOUT);
      waitUntilCondition(() -> isTimerStopping(env));
      release.countDown();
      shutdown.join();
      assertEquals(0, received.getCount());
    } finally {
      release.countDown();
    }
  }

  @Test
  void canShutDownFromExecutorThread() {
    CoreEnvironment env = CoreEnvironment.create();
    CompletableFuture.runAsync(() -> env.shutdown(TIMEOUT), env.executor()).join(); // would throw if it timed out
  }

  @Test
  void callerCanBlockAfterShutdown() {
    CoreEnvironment reactive = CoreEnvironment.create();
    reactive.shutdownReactive(TIMEOUT)
      .then(Mono.fromRunnable(CoreEnvironmentTest::checkCanBlock))
      .block();

    CoreEnvironment async = CoreEnvironment.create();
    async.shutdownAsync(TIMEOUT)
      .thenRun(CoreEnvironmentTest::checkCanBlock)
      .join();
  }

  private static void checkCanBlock() {
    assertFalse(Thread.currentThread().isInterrupted());
    assertFalse(Schedulers.isInNonBlockingThread());
  }

  private static void checkShutdownWaitsFor(CoreEnvironment env, CountDownLatch release, Runnable check) {
    try {
      CompletableFuture<Void> shutdown = env.shutdownAsync(TIMEOUT);
      check.run();
      assertFalse(shutdown.isDone());

      release.countDown();
      shutdown.join();
      assertTrue(env.scheduler().isDisposed());
      assertTrue(kvEventLoopGroup(env).isTerminated());
    } finally {
      release.countDown();
    }
  }

  private static EventLoopGroup kvEventLoopGroup(CoreEnvironment env) {
    return env.ioEnvironment().kvEventLoopGroup().get();
  }

  private static boolean isTimerStopping(CoreEnvironment env) {
    try {
      return env.timer().schedule(() -> {}, Duration.ofMinutes(1)) == null;
    } catch (IllegalStateException e) {
      return true; // stopped while scheduling
    }
  }

  private static boolean isEventBusRunning(CoreEnvironment env) {
    CountDownLatch received = new CountDownLatch(1);
    env.eventBus().subscribe(event -> received.countDown());
    env.eventBus().publish(new TestEvent());
    try {
      return received.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Passes the executor a task that blocks until the returned latch is released. Returns after the task starts.
   */
  private static CountDownLatch block(Executor executor) throws InterruptedException {
    CountDownLatch blocked = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    executor.execute(() -> {
      blocked.countDown();
      while (release.getCount() > 0) {
        try {
          release.await();
        } catch (InterruptedException ignored) {
          // Stopping the event bus interrupts its thread. Stay blocked.
        }
      }
    });
    assertTrue(blocked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
    return release;
  }

  private static class TestEvent extends AbstractEvent {
    TestEvent() {
      super(Event.Severity.DEBUG, Event.Category.CORE, Duration.ZERO, null);
    }

    @Override
    public String description() {
      return "test";
    }
  }
}
