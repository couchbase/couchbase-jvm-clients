/*
 * Copyright (c) 2018 Couchbase, Inc.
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

package com.couchbase.client.core.msg;

import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.apptelemetry.collector.AppTelemetryCounterType;
import com.couchbase.client.core.Timer;
import com.couchbase.client.core.error.AmbiguousTimeoutException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.error.RequestCanceledException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.error.context.CancellationErrorContext;
import com.couchbase.client.core.periodicstats.PeriodicStatsCollector;
import com.couchbase.client.core.retry.RetryStrategy;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Function;

/**
 * Base class for all {@link Request Requests}.
 *
 * @since 2.0.0
 */
public abstract class BaseRequest<R extends Response> implements Request<R> {

  /**
   * Generator for each request ID.
   */
  private static final AtomicLong REQUEST_ID = new AtomicLong();

  /**
   * Atomic updater for the {@link #state} field.
   */
  private static final AtomicReferenceFieldUpdater<BaseRequest, State> STATE_UPDATER =
    AtomicReferenceFieldUpdater.newUpdater(BaseRequest.class, State.class, "state");

  private static final AtomicIntegerFieldUpdater<BaseRequest> INFLIGHT_UPDATER =
    AtomicIntegerFieldUpdater.newUpdater(BaseRequest.class, "inflight");

  private static final int INFLIGHT_NOT_COUNTED = 0;
  private static final int INFLIGHT_COUNTED = 1;
  private static final int INFLIGHT_RELEASED = 2;

  /**
   * Holds the unique ID for this request.
   */
  private final long id;

  /**
   * Holds the timeout of this request.
   */
  private final Duration timeout;

  /**
   * Holds the absolute timeout deadline.
   */
  private final long absoluteTimeout;

  /**
   * Holds the request context, if set.
   */
  private final RequestContext ctx;

  /**
   * Holds the internal future used to complete the response.
   */
  private final CompletableFuture<R> response;

  /**
   * Holds the current retry strategy in use.
   */
  private final RetryStrategy retryStrategy;

  /**
   * If present, holds the tracing request span.
   */
  private final RequestSpan requestSpan;

  /**
   * Stores the time when the request got created.
   */
  private final long createdAt;

  /**
   * The {@link State} this {@link Request} is in at the moment.
   *
   * <p>Do not rename this field without updating the {@link #STATE_UPDATER}!</p>
   */
  private volatile State state = State.INCOMPLETE;

  /**
   * If cancelled, contains the reason why it got cancelled.
   */
  private volatile CancellationReason cancellationReason;

  /**
   * Holds the timer timeout registration.
   */
  private volatile Timer.Registration timeoutRegistration;

  // Whether this request is counted in the periodic stats in-flight count.  Each transition happens at most once, so
  // the request is counted at most once however many times it is sent (retries), and released exactly once if counted.
  // Do not rename this field without updating INFLIGHT_UPDATER.
  private volatile int inflight = INFLIGHT_NOT_COUNTED;

  public BaseRequest(final Duration timeout, final CoreContext ctx,
                     final RetryStrategy retryStrategy) {
    this(timeout, ctx, retryStrategy, null);
  }

  /**
   * Creates a basic request that has all the required properties to be
   * executed in general.
   *
   * @param timeout the timeout of the request.
   * @param ctx the context if provided.
   */
  public BaseRequest(final Duration timeout, final CoreContext ctx,
                     final RetryStrategy retryStrategy, final RequestSpan requestSpan) {
    if (timeout == null) {
      throw InvalidArgumentException.fromMessage("A Timeout must be provided");
    }
    if (ctx == null) {
      throw InvalidArgumentException.fromMessage("A CoreContext must be provided");
    }
    this.timeout = timeout;
    this.createdAt = System.nanoTime();
    this.absoluteTimeout = createdAt + timeout.toNanos();
    this.response = new CompletableFuture<>();
    this.id = REQUEST_ID.incrementAndGet();
    this.ctx = new RequestContext(ctx, this);
    this.retryStrategy = retryStrategy == null ? ctx.environment().retryStrategy() : retryStrategy;

    if (requestSpan != null) {
      requestSpan.requestContext(this.ctx);
    }

    this.requestSpan = requestSpan;
  }

  @Override
  public CompletableFuture<R> response() {
    return response;
  }

  // Called when the request is first sent into the Core.
  // Note this intentionally doesn't use `timer.outstandingForRetry()`, which can be shared between
  // multiple Clusters, and also holds a constant stream of background requests from e.g. HTTP
  // idle checks.
  @Stability.Internal
  public void markInflight() {
    PeriodicStatsCollector periodicStats = ctx.periodicStats();
    if (periodicStats == null || !periodicStats.perf.inflight || inflight != INFLIGHT_NOT_COUNTED || !INFLIGHT_UPDATER.compareAndSet(this, INFLIGHT_NOT_COUNTED, INFLIGHT_COUNTED)) {
      return;
    }
    periodicStats.inflightStarted();
    // It may have completed before it was counted, in which case the completion didn't release it.
    if (completed()) {
      releaseInflight();
    }
  }

  private void releaseInflight() {
    if (inflight == INFLIGHT_COUNTED && INFLIGHT_UPDATER.compareAndSet(this, INFLIGHT_COUNTED, INFLIGHT_RELEASED)) {
      PeriodicStatsCollector periodicStats = ctx.periodicStats();
      if (periodicStats != null) {
        periodicStats.inflightEnded();
      }
    }
  }

  // lean10: succeed() stays within MaxInlineSize (35 bytecodes), like base's, so it is always inlined.  At 88 bytes it
  // got its own C2 compile, which inlined response.complete()'s whole callback chain (~6 KB of code), and then every
  // hot caller refused it as "already compiled into a big method".  The stats work is in two small helpers either
  // side of response.complete(), which keep it out of their own standalone compiles.
  @Override
  public void succeed(R result) {
    if (STATE_UPDATER.compareAndSet(this, State.INCOMPLETE, State.SUCCEEDED)) {
      beforeSucceed();
      response.complete(result);
      afterSucceed();
    }
  }

  // Stats only: when the completion started, from beforeSucceed() to afterSucceed() on the same thread.  0 if no stats.
  private long completionStartNanos;

  private void beforeSucceed() {
    cancelTimeoutRegistration();
    releaseInflight();
    PeriodicStatsCollector periodicStats = ctx.periodicStats();
    if (periodicStats == null) {
      return;
    }
    // lean8: reuse the response arrival time if there is one (KV): the decode then counts as callback time.
    long start = ctx.takeResponseNanos();
    if (start == 0) {
      start = System.nanoTime();
    }
    ctx.requestCompleted(start);
    completionStartNanos = start;
  }

  private void afterSucceed() {
    long start = completionStartNanos;
    if (start != 0) {
      PeriodicStatsCollector periodicStats = ctx.periodicStats();
      if (periodicStats != null) {
        recordCompletion(periodicStats, start);
      }
    }
  }

  @Override
  public void fail(Throwable error) {
    if (STATE_UPDATER.compareAndSet(this, State.INCOMPLETE, State.FAILED)) {
      cancelTimeoutRegistration();
      releaseInflight();
      PeriodicStatsCollector periodicStats = ctx.periodicStats();
      if (periodicStats == null) {
        response.completeExceptionally(error);
        return;
      }
      long start = System.nanoTime();
      ctx.requestCompleted(start);
      response.completeExceptionally(error);
      recordCompletion(periodicStats, start);
    }
  }

  @Override
  public void cancel(final CancellationReason reason, Function<Throwable, Throwable> exceptionTranslator) {
    if (STATE_UPDATER.compareAndSet(this, State.INCOMPLETE, State.CANCELLED)) {
      cancelTimeoutRegistration();
      releaseInflight();

      cancellationReason = reason;
      final Throwable exception;
      final AppTelemetryCounterType appTelemetryCounterType;

      final String msg = this.getClass().getSimpleName() + ", Reason: " + reason;
      final CancellationErrorContext ctx = new CancellationErrorContext(context());
      if (reason == CancellationReason.TIMEOUT) {
        appTelemetryCounterType = AppTelemetryCounterType.TIMED_OUT;
        exception = idempotent() ? new UnambiguousTimeoutException(msg, ctx) : new AmbiguousTimeoutException(msg, ctx);
      } else {
        appTelemetryCounterType = AppTelemetryCounterType.CANCELLED;
        exception = new RequestCanceledException(msg, reason, ctx);
      }
      context().core().appTelemetryCollector().increment(this, appTelemetryCounterType);
      Throwable translated = exceptionTranslator.apply(exception);
      PeriodicStatsCollector periodicStats = context().periodicStats();
      if (periodicStats == null) {
        response.completeExceptionally(translated);
        return;
      }
      long start = System.nanoTime();
      context().requestCompleted(start);
      response.completeExceptionally(translated);
      recordCompletion(periodicStats, start);
    }
  }

  // Completing the response runs the callbacks attached to it, on this thread: the SDK's (e.g. logicallyComplete) and,
  // unless it hops threads, the application's.  Timing it shows application code holding up SDK threads.
  private void recordCompletion(PeriodicStatsCollector periodicStats, long start) {
    periodicStats.recordCompletion(this, periodicStats.perf.callbackTiming ? System.nanoTime() - start : -1);
  }

  private void cancelTimeoutRegistration() {
    if (timeoutRegistration != null) {
      timeoutRegistration.cancel();
    }
  }

  @Override
  public void timeoutRegistration(final Timer.Registration registration) {
    this.timeoutRegistration = registration;
  }

  @Override
  public boolean completed() {
    return state != State.INCOMPLETE;
  }

  @Override
  public boolean succeeded() {
    return state == State.SUCCEEDED;
  }

  @Override
  public boolean failed() {
    return state == State.FAILED;
  }

  @Override
  public boolean cancelled() {
    return state == State.CANCELLED;
  }

  @Override
  public CancellationReason cancellationReason() {
    return cancellationReason;
  }

  @Override
  public RequestContext context() {
    return ctx;
  }

  @Override
  public Duration timeout() {
    return timeout;
  }

  @Override
  public boolean timeoutElapsed() {
    return (this.absoluteTimeout - System.nanoTime()) <= 0;
  }

  @Override
  public long absoluteTimeout() {
    return absoluteTimeout;
  }

  @Override
  public long id() {
    return id;
  }

  @Override
  public RetryStrategy retryStrategy() {
    return retryStrategy;
  }

  @Override
  public Map<String, Object> serviceContext() {
    return null;
  }

  @Override
  public long createdAt() {
    return createdAt;
  }

  @Override
  public RequestSpan requestSpan() {
    return requestSpan;
  }

  /**
   * Represents the states this {@link Request} can be in.
   *
   * <p>Right now it is only used to internally track different modes in one volatile
   * variable instead of many.</p>
   */
  private enum State {

    /**
     * This {@link Request} is not complete yet.
     */
    INCOMPLETE,

    /**
     * This request has been completed successfully.
     */
    SUCCEEDED,

    /**
     * This request has been completed with failure.
     */
    FAILED,

    /**
     * This request has been cancelled before it could be completed.
     */
    CANCELLED
  }

}
