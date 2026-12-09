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

package com.couchbase.client.core.kv;

import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.RequestTracer;
import com.couchbase.client.core.msg.RequestContext;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.stream.Collectors.toList;

/**
 * A tracer that remembers every span it creates, so tests can verify the span tree.
 */
class RecordingRequestTracer implements RequestTracer {

  private final List<RecordedSpan> spans = new CopyOnWriteArrayList<>();

  @Override
  public RequestSpan requestSpan(
    String name,
    @Nullable RequestSpan parent
  ) {
    RecordedSpan span = new RecordedSpan(name, parent);
    spans.add(span);
    return span;
  }

  List<RecordedSpan> spans() {
    return spans;
  }

  List<RecordedSpan> spansNamed(String name) {
    return spans.stream()
      .filter(span -> span.name.equals(name))
      .collect(toList());
  }

  @Override
  public Mono<Void> start() {
    return Mono.empty();
  }

  @Override
  public Mono<Void> stop(Duration timeout) {
    return Mono.empty();
  }

  static class RecordedSpan implements RequestSpan {
    final String name;
    final @Nullable RequestSpan parent;
    final Map<String, Object> attributes = new ConcurrentHashMap<>();
    volatile boolean ended;

    RecordedSpan(
      String name,
      @Nullable RequestSpan parent
    ) {
      this.name = name;
      this.parent = parent;
    }

    @Override
    public void attribute(String key, String value) {
      attributes.put(key, value);
    }

    @Override
    public void attribute(String key, boolean value) {
      attributes.put(key, value);
    }

    @Override
    public void attribute(String key, long value) {
      attributes.put(key, value);
    }

    @Override
    public void event(String name, Instant timestamp) {
    }

    @Override
    public void status(StatusCode status) {
    }

    @Override
    public void end() {
      ended = true;
    }

    @Override
    public void requestContext(RequestContext requestContext) {
    }

    @Override
    public String toString() {
      return name;
    }
  }
}
