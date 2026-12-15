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

package com.couchbase.client.core.io.netty.kv;

import com.couchbase.client.core.deps.io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.SortedMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ConnectTimingsTest {

  private static class CompletedStep {
  }

  private static class AbandonedStep {
  }

  @Test
  void toMapSkipsIncompleteTimings() {
    EmbeddedChannel channel = new EmbeddedChannel();
    try {
      ConnectTimings.record(channel, CompletedStep.class);
      ConnectTimings.start(channel, AbandonedStep.class);

      SortedMap<String, Duration> timings = ConnectTimings.toMap(channel);

      assertEquals(1, timings.size());
      assertEquals("CompletedStep", timings.firstKey());
    } finally {
      channel.finishAndReleaseAll();
    }
  }
}
