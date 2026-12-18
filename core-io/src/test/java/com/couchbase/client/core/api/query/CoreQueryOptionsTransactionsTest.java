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

package com.couchbase.client.core.api.query;

import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.retry.BestEffortRetryStrategy;
import com.couchbase.client.core.retry.RetryStrategy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static com.couchbase.client.core.util.CbCollections.mapOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CoreQueryOptionsTransactionsTest {

  @Test
  void commonOptionsComeFromOriginalByDefault() {
    CoreCommonOptions userCommon = userCommonOptions(mock(RequestSpan.class));
    CoreQueryOptionsTransactions options = new CoreQueryOptionsTransactions(original(userCommon));

    assertSame(userCommon, options.commonOptions());
  }

  @Test
  void commonOptionsDefaultWithoutOriginal() {
    assertSame(CoreCommonOptions.DEFAULT, new CoreQueryOptionsTransactions().commonOptions());
  }

  @Test
  void parentSpanOverridesOnlyTheParentSpan() {
    RequestSpan userSpan = mock(RequestSpan.class);
    RequestSpan transactionSpan = mock(RequestSpan.class);
    CoreCommonOptions userCommon = userCommonOptions(userSpan);

    CoreQueryOptionsTransactions options = new CoreQueryOptionsTransactions(original(userCommon))
        .parentSpan(transactionSpan);

    CoreCommonOptions common = options.commonOptions();
    assertEquals(Optional.of(transactionSpan), common.parentSpan());
    assertEquals(userCommon.timeout(), common.timeout());
    assertEquals(userCommon.retryStrategy(), common.retryStrategy());
    assertSame(userCommon.clientContext(), common.clientContext());
  }

  @Test
  void parentSpanOverrideAppliesWithoutOriginal() {
    RequestSpan transactionSpan = mock(RequestSpan.class);

    CoreCommonOptions common = new CoreQueryOptionsTransactions()
        .parentSpan(transactionSpan)
        .commonOptions();

    assertEquals(Optional.of(transactionSpan), common.parentSpan());
    assertEquals(Optional.empty(), common.timeout());
  }

  @Test
  void parentSpanOverrideSurvivesWrapping() {
    RequestSpan transactionSpan = mock(RequestSpan.class);
    CoreQueryOptionsTransactions inner = new CoreQueryOptionsTransactions(original(userCommonOptions(mock(RequestSpan.class))))
        .parentSpan(transactionSpan);

    CoreQueryOptionsTransactions outer = new CoreQueryOptionsTransactions(inner);

    assertEquals(Optional.of(transactionSpan), outer.commonOptions().parentSpan());
  }

  private static CoreQueryOptions original(CoreCommonOptions common) {
    CoreQueryOptions original = mock(CoreQueryOptions.class);
    when(original.commonOptions()).thenReturn(common);
    return original;
  }

  private static CoreCommonOptions userCommonOptions(RequestSpan parentSpan) {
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
