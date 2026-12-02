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
package com.couchbase.client.core.classic.kv;

import com.couchbase.client.core.CoreKeyspace;
import com.couchbase.client.core.api.kv.CoreAsyncResponse;
import com.couchbase.client.core.api.kv.CoreDurability;
import com.couchbase.client.core.api.kv.CoreExpiry;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.function.Function;

import static com.couchbase.client.core.util.MockUtil.mockCoreThatFailsRequests;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;


class ClassicCoreKvBinaryOpsTest {

  enum Op {
    APPEND(ops -> ops.appendAsync("id", new byte[]{1}, CoreCommonOptions.DEFAULT, 0, CoreDurability.NONE)),
    PREPEND(ops -> ops.prependAsync("id", new byte[]{1}, CoreCommonOptions.DEFAULT, 0, CoreDurability.NONE)),
    INCREMENT(ops -> ops.incrementAsync("id", CoreCommonOptions.DEFAULT, CoreExpiry.NONE, 1, Optional.empty(), CoreDurability.NONE)),
    DECREMENT(ops -> ops.decrementAsync("id", CoreCommonOptions.DEFAULT, CoreExpiry.NONE, 1, Optional.empty(), CoreDurability.NONE)),
    ;

    final Function<ClassicCoreKvBinaryOps, CoreAsyncResponse<?>> invoke;

    Op(Function<ClassicCoreKvBinaryOps, CoreAsyncResponse<?>> invoke) {
      this.invoke = invoke;
    }
  }

  @ParameterizedTest
  @EnumSource(Op.class)
  void failureEndsSpanWithError(Op op) {
    RequestSpan span = mock(RequestSpan.class);
    ClassicCoreKvBinaryOps ops = new ClassicCoreKvBinaryOps(
      mockCoreThatFailsRequests(span),
      new CoreKeyspace("bucket", "scope", "collection")
    );

    assertThrows(CompletionException.class, () -> op.invoke.apply(ops).toFuture().join());

    verify(span).status(RequestSpan.StatusCode.ERROR);
    verify(span).end();
  }
}
