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

import com.couchbase.client.core.Core;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.deps.io.netty.handler.codec.http.HttpMethod;
import com.couchbase.client.core.msg.RequestTarget;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletionException;

import static com.couchbase.client.core.endpoint.http.CoreHttpPath.path;
import static com.couchbase.client.core.util.MockUtil.mockCoreThatFailsRequests;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class CoreHttpRequestTest {

  @Test
  void failureEndsSpanWithError() {
    RequestSpan span = mock(RequestSpan.class);
    Core core = mockCoreThatFailsRequests(span);
    CoreHttpRequest request = CoreHttpRequest.builder(CoreCommonOptions.DEFAULT, core.context(), HttpMethod.GET, path("/foo"), RequestTarget.manager())
      .trace("test")
      .build();

    assertThrows(CompletionException.class, () -> request.exec(core).join());

    verify(span).status(RequestSpan.StatusCode.ERROR);
    verify(span).end();
  }
}
