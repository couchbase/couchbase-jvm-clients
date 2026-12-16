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

package com.couchbase.client.core.endpoint;

import com.couchbase.client.core.deps.io.netty.channel.ConnectTimeoutException;
import com.couchbase.client.core.deps.io.netty.handler.codec.DecoderException;
import com.couchbase.client.core.error.AuthenticationFailureException;
import com.couchbase.client.core.error.BucketNotFoundException;
import com.couchbase.client.core.error.context.ErrorContext;
import com.couchbase.client.core.msg.ResponseStatus;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLHandshakeException;
import java.net.ConnectException;
import java.util.concurrent.TimeoutException;

import static com.couchbase.client.core.endpoint.ConnectionFailure.categorize;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ConnectionFailureTest {
  @Test
  void timeouts() {
    // Netty's ConnectTimeoutException extends ConnectException, so must not be counted as refused.
    assertEquals(ConnectionFailure.CONNECT_TIMEOUT, categorize(new ConnectTimeoutException()));
    assertEquals(ConnectionFailure.CONNECT_TIMEOUT, categorize(new TimeoutException()));
  }

  @Test
  void refused() {
    assertEquals(ConnectionFailure.CONNECTION_REFUSED, categorize(new ConnectException("Connection refused")));
  }

  @Test
  void tlsFailureWrappedByNetty() {
    assertEquals(ConnectionFailure.TLS_FAILURE, categorize(new DecoderException(new SSLHandshakeException("bad cert"))));
  }

  @Test
  void authenticationVersusBucketNoAccess() {
    assertEquals(ConnectionFailure.AUTHENTICATION_FAILURE, categorize(new AuthenticationFailureException("x", null, null)));
    assertEquals(ConnectionFailure.AUTHENTICATION_FAILURE,
      categorize(new AuthenticationFailureException("x", errorContext(ResponseStatus.UNKNOWN), null)));
    assertEquals(ConnectionFailure.BUCKET_NOT_ACCESSIBLE,
      categorize(new AuthenticationFailureException("x", errorContext(ResponseStatus.NO_ACCESS), null)));
  }

  @Test
  void bucketNotOnNode() {
    assertEquals(ConnectionFailure.BUCKET_NOT_ON_NODE, categorize(BucketNotFoundException.forBucket("b")));
  }

  @Test
  void other() {
    assertEquals(ConnectionFailure.OTHER, categorize(null));
    assertEquals(ConnectionFailure.OTHER, categorize(new IllegalStateException()));
  }

  @Test
  void stopsAtMaxCauseDepth() {
    Throwable t = new ConnectException();
    for (int i = 0; i < 10; i++) {
      t = new RuntimeException(t);
    }
    assertEquals(ConnectionFailure.OTHER, categorize(t));
    assertEquals(ConnectionFailure.CONNECTION_REFUSED, categorize(t.getCause()));
  }

  private static ErrorContext errorContext(ResponseStatus status) {
    return new ErrorContext(status) {
    };
  }
}
