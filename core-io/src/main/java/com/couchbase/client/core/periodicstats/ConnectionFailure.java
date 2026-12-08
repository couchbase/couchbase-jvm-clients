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

package com.couchbase.client.core.periodicstats;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.deps.io.netty.channel.ConnectTimeoutException;
import com.couchbase.client.core.error.AuthenticationFailureException;
import com.couchbase.client.core.error.BucketNotFoundException;
import com.couchbase.client.core.error.context.ErrorContext;
import com.couchbase.client.core.msg.ResponseStatus;
import org.jspecify.annotations.Nullable;

import javax.net.ssl.SSLException;
import java.net.ConnectException;
import java.util.concurrent.TimeoutException;

// Why a connection attempt failed.  The names are the ones shown in the output.
@Stability.Internal
enum ConnectionFailure {
  ConnectTimeout,
  ConnectionRefused,
  TlsFailure,
  AuthenticationFailure,
  // Select bucket NO_ACCESS: the bucket doesn't exist, or the user can't access it.
  BucketNotAccessible,
  // Select bucket NOT_FOUND: the node doesn't host the bucket (yet).
  BucketNotOnNode,
  Other;

  private static final ConnectionFailure[] VALUES = values();
  private static final int MAX_CAUSE_DEPTH = 10;

  static ConnectionFailure[] all() {
    return VALUES;
  }

  // Walks the cause chain, as Netty wraps some failures (e.g. an SSLException in a DecoderException).
  // Must be given the raw failure: BaseEndpoint.annotateConnectException replaces Netty's ConnectTimeoutException,
  // which extends ConnectException, with a plain ConnectException.
  static ConnectionFailure categorize(@Nullable Throwable err) {
    Throwable t = err;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++, t = t.getCause()) {
      if (t instanceof SSLException) {
        return TlsFailure;
      }
      if (t instanceof AuthenticationFailureException) {
        // SelectBucketHandler reports NO_ACCESS as an AuthenticationFailureException; only its status tells them apart.
        ErrorContext ctx = ((AuthenticationFailureException) t).context();
        return ctx != null && ctx.responseStatus() == ResponseStatus.NO_ACCESS ? BucketNotAccessible : AuthenticationFailure;
      }
      // SelectBucketHandler's NOT_FOUND.
      if (t instanceof BucketNotFoundException) {
        return BucketNotOnNode;
      }
      // Netty's connect timeout, Reactor's timeout on the whole attempt, and the KV handshake handlers' own timeouts.
      if (t instanceof ConnectTimeoutException || t instanceof TimeoutException) {
        return ConnectTimeout;
      }
      if (t instanceof ConnectException) {
        return ConnectionRefused;
      }
    }
    return Other;
  }
}
