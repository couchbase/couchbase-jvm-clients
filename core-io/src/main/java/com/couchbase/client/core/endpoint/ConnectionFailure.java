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

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.deps.io.netty.channel.ConnectTimeoutException;
import com.couchbase.client.core.error.AuthenticationFailureException;
import com.couchbase.client.core.error.BucketNotFoundException;
import com.couchbase.client.core.error.context.ErrorContext;
import com.couchbase.client.core.msg.ResponseStatus;
import org.jspecify.annotations.Nullable;

import javax.net.ssl.SSLException;
import java.net.ConnectException;
import java.util.List;
import java.util.concurrent.TimeoutException;

import static com.couchbase.client.core.util.CbCollections.listOf;

// Why a connection attempt failed.  toString gives the name shown in logs.
@Stability.Internal
public enum ConnectionFailure {
  CONNECT_TIMEOUT("ConnectTimeout"),
  CONNECTION_REFUSED("ConnectionRefused"),
  TLS_FAILURE("TlsFailure"),
  AUTHENTICATION_FAILURE("AuthenticationFailure"),
  // Select bucket NO_ACCESS: the bucket doesn't exist, or the user can't access it.
  BUCKET_NOT_ACCESSIBLE("BucketNotAccessible"),
  // Select bucket NOT_FOUND: the node doesn't host the bucket (yet).
  BUCKET_NOT_ON_NODE("BucketNotOnNode"),
  OTHER("Other");

  private static final List<ConnectionFailure> VALUES = listOf(values());
  private static final int MAX_CAUSE_DEPTH = 10;

  private final String logName;

  ConnectionFailure(String logName) {
    this.logName = logName;
  }

  static List<ConnectionFailure> all() {
    return VALUES;
  }

  @Override
  public String toString() {
    return logName;
  }

  // Walks the cause chain, as Netty wraps some failures (e.g. an SSLException in a DecoderException).
  // Must be given the raw failure: BaseEndpoint.annotateConnectException replaces Netty's ConnectTimeoutException,
  // which extends ConnectException, with a plain ConnectException.
  public static ConnectionFailure categorize(@Nullable Throwable err) {
    Throwable t = err;
    for (int depth = 0; t != null && depth < MAX_CAUSE_DEPTH; depth++, t = t.getCause()) {
      if (t instanceof SSLException) {
        return TLS_FAILURE;
      }
      if (t instanceof AuthenticationFailureException) {
        // SelectBucketHandler reports NO_ACCESS as an AuthenticationFailureException; only its status tells them apart.
        ErrorContext ctx = ((AuthenticationFailureException) t).context();
        return ctx != null && ctx.responseStatus() == ResponseStatus.NO_ACCESS ? BUCKET_NOT_ACCESSIBLE : AUTHENTICATION_FAILURE;
      }
      // SelectBucketHandler's NOT_FOUND.
      if (t instanceof BucketNotFoundException) {
        return BUCKET_NOT_ON_NODE;
      }
      // Netty's connect timeout, Reactor's timeout on the whole attempt, and the KV handshake handlers' own timeouts.
      if (t instanceof ConnectTimeoutException || t instanceof TimeoutException) {
        return CONNECT_TIMEOUT;
      }
      if (t instanceof ConnectException) {
        return CONNECTION_REFUSED;
      }
    }
    return OTHER;
  }
}
