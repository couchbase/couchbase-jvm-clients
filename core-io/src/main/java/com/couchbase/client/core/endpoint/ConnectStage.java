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

// How far a connect attempt got.  toString gives the name shown in logs.
@Stability.Internal
public enum ConnectStage {
  TCP("tcp"),
  TLS("tls"),
  // Includes fetching the error map.
  HELLO("hello"),
  AUTH("auth"),
  SELECT_BUCKET("select_bucket");

  private final String logName;

  ConnectStage(String logName) {
    this.logName = logName;
  }

  @Override
  public String toString() {
    return logName;
  }
}
