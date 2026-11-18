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

package com.couchbase.client.java.query.conversational;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.api.query.CoreConversationalQueryOutput;

import static java.util.Objects.requireNonNull;

/**
 * The kind of statement the query service generates from a prompt.
 */
@Stability.Volatile
public enum ConversationalOutput {
  /**
   * A SQL++ statement. This is the default.
   */
  SQLPP(CoreConversationalQueryOutput.SQLPP),

  /**
   * A SQL++ statement that uses Full-Text Search.
   */
  FTS_SQLPP(CoreConversationalQueryOutput.FTS_SQLPP),

  /**
   * A JavaScript user-defined function.
   * <p>
   * Creating the function requires a separate, ordinary query request.
   */
  JS_UDF(CoreConversationalQueryOutput.JS_UDF),
  ;

  private final CoreConversationalQueryOutput internal;

  ConversationalOutput(CoreConversationalQueryOutput internal) {
    this.internal = requireNonNull(internal);
  }

  CoreConversationalQueryOutput toCore() {
    return internal;
  }
}
