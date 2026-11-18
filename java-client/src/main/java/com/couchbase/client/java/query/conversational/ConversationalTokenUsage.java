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
import com.couchbase.client.core.api.query.CoreTokenUsage;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Model token usage reported by the query service.
 */
@Stability.Volatile
public final class ConversationalTokenUsage {
  private final CoreTokenUsage internal;

  ConversationalTokenUsage(CoreTokenUsage internal) {
    this.internal = requireNonNull(internal);
  }

  /**
   * The number of tokens in the input sent to the model, if reported.
   */
  public Optional<Integer> promptTokens() {
    return Optional.ofNullable(internal.promptTokens());
  }

  /**
   * The number of tokens the model generated, if reported.
   */
  public Optional<Integer> completionTokens() {
    return Optional.ofNullable(internal.completionTokens());
  }

  /**
   * The total number of tokens, if reported.
   */
  public Optional<Integer> totalTokens() {
    return Optional.ofNullable(internal.totalTokens());
  }

  @Override
  public String toString() {
    return "ConversationalTokenUsage{" +
      "promptTokens=" + internal.promptTokens() +
      ", completionTokens=" + internal.completionTokens() +
      ", totalTokens=" + internal.totalTokens() +
      '}';
  }
}
