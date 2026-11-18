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
import com.couchbase.client.core.api.query.CoreConversationalQueryMetaData;
import com.couchbase.client.core.error.DecodingFailureException;
import com.couchbase.client.java.json.JacksonTransformers;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.query.QueryMetrics;
import com.couchbase.client.java.query.QueryProfile;
import com.couchbase.client.java.query.QueryStatus;
import com.couchbase.client.java.query.QueryWarning;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

/**
 * Information returned by the query service for a conversational query request, aside from any rows.
 */
@Stability.Volatile
public final class ConversationalMetaData {
  private final CoreConversationalQueryMetaData internal;

  @Stability.Internal
  public ConversationalMetaData(CoreConversationalQueryMetaData internal) {
    this.internal = requireNonNull(internal);
  }

  /**
   * The request identifier assigned by the query service.
   */
  public String requestId() {
    return internal.requestId();
  }

  /**
   * The client context ID sent with the request.
   */
  public String clientContextId() {
    return internal.clientContextId();
  }

  public QueryStatus status() {
    return QueryStatus.from(internal.status().name());
  }

  public List<QueryWarning> warnings() {
    return internal.warnings()
      .stream()
      .map(v -> new QueryWarning(v.inner()))
      .collect(toList());
  }

  /**
   * Metrics for the request, if they were enabled with the {@code metrics} option.
   */
  public Optional<QueryMetrics> metrics() {
    return internal.metrics().map(QueryMetrics::new);
  }

  /**
   * The profile of any executed statement, if one was requested with the {@code profile} option.
   *
   * @see QueryProfile
   */
  public Optional<JsonObject> profile() {
    return internal.profile().map(v -> {
      try {
        return JacksonTransformers.MAPPER.readValue(v, JsonObject.class);
      } catch (IOException ex) {
        throw new DecodingFailureException(ex);
      }
    });
  }

  /**
   * Model token usage for this request, if reported.
   */
  public Optional<ConversationalTokenUsage> requestTokens() {
    return Optional.ofNullable(internal.requestTokens()).map(ConversationalTokenUsage::new);
  }

  /**
   * Cumulative model token usage for the chat, if reported.
   */
  public Optional<ConversationalTokenUsage> chatTokens() {
    return Optional.ofNullable(internal.chatTokens()).map(ConversationalTokenUsage::new);
  }

  /**
   * Time spent on natural-language processing, if reported.
   * <p>
   * This is reported only if metrics were enabled with the {@code metrics} option.
   */
  public Optional<Duration> naturalLanguageProcessingTime() {
    return Optional.ofNullable(internal.naturalLanguageProcessingTime());
  }

  /**
   * Whether the query service executed the generated statement, if reported.
   * <p>
   * This is reported only if metrics were enabled with the {@code metrics} option.
   * Note that asking for execution does not guarantee it; use this to find out whether it happened.
   */
  public Optional<Boolean> generatedStatementExecuted() {
    return Optional.ofNullable(internal.generatedStatementExecuted());
  }

  @Override
  public String toString() {
    return "ConversationalMetaData{" +
      "requestId=" + requestId() +
      ", clientContextId=" + clientContextId() +
      ", status=" + status().name() +
      ", profile=" + internal.profile().map(bytes -> new String(bytes, UTF_8)) +
      ", metrics=" + metrics() +
      ", warnings=" + warnings() +
      ", requestTokens=" + requestTokens() +
      ", chatTokens=" + chatTokens() +
      ", naturalLanguageProcessingTime=" + naturalLanguageProcessingTime() +
      ", generatedStatementExecuted=" + generatedStatementExecuted() +
      '}';
  }
}
