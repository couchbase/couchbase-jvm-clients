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
import com.couchbase.client.core.api.query.CoreConversationalQueryOptions;
import com.couchbase.client.core.api.query.CoreConversationalQueryOutput;
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CoreModelOptions;
import com.couchbase.client.core.api.query.CoreQueryProfile;
import com.couchbase.client.core.api.query.CoreQueryScanConsistency;
import com.couchbase.client.core.api.shared.CoreMutationState;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.java.CommonOptions;
import com.couchbase.client.java.codec.JsonSerializer;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.kv.MutationState;
import com.couchbase.client.java.query.QueryOptionsUtil;
import com.couchbase.client.java.query.QueryProfile;
import com.couchbase.client.java.query.QueryScanConsistency;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static com.couchbase.client.core.util.Validators.notNull;
import static com.couchbase.client.core.util.Validators.notNullOrEmpty;

/**
 * Options for a one-shot {@link ConversationalQuery#query conversational query}.
 */
@Stability.Volatile
public class ConversationalQueryOptions extends CommonOptions<ConversationalQueryOptions> {
  private @Nullable ConversationalModelOptions model;
  private @Nullable ConversationalModelCredential credential;
  private @Nullable String hint;
  private @Nullable Boolean execute;
  private @Nullable ConversationalOutput output;
  private @Nullable Boolean useKnowledge;
  private @Nullable CoreQueryScanConsistency scanConsistency;
  private @Nullable MutationState consistentWith;
  private @Nullable Duration scanWait;
  private @Nullable Boolean useReplica;
  private @Nullable String clientContextId;
  private boolean metrics;
  private @Nullable CoreQueryProfile profile;
  private @Nullable Map<String, Object> raw;
  private @Nullable JsonSerializer serializer;

  /**
   * The options should only be instantiated through the {@link #conversationalQueryOptions()} static method.
   */
  protected ConversationalQueryOptions() {
  }

  /**
   * Creates new {@link ConversationalQueryOptions} with all default params set.
   */
  public static ConversationalQueryOptions conversationalQueryOptions() {
    return new ConversationalQueryOptions();
  }

  /**
   * Sets the model configuration for this request.
   * <p>
   * The SDK takes a snapshot of the model options when the request is sent.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions model(ConversationalModelOptions model) {
    notNull(model, "ConversationalModelOptions");
    this.model = model;
    return this;
  }

  /**
   * Sets the credential the query service uses to authenticate with the model provider for this request.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions credential(ConversationalModelCredential credential) {
    notNull(credential, "ConversationalModelCredential");
    this.credential = credential;
    return this;
  }

  /**
   * Provides additional guidance to the model.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions hint(@Nullable String hint) {
    this.hint = hint;
    return this;
  }

  /**
   * Controls whether the query service may execute the generated statement. The server default is true.
   * <p>
   * Setting this to true does not guarantee execution. To find out whether the statement was executed, enable
   * {@link #metrics(boolean) metrics} and check {@link ConversationalMetaData#generatedStatementExecuted()}.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions execute(boolean execute) {
    this.execute = execute;
    return this;
  }

  /**
   * Sets the kind of statement to generate. The default is {@link ConversationalOutput#SQLPP}.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions output(ConversationalOutput output) {
    notNull(output, "ConversationalOutput");
    this.output = output;
    return this;
  }

  /**
   * Controls whether the query service uses the Knowledge entries configured in it.
   * If not set, the query service's default applies, which is currently false.
   * <p>
   * Knowledge entries are managed with ordinary query statements.
   * Their content may be sent to the model provider, so do not store secrets in them.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions useKnowledge(boolean useKnowledge) {
    this.useKnowledge = useKnowledge;
    return this;
  }

  /**
   * Customizes the consistency guarantees for executing the generated statement.
   * <p>
   * This cannot be used together with {@link #consistentWith(MutationState)}; setting one clears the other.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions scanConsistency(QueryScanConsistency scanConsistency) {
    this.scanConsistency = ConversationalOptionsUtil.toCore(scanConsistency);
    consistentWith = null;
    return this;
  }

  /**
   * Sets the mutations that executing the generated statement should be consistent with.
   * <p>
   * This cannot be used together with {@link #scanConsistency(QueryScanConsistency)}; setting one clears the other.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions consistentWith(MutationState mutationState) {
    notNull(mutationState, "MutationState");
    this.consistentWith = mutationState;
    scanConsistency = null;
    return this;
  }

  /**
   * Sets how long the query service waits for the index to catch up to the requested scan consistency.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions scanWait(Duration wait) {
    notNull(wait, "Wait Duration");
    this.scanWait = wait;
    return this;
  }

  /**
   * Tells the query engine whether it may use replicas when executing the generated statement.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions useReplica(@Nullable Boolean useReplica) {
    this.useReplica = useReplica;
    return this;
  }

  /**
   * Supplies a custom client context ID for this request.
   * <p>
   * If none is supplied, the SDK generates one.
   *
   * @param clientContextId the client context ID; if null or empty, the SDK generates one.
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions clientContextId(@Nullable String clientContextId) {
    this.clientContextId = clientContextId == null || clientContextId.isEmpty() ? null : clientContextId;
    return this;
  }

  /**
   * Controls whether the query service returns metrics. The default is false.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions metrics(boolean metrics) {
    this.metrics = metrics;
    return this;
  }

  /**
   * Sets the profiling level for executing the generated statement.
   * <p>
   * This is an Enterprise Edition feature. On Community Edition the parameter will be accepted, but no profiling
   * information returned.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions profile(QueryProfile profile) {
    this.profile = ConversationalOptionsUtil.toCore(profile);
    return this;
  }

  /**
   * Adds a custom query request parameter, for advanced usage.
   * <p>
   * Note that the value will be passed through a JSON encoder, so do not provide already encoded JSON as the value.
   * The value must be one of the following types:
   * <ul>
   *   <li>String
   *   <li>Integer
   *   <li>Long
   *   <li>Double
   *   <li>Boolean
   *   <li>BigInteger
   *   <li>BigDecimal
   *   <li>{@link JsonObject}
   *   <li>{@link JsonArray}
   *   <li>Map (with String keys, and values from this list)
   *   <li>List (with element types from this list)
   * </ul>
   *
   * @param key the parameter name.
   * @param value the parameter value.
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions raw(String key, Object value) {
    notNullOrEmpty(key, "Key");
    if (raw == null) {
      raw = new HashMap<>();
    }
    raw.put(key, value);
    return this;
  }

  /**
   * Sets a custom {@link JsonSerializer} for decoding the result rows.
   * <p>
   * If none is set, the cluster environment's serializer is used.
   *
   * @return the same {@link ConversationalQueryOptions} for chaining purposes.
   */
  public ConversationalQueryOptions serializer(JsonSerializer serializer) {
    notNull(serializer, "JsonSerializer");
    this.serializer = serializer;
    return this;
  }

  @Stability.Internal
  public Built build() {
    return new Built();
  }

  @Stability.Internal
  public class Built extends BuiltCommonOptions implements CoreConversationalQueryOptions {
    private final CoreCommonOptions common = CoreCommonOptions.ofOptional(timeout(), retryStrategy(), parentSpan());
    private final @Nullable CoreModelOptions coreModel = model == null ? null : model.toCore();
    private final @Nullable CoreModelCredential coreCredential = credential == null ? null : credential.toCore();
    private final @Nullable JsonNode coreRaw = raw == null ? null : QueryOptionsUtil.convert(raw);

    Built() {
    }

    public @Nullable JsonSerializer serializer() {
      return serializer;
    }

    @Override
    public @Nullable CoreModelOptions model() {
      return coreModel;
    }

    @Override
    public @Nullable CoreModelCredential credential() {
      return coreCredential;
    }

    @Override
    public @Nullable String hint() {
      return hint;
    }

    @Override
    public @Nullable Boolean execute() {
      return execute;
    }

    @Override
    public @Nullable CoreConversationalQueryOutput output() {
      return output == null ? null : output.toCore();
    }

    @Override
    public @Nullable Boolean useKnowledge() {
      return useKnowledge;
    }

    @Override
    public @Nullable CoreQueryScanConsistency scanConsistency() {
      return scanConsistency;
    }

    @Override
    public @Nullable CoreMutationState consistentWith() {
      return consistentWith == null ? null : new CoreMutationState(consistentWith);
    }

    @Override
    public @Nullable Duration scanWait() {
      return scanWait;
    }

    @Override
    public @Nullable Boolean useReplica() {
      return useReplica;
    }

    @Override
    public @Nullable String clientContextId() {
      return clientContextId;
    }

    @Override
    public Boolean metrics() {
      return metrics;
    }

    @Override
    public @Nullable CoreQueryProfile profile() {
      return profile;
    }

    @Override
    public @Nullable JsonNode raw() {
      return coreRaw;
    }

    @Override
    public CoreCommonOptions commonOptions() {
      return common;
    }
  }
}
