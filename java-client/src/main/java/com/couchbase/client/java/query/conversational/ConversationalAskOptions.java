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
import com.couchbase.client.core.api.query.CoreAskOptions;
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
 * Options for {@link ConversationalQueryChat#ask}.
 * <p>
 * There are no model or credential options, as a chat uses the ones it was created with.
 */
@Stability.Volatile
public class ConversationalAskOptions extends CommonOptions<ConversationalAskOptions> {
  private @Nullable String hint;
  private @Nullable Boolean execute;
  private @Nullable ConversationalOutput output;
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
   * The options should only be instantiated through the {@link #askOptions()} static method.
   */
  protected ConversationalAskOptions() {
  }

  /**
   * Creates new {@link ConversationalAskOptions} with all default params set.
   */
  public static ConversationalAskOptions askOptions() {
    return new ConversationalAskOptions();
  }

  /**
   * Provides additional guidance to the model.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions hint(@Nullable String hint) {
    this.hint = hint;
    return this;
  }

  /**
   * Controls whether the query service may execute the generated statement. The server default is true.
   * <p>
   * Setting this to true does not guarantee execution. To find out whether the statement was executed, enable
   * {@link #metrics(boolean) metrics} and check {@link ConversationalMetaData#generatedStatementExecuted()}.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions execute(boolean execute) {
    this.execute = execute;
    return this;
  }

  /**
   * Sets the kind of statement to generate. The default is {@link ConversationalOutput#SQLPP}.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions output(ConversationalOutput output) {
    notNull(output, "ConversationalOutput");
    this.output = output;
    return this;
  }

  /**
   * Customizes the consistency guarantees for executing the generated statement.
   * <p>
   * This cannot be used together with {@link #consistentWith(MutationState)}; setting one clears the other.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions scanConsistency(QueryScanConsistency scanConsistency) {
    this.scanConsistency = ConversationalOptionsUtil.toCore(scanConsistency);
    consistentWith = null;
    return this;
  }

  /**
   * Sets the mutations that executing the generated statement should be consistent with.
   * <p>
   * This cannot be used together with {@link #scanConsistency(QueryScanConsistency)}; setting one clears the other.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions consistentWith(MutationState mutationState) {
    notNull(mutationState, "MutationState");
    this.consistentWith = mutationState;
    scanConsistency = null;
    return this;
  }

  /**
   * Sets how long the query service waits for the index to catch up to the requested scan consistency.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions scanWait(Duration wait) {
    notNull(wait, "Wait Duration");
    this.scanWait = wait;
    return this;
  }

  /**
   * Tells the query engine whether it may use replicas when executing the generated statement.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions useReplica(@Nullable Boolean useReplica) {
    this.useReplica = useReplica;
    return this;
  }

  /**
   * Supplies a custom client context ID for this request.
   * <p>
   * If none is supplied, the SDK generates one.
   *
   * @param clientContextId the client context ID; if null or empty, the SDK generates one.
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions clientContextId(@Nullable String clientContextId) {
    this.clientContextId = clientContextId == null || clientContextId.isEmpty() ? null : clientContextId;
    return this;
  }

  /**
   * Controls whether the query service returns metrics. The default is false.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions metrics(boolean metrics) {
    this.metrics = metrics;
    return this;
  }

  /**
   * Sets the profiling level for executing the generated statement.
   * <p>
   * This is an Enterprise Edition feature. On Community Edition the parameter will be accepted, but no profiling
   * information returned.
   *
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions profile(QueryProfile profile) {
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
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions raw(String key, Object value) {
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
   * @return the same {@link ConversationalAskOptions} for chaining purposes.
   */
  public ConversationalAskOptions serializer(JsonSerializer serializer) {
    notNull(serializer, "JsonSerializer");
    this.serializer = serializer;
    return this;
  }

  @Stability.Internal
  public Built build() {
    return new Built();
  }

  @Stability.Internal
  public class Built extends BuiltCommonOptions {
    private final CoreCommonOptions common = CoreCommonOptions.ofOptional(timeout(), retryStrategy(), parentSpan());
    private final @Nullable JsonNode coreRaw = raw == null ? null : QueryOptionsUtil.convert(raw);

    Built() {
    }

    public @Nullable JsonSerializer serializer() {
      return serializer;
    }

    /**
     * Combines these options with the chat's model and credential.
     */
    CoreAskOptions toCore(
      @Nullable CoreModelOptions chatModel,
      @Nullable CoreModelCredential chatCredential
    ) {
      Built built = this;
      return new CoreAskOptions() {
        @Override
        public @Nullable CoreModelOptions model() {
          return chatModel;
        }

        @Override
        public @Nullable CoreModelCredential credential() {
          return chatCredential;
        }

        @Override
        public @Nullable String hint() {
          return built.hint();
        }

        @Override
        public @Nullable Boolean execute() {
          return built.execute();
        }

        @Override
        public @Nullable CoreConversationalQueryOutput output() {
          return built.output();
        }

        @Override
        public @Nullable CoreQueryScanConsistency scanConsistency() {
          return built.scanConsistency();
        }

        @Override
        public @Nullable CoreMutationState consistentWith() {
          return built.consistentWith();
        }

        @Override
        public @Nullable Duration scanWait() {
          return built.scanWait();
        }

        @Override
        public @Nullable Boolean useReplica() {
          return built.useReplica();
        }

        @Override
        public @Nullable String clientContextId() {
          return built.clientContextId();
        }

        @Override
        public Boolean metrics() {
          return built.metrics();
        }

        @Override
        public @Nullable CoreQueryProfile profile() {
          return built.profile();
        }

        @Override
        public @Nullable JsonNode raw() {
          return built.raw();
        }

        @Override
        public CoreCommonOptions commonOptions() {
          return built.commonOptions();
        }
      };
    }

    public @Nullable String hint() {
      return hint;
    }

    public @Nullable Boolean execute() {
      return execute;
    }

    public @Nullable CoreConversationalQueryOutput output() {
      return output == null ? null : output.toCore();
    }

    public @Nullable CoreQueryScanConsistency scanConsistency() {
      return scanConsistency;
    }

    public @Nullable CoreMutationState consistentWith() {
      return consistentWith == null ? null : new CoreMutationState(consistentWith);
    }

    public @Nullable Duration scanWait() {
      return scanWait;
    }

    public @Nullable Boolean useReplica() {
      return useReplica;
    }

    public @Nullable String clientContextId() {
      return clientContextId;
    }

    public Boolean metrics() {
      return metrics;
    }

    public @Nullable CoreQueryProfile profile() {
      return profile;
    }

    public @Nullable JsonNode raw() {
      return coreRaw;
    }

    public CoreCommonOptions commonOptions() {
      return common;
    }
  }
}
