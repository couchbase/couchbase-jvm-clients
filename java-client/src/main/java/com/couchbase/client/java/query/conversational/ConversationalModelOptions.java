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
import com.couchbase.client.core.api.query.CoreModelOptions;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.query.QueryOptionsUtil;
import org.jspecify.annotations.Nullable;

import java.util.LinkedHashMap;
import java.util.Map;

import static com.couchbase.client.core.util.Validators.notNullOrEmpty;

/**
 * Configures the model the query service uses for natural-language processing.
 * <p>
 * Unset options are not sent, so the query service uses its own defaults for them.
 * <p>
 * The SDK takes a snapshot of these options when they are used. In particular, a {@link ConversationalQueryChat} keeps the model options
 * it was created with, and later changes to this object do not affect it.
 * <p>
 * With a {@link ConversationalModelCredential#capella} credential, only {@link #provider} and {@link #name} are supported.
 * Setting any other option causes the operation to fail with {@code InvalidArgumentException}.
 */
@Stability.Volatile
public class ConversationalModelOptions {
  private @Nullable String provider;
  private @Nullable String name;
  private @Nullable String endpoint;
  private @Nullable Integer outputTokenLimit;
  private @Nullable Boolean moderation;
  private @Nullable Map<String, Object> raw;

  /**
   * The options should only be instantiated through the {@link #modelOptions()} static method.
   */
  protected ConversationalModelOptions() {
  }

  /**
   * Creates new {@link ConversationalModelOptions} with nothing set.
   */
  public static ConversationalModelOptions modelOptions() {
    return new ConversationalModelOptions();
  }

  /**
   * Sets the model provider. The SDK sends this as supplied, without validating it.
   *
   * @return the same {@link ConversationalModelOptions} for chaining purposes.
   */
  public ConversationalModelOptions provider(@Nullable String provider) {
    this.provider = provider;
    return this;
  }

  /**
   * Sets the model name. The SDK sends this as supplied, without validating it.
   *
   * @return the same {@link ConversationalModelOptions} for chaining purposes.
   */
  public ConversationalModelOptions name(@Nullable String name) {
    this.name = name;
    return this;
  }

  /**
   * Sets a provider-specific endpoint URL. An explicit endpoint can be used without a model credential.
   * <p>
   * Not supported with a {@link ConversationalModelCredential#capella} credential.
   *
   * @return the same {@link ConversationalModelOptions} for chaining purposes.
   */
  public ConversationalModelOptions endpoint(@Nullable String endpoint) {
    this.endpoint = endpoint;
    return this;
  }

  /**
   * Sets the maximum number of tokens the model may output.
   * <p>
   * Not supported with a {@link ConversationalModelCredential#capella} credential.
   *
   * @return the same {@link ConversationalModelOptions} for chaining purposes.
   */
  public ConversationalModelOptions outputTokenLimit(int outputTokenLimit) {
    this.outputTokenLimit = outputTokenLimit;
    return this;
  }

  /**
   * Sets whether the provider's moderation is enabled.
   * <p>
   * Not supported with a {@link ConversationalModelCredential#capella} credential.
   *
   * @return the same {@link ConversationalModelOptions} for chaining purposes.
   */
  public ConversationalModelOptions moderation(boolean moderation) {
    this.moderation = moderation;
    return this;
  }

  /**
   * Adds a custom entry to the model configuration, for advanced usage and forward-compatibility.
   * <p>
   * If an entry has the same name as a typed option that is set, the typed option takes precedence.
   * <p>
   * Credentials must be supplied with {@link ConversationalModelCredential}. A {@code cred_id} or {@code api_key} entry causes the
   * operation to fail with {@code InvalidArgumentException}.
   * <p>
   * Not supported with a {@link ConversationalModelCredential#capella} credential.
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
   * @param key the name of the entry.
   * @param value the value of the entry.
   * @return the same {@link ConversationalModelOptions} for chaining purposes.
   */
  public ConversationalModelOptions raw(String key, Object value) {
    notNullOrEmpty(key, "Key");
    if (raw == null) {
      raw = new LinkedHashMap<>();
    }
    raw.put(key, value);
    return this;
  }

  /**
   * Returns a snapshot of these options.
   */
  @Stability.Internal
  public CoreModelOptions toCore() {
    return new CoreModelOptions(
      provider,
      name,
      endpoint,
      outputTokenLimit,
      moderation,
      raw == null ? null : QueryOptionsUtil.convert(raw)
    );
  }

  @Override
  public String toString() {
    // The raw entries are redacted, as they may contain secrets.
    return "ConversationalModelOptions{" +
      "provider=" + provider +
      ", name=" + name +
      ", endpoint=" + endpoint +
      ", outputTokenLimit=" + outputTokenLimit +
      ", moderation=" + moderation +
      ", raw=" + (raw == null ? "null" : "<redacted>") +
      '}';
  }
}
