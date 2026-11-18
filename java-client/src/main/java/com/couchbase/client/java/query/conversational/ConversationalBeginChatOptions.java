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
import com.couchbase.client.core.api.query.CoreBeginChatOptions;
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CoreModelOptions;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.java.CommonOptions;
import org.jspecify.annotations.Nullable;

import java.time.Duration;

import static com.couchbase.client.core.util.Validators.notNull;

/**
 * Options for {@link ConversationalQuery#beginChat}.
 */
@Stability.Volatile
public class ConversationalBeginChatOptions extends CommonOptions<ConversationalBeginChatOptions> {
  private @Nullable ConversationalModelOptions model;
  private @Nullable ConversationalModelCredential credential;
  private @Nullable Duration inactivityTimeout;
  private @Nullable Boolean useKnowledge;

  /**
   * The options should only be instantiated through the {@link #beginChatOptions()} static method.
   */
  protected ConversationalBeginChatOptions() {
  }

  /**
   * Creates new {@link ConversationalBeginChatOptions} with all default params set.
   */
  public static ConversationalBeginChatOptions beginChatOptions() {
    return new ConversationalBeginChatOptions();
  }

  /**
   * Sets the model configuration the returned {@link ConversationalQueryChat} uses for all its operations.
   * <p>
   * The SDK takes a snapshot of the model options when the chat begins. The model configuration is not sent with the
   * request that begins the chat, and is not stored in the {@link ConversationalQueryChatHandle}.
   *
   * @return the same {@link ConversationalBeginChatOptions} for chaining purposes.
   */
  public ConversationalBeginChatOptions model(ConversationalModelOptions model) {
    notNull(model, "ConversationalModelOptions");
    this.model = model;
    return this;
  }

  /**
   * Sets the model credential the returned {@link ConversationalQueryChat} uses for all its operations.
   * <p>
   * The credential is not sent with the request that begins the chat, and is not stored in the {@link ConversationalQueryChatHandle}.
   *
   * @return the same {@link ConversationalBeginChatOptions} for chaining purposes.
   */
  public ConversationalBeginChatOptions credential(ConversationalModelCredential credential) {
    notNull(credential, "ConversationalModelCredential");
    this.credential = credential;
    return this;
  }

  /**
   * Sets how long the chat may be inactive before the query service expires it.
   * <p>
   * The query service accepts whole seconds; the SDK rounds up any fraction of a second.
   * If not set, the server default applies.
   * <p>
   * The query service's default and minimum are currently one hour.
   * The SDK does not check the minimum; the query service rejects a smaller value, and the SDK then throws
   * {@link InvalidArgumentException}.
   *
   * @return the same {@link ConversationalBeginChatOptions} for chaining purposes.
   * @throws InvalidArgumentException if the timeout is not positive.
   */
  public ConversationalBeginChatOptions inactivityTimeout(Duration inactivityTimeout) {
    notNull(inactivityTimeout, "Inactivity timeout");
    if (inactivityTimeout.isNegative() || inactivityTimeout.isZero()) {
      throw InvalidArgumentException.fromMessage("Inactivity timeout must be positive, but got " + inactivityTimeout);
    }
    this.inactivityTimeout = inactivityTimeout;
    return this;
  }

  /**
   * Controls whether the query service uses the Knowledge entries configured in it, for the whole chat.
   * If not set, the query service's default applies, which is currently false.
   * <p>
   * Knowledge entries are managed with ordinary query statements.
   * Their content may be sent to the model provider, so do not store secrets in them.
   *
   * @return the same {@link ConversationalBeginChatOptions} for chaining purposes.
   */
  public ConversationalBeginChatOptions useKnowledge(boolean useKnowledge) {
    this.useKnowledge = useKnowledge;
    return this;
  }

  @Stability.Internal
  public Built build() {
    return new Built();
  }

  @Stability.Internal
  public class Built extends BuiltCommonOptions implements CoreBeginChatOptions {
    private final CoreCommonOptions common = CoreCommonOptions.ofOptional(timeout(), retryStrategy(), parentSpan());
    private final @Nullable CoreModelOptions coreModel = model == null ? null : model.toCore();
    private final @Nullable CoreModelCredential coreCredential = credential == null ? null : credential.toCore();

    Built() {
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
    public @Nullable Duration inactivityTimeout() {
      return inactivityTimeout;
    }

    @Override
    public @Nullable Boolean useKnowledge() {
      return useKnowledge;
    }

    @Override
    public CoreCommonOptions commonOptions() {
      return common;
    }
  }
}
