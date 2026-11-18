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
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CoreModelOptions;
import org.jspecify.annotations.Nullable;

import static com.couchbase.client.core.util.Validators.notNull;

/**
 * Options for {@link ConversationalQuery#attachChat}.
 * <p>
 * A {@link ConversationalQueryChatHandle} does not contain the chat's model configuration or credential.
 * Supply them here if the chat's later operations need them.
 */
@Stability.Volatile
public class ConversationalAttachChatOptions {
  private @Nullable ConversationalModelOptions model;
  private @Nullable ConversationalModelCredential credential;

  /**
   * The options should only be instantiated through the {@link #attachChatOptions()} static method.
   */
  protected ConversationalAttachChatOptions() {
  }

  /**
   * Creates new {@link ConversationalAttachChatOptions} with all default params set.
   */
  public static ConversationalAttachChatOptions attachChatOptions() {
    return new ConversationalAttachChatOptions();
  }

  /**
   * Sets the model configuration the returned {@link ConversationalQueryChat} uses for all its operations.
   * <p>
   * The SDK takes a snapshot of the model options when the chat is attached.
   *
   * @return the same {@link ConversationalAttachChatOptions} for chaining purposes.
   */
  public ConversationalAttachChatOptions model(ConversationalModelOptions model) {
    notNull(model, "ConversationalModelOptions");
    this.model = model;
    return this;
  }

  /**
   * Sets the model credential the returned {@link ConversationalQueryChat} uses for all its operations.
   *
   * @return the same {@link ConversationalAttachChatOptions} for chaining purposes.
   */
  public ConversationalAttachChatOptions credential(ConversationalModelCredential credential) {
    notNull(credential, "ConversationalModelCredential");
    this.credential = credential;
    return this;
  }

  @Stability.Internal
  public Built build() {
    return new Built();
  }

  @Stability.Internal
  public class Built {
    private final @Nullable CoreModelOptions coreModel = model == null ? null : model.toCore();
    private final @Nullable CoreModelCredential coreCredential = credential == null ? null : credential.toCore();

    Built() {
    }

    public @Nullable CoreModelOptions model() {
      return coreModel;
    }

    public @Nullable CoreModelCredential credential() {
      return coreCredential;
    }
  }
}
