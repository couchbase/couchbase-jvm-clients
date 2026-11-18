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
import com.couchbase.client.core.api.query.CorePauseOptions;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.java.CommonOptions;
import org.jspecify.annotations.Nullable;

/**
 * Options for {@link ConversationalQueryChat#pause}.
 */
@Stability.Volatile
public class ConversationalPauseOptions extends CommonOptions<ConversationalPauseOptions> {
  private @Nullable Boolean summarize;

  /**
   * The options should only be instantiated through the {@link #pauseOptions()} static method.
   */
  protected ConversationalPauseOptions() {
  }

  /**
   * Creates new {@link ConversationalPauseOptions} with all default params set.
   */
  public static ConversationalPauseOptions pauseOptions() {
    return new ConversationalPauseOptions();
  }

  /**
   * Controls whether the query service may use the model to summarize the conversation before saving it.
   * <p>
   * If true or not set, the query service may invoke the model, using the chat's model configuration and credential.
   * If false, the SDK does not send them.
   *
   * @return the same {@link ConversationalPauseOptions} for chaining purposes.
   */
  public ConversationalPauseOptions summarize(boolean summarize) {
    this.summarize = summarize;
    return this;
  }

  @Stability.Internal
  public Built build() {
    return new Built();
  }

  @Stability.Internal
  public class Built extends BuiltCommonOptions {
    private final CoreCommonOptions common = CoreCommonOptions.ofOptional(timeout(), retryStrategy(), parentSpan());

    Built() {
    }

    public @Nullable Boolean summarize() {
      return summarize;
    }

    public CoreCommonOptions commonOptions() {
      return common;
    }

    /**
     * Combines these options with the chat's model and credential.
     */
    CorePauseOptions toCore(
      @Nullable CoreModelOptions chatModel,
      @Nullable CoreModelCredential chatCredential
    ) {
      Built built = this;
      return new CorePauseOptions() {
        @Override
        public @Nullable CoreModelOptions model() {
          return chatModel;
        }

        @Override
        public @Nullable CoreModelCredential credential() {
          return chatCredential;
        }

        @Override
        public @Nullable Boolean summarize() {
          return built.summarize();
        }

        @Override
        public CoreCommonOptions commonOptions() {
          return built.commonOptions();
        }
      };
    }
  }
}
