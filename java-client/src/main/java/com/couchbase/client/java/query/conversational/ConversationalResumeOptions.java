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
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.java.CommonOptions;

/**
 * Options for {@link ConversationalQueryChat#resume}.
 */
@Stability.Volatile
public class ConversationalResumeOptions extends CommonOptions<ConversationalResumeOptions> {

  /**
   * The options should only be instantiated through the {@link #resumeOptions()} static method.
   */
  protected ConversationalResumeOptions() {
  }

  /**
   * Creates new {@link ConversationalResumeOptions} with all default params set.
   */
  public static ConversationalResumeOptions resumeOptions() {
    return new ConversationalResumeOptions();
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

    public CoreCommonOptions commonOptions() {
      return common;
    }
  }
}
