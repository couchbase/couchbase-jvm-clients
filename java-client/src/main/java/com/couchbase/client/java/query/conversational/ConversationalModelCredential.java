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

import static com.couchbase.client.core.util.Validators.notNullOrEmpty;
import static java.util.Objects.requireNonNull;

/**
 * The credential the query service uses to authenticate with the model provider.
 * <p>
 * This is separate from Couchbase authentication, and is not accepted in {@code ClusterOptions}.
 * <p>
 * A {@link #capella} credential routes model requests through Capella. Any other credential, or no credential,
 * sends model requests directly from the query service to the configured provider.
 */
@Stability.Volatile
public final class ConversationalModelCredential {
  private final CoreModelCredential internal;

  private ConversationalModelCredential(CoreModelCredential internal) {
    this.internal = requireNonNull(internal);
  }

  /**
   * Authenticates via Capella.
   * <p>
   * With this credential, only {@link ConversationalModelOptions#provider} and {@link ConversationalModelOptions#name} are supported.
   * Setting any other model option causes the operation to fail with {@code InvalidArgumentException}.
   *
   * @param email a Capella account email.
   * @param password the Capella account password.
   * @param organizationId the Capella organization ID.
   */
  public static ConversationalModelCredential capella(
    String email,
    String password,
    String organizationId
  ) {
    notNullOrEmpty(email, "Email");
    notNullOrEmpty(password, "Password");
    notNullOrEmpty(organizationId, "Organization ID");
    return new ConversationalModelCredential(new CoreModelCredential.Capella(email, password, organizationId));
  }

  /**
   * Uses a credential previously stored in the query service's credential store.
   *
   * @param credentialName the name of the stored credential.
   */
  public static ConversationalModelCredential credentialStore(String credentialName) {
    notNullOrEmpty(credentialName, "Credential name");
    return new ConversationalModelCredential(new CoreModelCredential.CredentialStore(credentialName));
  }

  /**
   * Uses an API key for the model provider.
   *
   * @param key the API key.
   */
  public static ConversationalModelCredential apiKey(String key) {
    notNullOrEmpty(key, "API key");
    return new ConversationalModelCredential(new CoreModelCredential.ApiKey(key));
  }

  @Stability.Internal
  public CoreModelCredential toCore() {
    return internal;
  }

  @Override
  public String toString() {
    // The core credentials redact their secrets.
    return internal.toString();
  }
}
