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

package com.couchbase.client.kotlin.query.conversational

import com.couchbase.client.core.api.query.CoreConversationalQueryOutput
import com.couchbase.client.core.api.query.CoreModelCredential
import com.couchbase.client.core.error.InvalidArgumentException
import com.couchbase.client.kotlin.annotations.VolatileCouchbaseApi

/**
 * The kind of statement the query service generates from a prompt.
 */
@VolatileCouchbaseApi
public enum class ConversationalOutput(internal val core: CoreConversationalQueryOutput) {
    /**
     * A SQL++ statement. This is the server's default.
     */
    SQLPP(CoreConversationalQueryOutput.SQLPP),

    /**
     * A SQL++ statement that uses Full-Text Search.
     */
    FTS_SQLPP(CoreConversationalQueryOutput.FTS_SQLPP),

    /**
     * A JavaScript user-defined function.
     *
     * Creating the function requires a separate, ordinary query request.
     */
    JS_UDF(CoreConversationalQueryOutput.JS_UDF),
}

/**
 * Configuration for the model the query service uses to process prompts.
 *
 * A null property is not sent, so the query service uses its default.
 *
 * Some properties are not supported with a [ConversationalModelCredential.capella] credential;
 * requests that combine them fail with [InvalidArgumentException].
 *
 * @property provider The model provider, for example "openai".
 * @property name The model name.
 * @property endpoint The model provider's endpoint. Redacted from [toString], since some providers put a key in it.
 * @property outputTokenLimit The maximum number of tokens the model may generate.
 * @property moderation Whether the model provider should moderate the prompt.
 * @property raw Additional model configuration, for advanced usage and forward-compatibility.
 * If an entry has the same name as a property that is set, the property takes precedence.
 * Credentials must not be put here; use a [ConversationalModelCredential] instead.
 * A `cred_id` or `api_key` entry causes the operation to fail with [InvalidArgumentException].
 * Values are converted to JSON using the serializer of the operation that sends them: for a one-shot
 * [ConversationalQuery.query], its `serializer` argument if given; otherwise the cluster's default JSON serializer.
 */
@VolatileCouchbaseApi
public class ConversationalModelOptions(
    public val provider: String? = null,
    public val name: String? = null,
    public val endpoint: String? = null,
    public val outputTokenLimit: Int? = null,
    public val moderation: Boolean? = null,
    public val raw: Map<String, Any?> = emptyMap(),
) {
    override fun toString(): String {
        // The endpoint and raw entries are redacted, as they may contain secrets.
        return "ConversationalModelOptions(" +
                "provider=$provider" +
                ", name=$name" +
                ", endpoint=${if (endpoint == null) "null" else "<redacted>"}" +
                ", outputTokenLimit=$outputTokenLimit" +
                ", moderation=$moderation" +
                ", raw=${if (raw.isEmpty()) "{}" else "<redacted>"}" +
                ")"
    }
}

/**
 * The credential the query service uses to authenticate with the model provider.
 *
 * This is separate from the Couchbase credentials used to connect to the cluster.
 * Its secrets are redacted from [toString].
 */
@VolatileCouchbaseApi
public class ConversationalModelCredential private constructor(
    internal val core: CoreModelCredential,
) {
    public companion object {
        /**
         * Authenticates with a Capella AI model, using Capella account credentials.
         */
        public fun capella(
            email: String,
            password: String,
            organizationId: String,
        ): ConversationalModelCredential {
            requireNotEmpty(email, "Email")
            requireNotEmpty(password, "Password")
            requireNotEmpty(organizationId, "Organization ID")
            return ConversationalModelCredential(CoreModelCredential.Capella(email, password, organizationId))
        }

        /**
         * Uses a credential saved in the query service's credential store.
         *
         * @param credentialName the name the credential was saved under.
         */
        public fun credentialStore(credentialName: String): ConversationalModelCredential {
            requireNotEmpty(credentialName, "Credential name")
            return ConversationalModelCredential(CoreModelCredential.CredentialStore(credentialName))
        }

        /**
         * Authenticates with the model provider using an API key.
         */
        public fun apiKey(key: String): ConversationalModelCredential {
            requireNotEmpty(key, "API key")
            return ConversationalModelCredential(CoreModelCredential.ApiKey(key))
        }

        private fun requireNotEmpty(value: String, name: String) {
            if (value.isEmpty()) throw InvalidArgumentException.fromMessage("$name must not be empty.")
        }
    }

    // The core credentials redact their secrets.
    override fun toString(): String = core.toString()
}
