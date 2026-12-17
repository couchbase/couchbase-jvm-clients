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

package com.couchbase.client.core.classic.query.conversational;

import com.couchbase.client.core.CoreKeyspace;
import com.couchbase.client.core.api.query.CoreConversationalQueryOptions;
import com.couchbase.client.core.api.query.CoreConversationalQueryOutput;
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CoreModelOptions;
import com.couchbase.client.core.api.query.CoreQueryProfile;
import com.couchbase.client.core.api.query.CoreQueryScanConsistency;
import com.couchbase.client.core.api.shared.CoreMutationState;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.json.Mapper;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConversationalQueryEncodingTest {
  private static final List<CoreKeyspace> KEYSPACES = listOf(new CoreKeyspace("travel-sample", "inventory", "hotel"));

  private static class Options implements CoreConversationalQueryOptions {
    @Nullable Boolean useKnowledge;
    @Nullable JsonNode raw;

    @Override
    public @Nullable Boolean useKnowledge() {
      return useKnowledge;
    }

    @Override
    public @Nullable CoreModelOptions model() {
      return null;
    }

    @Override
    public @Nullable CoreModelCredential credential() {
      return null;
    }

    @Override
    public @Nullable String hint() {
      return null;
    }

    @Override
    public @Nullable Boolean execute() {
      return null;
    }

    @Override
    public @Nullable CoreConversationalQueryOutput output() {
      return null;
    }

    @Override
    public @Nullable CoreQueryScanConsistency scanConsistency() {
      return null;
    }

    @Override
    public @Nullable CoreMutationState consistentWith() {
      return null;
    }

    @Override
    public @Nullable Duration scanWait() {
      return null;
    }

    @Override
    public @Nullable Boolean useReplica() {
      return null;
    }

    @Override
    public @Nullable String clientContextId() {
      return null;
    }

    @Override
    public @Nullable Boolean metrics() {
      return null;
    }

    @Override
    public @Nullable CoreQueryProfile profile() {
      return null;
    }

    @Override
    public @Nullable JsonNode raw() {
      return raw;
    }

    @Override
    public CoreCommonOptions commonOptions() {
      return CoreCommonOptions.DEFAULT;
    }
  }

  @Test
  void oneShotQueryIsReadonly() {
    ObjectNode body = ConversationalQueryEncoding.queryBody("prompt", KEYSPACES, new Options());
    assertTrue(body.path("readonly").booleanValue());
  }

  @Test
  void oneShotQueryRejectsRawReadonlyUnlessTrue() {
    for (String raw : listOf(
      "{\"readonly\":false}",
      "{\"readonly\":\"false\"}",
      "{\"readonly\":null}",
      "{\"readOnly\":false}",
      "{\"READONLY\":false}",
      "{\" readonly \":false}",
      "{\"readonly\":true,\"readOnly\":false}"
    )) {
      Options options = new Options();
      options.raw = Mapper.decodeIntoTree(raw);
      assertThrows(
        InvalidArgumentException.class,
        () -> ConversationalQueryEncoding.queryBody("prompt", KEYSPACES, options),
        raw
      );
    }
  }

  @Test
  void oneShotQueryAllowsRawReadonlyTrue() {
    Options options = new Options();
    options.raw = Mapper.createObjectNode().put("readonly", true);
    ObjectNode body = ConversationalQueryEncoding.queryBody("prompt", KEYSPACES, options);
    assertTrue(body.path("readonly").booleanValue());
  }

  @Test
  void askIsNotReadonly() {
    ObjectNode body = ConversationalQueryEncoding.askBody("prompt", new Options());
    assertFalse(body.has("readonly"));
  }

  @Test
  void knowledgeIsOmittedWhenUnset() {
    assertEquals(
      "USING AI WITH {\"keyspaces\":[\"`travel-sample`.`inventory`.`hotel`\"]} prompt",
      ConversationalQueryEncoding.queryBody("prompt", KEYSPACES, new Options()).path("statement").textValue()
    );
    assertEquals(
      "BEGIN CHAT WITH {\"keyspaces\":[\"`travel-sample`.`inventory`.`hotel`\"]}",
      ConversationalQueryEncoding.beginChatStatement(KEYSPACES, null, null)
    );
  }

  @Test
  void knowledgeIsSentWhenSet() {
    Options options = new Options();
    options.useKnowledge = false;
    assertEquals(
      "USING AI WITH {\"keyspaces\":[\"`travel-sample`.`inventory`.`hotel`\"],\"knowledge\":false} prompt",
      ConversationalQueryEncoding.queryBody("prompt", KEYSPACES, options).path("statement").textValue()
    );
    assertEquals(
      "BEGIN CHAT WITH {\"keyspaces\":[\"`travel-sample`.`inventory`.`hotel`\"],\"knowledge\":true,\"timeout\":2}",
      ConversationalQueryEncoding.beginChatStatement(KEYSPACES, true, Duration.ofMillis(1001))
    );
  }

  @Test
  void rawParametersMayBeginWithNatural() {
    Options options = new Options();
    options.raw = Mapper.createObjectNode().put("natural_foo", "bar");
    ObjectNode body = ConversationalQueryEncoding.queryBody("prompt", KEYSPACES, options);
    assertEquals("bar", body.path("natural_foo").textValue());
  }

  @Test
  void lifecycleStatementsDisableMetrics() {
    ObjectNode body = ConversationalQueryEncoding.statementBody(ConversationalQueryEncoding.RESUME_CHAT_STATEMENT);
    assertFalse(body.path("metrics").asBoolean(true));
  }

  @Test
  void emptyHintIsSentAsSupplied() {
    assertEquals(
        "USING AI WITH {\"hint\":\"\"} prompt",
        ConversationalQueryEncoding.usingAiStatement("prompt", null, null, "", null, null)
    );
  }

  @Test
  void hintIsOmittedWhenUnset() {
    assertEquals(
        "USING AI WITH {} prompt",
        ConversationalQueryEncoding.usingAiStatement("prompt", null, null, null, null, null)
    );
  }

  @Test
  void emptyAndZeroModelOptionsAreSentAsSupplied() {
    ObjectNode body = Mapper.createObjectNode();
    ConversationalQueryEncoding.applyModelInputs(body, new CoreModelOptions("", "", null, 0, null, null), null);
    JsonNode config = body.path("natural_config");
    assertEquals("", config.path("provider").textValue());
    assertEquals("", config.path("model").textValue());
    assertEquals(0, config.path("output_token_limit").intValue());
    assertTrue(config.has("output_token_limit"));
  }
}
