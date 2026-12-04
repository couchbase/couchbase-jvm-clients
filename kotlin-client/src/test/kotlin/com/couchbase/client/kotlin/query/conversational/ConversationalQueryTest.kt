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

import com.couchbase.client.core.CoreKeyspace
import com.couchbase.client.core.api.kv.CoreAsyncResponse
import com.couchbase.client.core.api.query.CoreAskOptions
import com.couchbase.client.core.api.query.CoreBeginChatOptions
import com.couchbase.client.core.api.query.CoreBeginChatResult
import com.couchbase.client.core.api.query.CoreChatState
import com.couchbase.client.core.api.query.CoreConversationalQueryMetaData
import com.couchbase.client.core.api.query.CoreConversationalQueryOps
import com.couchbase.client.core.api.query.CoreConversationalQueryOptions
import com.couchbase.client.core.api.query.CoreConversationalQueryOutput
import com.couchbase.client.core.api.query.CoreConversationalQueryResult
import com.couchbase.client.core.api.query.CoreModelCredential
import com.couchbase.client.core.api.query.CorePauseOptions
import com.couchbase.client.core.api.query.CoreQueryProfile
import com.couchbase.client.core.api.query.CoreQueryScanConsistency
import com.couchbase.client.core.endpoint.http.CoreCommonOptions
import com.couchbase.client.core.error.InvalidArgumentException
import com.couchbase.client.kotlin.CommonOptions
import com.couchbase.client.kotlin.Keyspace
import com.couchbase.client.kotlin.codec.JacksonJsonSerializer
import com.couchbase.client.kotlin.query.QueryProfile
import com.couchbase.client.kotlin.query.QueryScanConsistency
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.CompletableFuture
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

internal class ConversationalQueryTest {

    /**
     * Thrown by the recording ops for every request except BEGIN, after recording it.
     */
    private class Recorded : RuntimeException()

    /**
     * Records the options the wrapper passes to core.
     */
    private class RecordingOps : CoreConversationalQueryOps {
        var keyspaces: List<CoreKeyspace>? = null
        var queryOptions: CoreConversationalQueryOptions? = null
        var beginChatOptions: CoreBeginChatOptions? = null
        var askOptions: CoreAskOptions? = null
        var pauseOptions: CorePauseOptions? = null
        var chatState: CoreChatState? = null

        override fun queryAsync(
            prompt: String,
            keyspaces: List<CoreKeyspace>,
            options: CoreConversationalQueryOptions,
        ): CoreAsyncResponse<CoreConversationalQueryResult> {
            this.keyspaces = keyspaces
            queryOptions = options
            return recorded()
        }

        override fun beginChatAsync(
            keyspaces: List<CoreKeyspace>,
            options: CoreBeginChatOptions,
        ): CoreAsyncResponse<CoreBeginChatResult> {
            this.keyspaces = keyspaces
            beginChatOptions = options
            return CoreAsyncResponse(CompletableFuture.completedFuture(CoreBeginChatResult("chat-1", "node-1"))) {}
        }

        override fun askAsync(
            chat: CoreChatState,
            prompt: String,
            options: CoreAskOptions,
        ): CoreAsyncResponse<CoreConversationalQueryResult> {
            chatState = chat
            askOptions = options
            return recorded()
        }

        override fun pauseAsync(
            chat: CoreChatState,
            options: CorePauseOptions,
        ): CoreAsyncResponse<CoreConversationalQueryMetaData> {
            chatState = chat
            pauseOptions = options
            return recorded()
        }

        override fun resumeAsync(
            chat: CoreChatState,
            options: CoreCommonOptions,
        ): CoreAsyncResponse<CoreConversationalQueryMetaData> {
            chatState = chat
            return recorded()
        }

        override fun endAsync(
            chat: CoreChatState,
            options: CoreCommonOptions,
        ): CoreAsyncResponse<CoreConversationalQueryMetaData> {
            chatState = chat
            return recorded()
        }

        private fun <T> recorded(): CoreAsyncResponse<T> {
            val future = CompletableFuture<T>()
            future.completeExceptionally(Recorded())
            return CoreAsyncResponse(future) {}
        }
    }

    private val keyspaces = listOf(Keyspace("b", "s", "c"))
    private val ops = RecordingOps()
    private val cq = ConversationalQuery(ops, JacksonJsonSerializer(jacksonObjectMapper()))

    private fun assertRecorded(request: suspend () -> Unit) {
        assertThrows<Recorded> { runBlocking { request() } }
    }

    private fun attach(json: String = """{"chatId":"abc","owner":"node"}""") =
        cq.attachChat(ConversationalQueryChatHandle.fromJson(json))

    @Test
    fun `handle round trips`() {
        val handle = attach().handle()
        assertEquals(handle, ConversationalQueryChatHandle.fromJson(handle.toJson()))
        assertEquals("""{"chatId":"abc","owner":"node"}""", handle.toJson())
    }

    @Test
    fun `handle with null owner round trips`() {
        val handle = ConversationalQueryChatHandle.fromJson("""{"chatId":"abc","owner":null}""")
        assertEquals("""{"chatId":"abc","owner":null}""", handle.toJson())
        assertNull(handle.toCoreChatState().owner())
    }

    @Test
    fun `handle ignores unrecognized fields`() {
        val handle = ConversationalQueryChatHandle.fromJson("""{"chatId":"abc","owner":"node","future":[1,2]}""")
        assertEquals("abc", handle.toCoreChatState().chatId())
        assertEquals("node", handle.toCoreChatState().owner())
    }

    @Test
    fun `malformed handles are rejected`() {
        for (json in listOf(
            "",
            "not json",
            "[]",
            "null",
            "\"abc\"",
            "{}",
            """{"chatId":"abc"}""",
            """{"owner":"node"}""",
            """{"chatId":null,"owner":"node"}""",
            """{"chatId":1,"owner":"node"}""",
            """{"chatId":"abc","owner":1}""",
            """{"chatId":"abc","owner":{}}""",
        )) {
            assertThrows<InvalidArgumentException>(json) { ConversationalQueryChatHandle.fromJson(json) }
        }
    }

    @Test
    fun `chat sends model and credential it was created with`() {
        val raw = mutableMapOf<String, Any?>("temperature" to 0.5)
        val credential = ConversationalModelCredential.apiKey("secret")
        val chat = runBlocking {
            cq.beginChat(
                keyspaces,
                model = ConversationalModelOptions(provider = "openai", name = "gpt", raw = raw),
                credential = credential,
            )
        }

        // Later changes to the raw map must not affect the chat.
        raw["temperature"] = 1.0

        assertRecorded { chat.ask("prompt") }
        val askOptions = ops.askOptions!!
        assertEquals("gpt", askOptions.model()!!.name())
        assertEquals(0.5, askOptions.model()!!.raw()!!.get("temperature").doubleValue())
        assertSame(credential.core, askOptions.credential())
        assertEquals("chat-1", ops.chatState!!.chatId())
        assertEquals("node-1", ops.chatState!!.owner())

        assertRecorded { chat.pause(summarize = false) }
        val pauseOptions = ops.pauseOptions!!
        assertEquals("gpt", pauseOptions.model()!!.name())
        assertSame(credential.core, pauseOptions.credential())
        assertEquals(false, pauseOptions.summarize())
    }

    @Test
    fun `beginChat does not send model or credential`() {
        runBlocking {
            cq.beginChat(
                keyspaces,
                model = ConversationalModelOptions(name = "gpt"),
                credential = ConversationalModelCredential.apiKey("secret"),
                inactivityTimeout = 90.seconds,
                useKnowledge = true,
            )
        }
        // The core ignores them for BEGIN, but validates them.
        val opts = ops.beginChatOptions!!
        assertEquals("gpt", opts.model()!!.name())
        assertEquals(90.seconds.toJavaDuration(), opts.inactivityTimeout())
        assertEquals(true, opts.useKnowledge())
    }

    @Test
    fun `attached chat uses only its own model and credential`() {
        val original = runBlocking {
            cq.beginChat(
                keyspaces,
                model = ConversationalModelOptions(name = "original"),
                credential = ConversationalModelCredential.apiKey("original"),
            )
        }

        val attached = cq.attachChat(original.handle())
        assertRecorded { attached.ask("prompt") }
        assertNull(ops.askOptions!!.model())
        assertNull(ops.askOptions!!.credential())

        // Separate routing state.
        val attachedState = ops.chatState
        assertRecorded { original.ask("prompt") }
        assertNotSame(attachedState, ops.chatState)
    }

    @Test
    fun `attachChat rejects model options unsupported by Capella`() {
        val handle = ConversationalQueryChatHandle.fromJson("""{"chatId":"abc","owner":null}""")
        assertThrows<InvalidArgumentException> {
            cq.attachChat(
                handle,
                model = ConversationalModelOptions(endpoint = "https://example.com"),
                credential = ConversationalModelCredential.capella("a@b.com", "pw", "org"),
            )
        }
    }

    @Test
    fun `attachChat rejects credentials in raw model options`() {
        val handle = ConversationalQueryChatHandle.fromJson("""{"chatId":"abc","owner":null}""")
        assertThrows<InvalidArgumentException> {
            cq.attachChat(handle, model = ConversationalModelOptions(raw = mapOf("api_key" to "secret")))
        }
    }

    @Test
    fun `query options are converted`() {
        assertRecorded {
            cq.query(
                "prompt",
                keyspaces,
                common = CommonOptions(timeout = 7.seconds),
                hint = "hint",
                execute = false,
                output = ConversationalOutput.JS_UDF,
                useKnowledge = true,
                consistency = QueryScanConsistency.requestPlus(scanWait = 3.seconds),
                useReplica = true,
                clientContextId = "ctx",
                metrics = true,
                profile = QueryProfile.TIMINGS,
                raw = mapOf("foo" to "bar"),
            )
        }

        val opts = ops.queryOptions!!
        assertEquals("hint", opts.hint())
        assertEquals(false, opts.execute())
        assertEquals(CoreConversationalQueryOutput.JS_UDF, opts.output())
        assertEquals(true, opts.useKnowledge())
        assertEquals(CoreQueryScanConsistency.REQUEST_PLUS, opts.scanConsistency())
        assertEquals(3.seconds.toJavaDuration(), opts.scanWait())
        assertEquals(true, opts.useReplica())
        assertEquals("ctx", opts.clientContextId())
        assertEquals(true, opts.metrics())
        assertEquals(CoreQueryProfile.TIMINGS, opts.profile())
        assertEquals("bar", opts.raw()!!.get("foo").textValue())
        assertEquals(7.seconds.toJavaDuration(), opts.commonOptions().timeout().get())
        assertNull(opts.model())
        assertNull(opts.credential())
    }

    @Test
    fun `unset options are null`() {
        assertRecorded { cq.query("prompt", keyspaces) }
        val opts = ops.queryOptions!!
        assertNull(opts.hint())
        assertNull(opts.execute())
        assertNull(opts.output())
        assertNull(opts.useKnowledge())
        assertNull(opts.scanConsistency())
        assertNull(opts.consistentWith())
        assertNull(opts.scanWait())
        assertNull(opts.useReplica())
        assertNull(opts.clientContextId())
        assertEquals(false, opts.metrics())
        assertNull(opts.profile())
        assertNull(opts.raw())

        runBlocking { cq.beginChat(keyspaces) }
        val begin = ops.beginChatOptions!!
        assertNull(begin.inactivityTimeout())
        assertNull(begin.useKnowledge())

        val chat = attach()
        assertRecorded { chat.pause() }
        assertNull(ops.pauseOptions!!.summarize())
    }

    @Test
    fun `explicit not bounded consistency is sent`() {
        assertRecorded { cq.query("prompt", keyspaces, consistency = QueryScanConsistency.notBounded()) }
        assertEquals(CoreQueryScanConsistency.NOT_BOUNDED, ops.queryOptions!!.scanConsistency())
    }

    @Test
    fun `keyspaces are converted`() {
        assertRecorded { cq.query("prompt", listOf(Keyspace("b", "s", "c"), Keyspace("b2", "s2", "c2"))) }
        assertEquals(listOf(CoreKeyspace("b", "s", "c"), CoreKeyspace("b2", "s2", "c2")), ops.keyspaces)
    }

    @Test
    fun `ask options are converted`() {
        val chat = attach()
        assertRecorded {
            chat.ask(
                "prompt",
                common = CommonOptions(timeout = 7.seconds),
                hint = "hint",
                execute = true,
                output = ConversationalOutput.FTS_SQLPP,
                metrics = true,
                raw = mapOf("foo" to 1),
            )
        }

        val opts = ops.askOptions!!
        assertEquals("hint", opts.hint())
        assertEquals(true, opts.execute())
        assertEquals(CoreConversationalQueryOutput.FTS_SQLPP, opts.output())
        assertEquals(true, opts.metrics())
        assertEquals(1, opts.raw()!!.get("foo").intValue())
        assertEquals(7.seconds.toJavaDuration(), opts.commonOptions().timeout().get())
    }

    @Test
    fun `ended chat has no handle`() {
        val chat = attach()
        assertRecorded { chat.end() }
        // The core closes the chat state when END succeeds.
        ops.chatState!!.close()
        assertThrows<InvalidArgumentException> { chat.handle() }
    }

    @Test
    fun `secrets are redacted`() {
        assertFalse(ConversationalModelCredential.apiKey("secret").toString().contains("secret"))
        assertFalse(ConversationalModelCredential.capella("a@b.com", "secret", "org").toString().contains("secret"))
        assertFalse(ConversationalModelOptions(raw = mapOf("token" to "secret")).toString().contains("secret"))
        assertInstanceOf(CoreModelCredential.ApiKey::class.java, ConversationalModelCredential.apiKey("secret").core)
    }

    @Test
    fun `empty credential parts are rejected`() {
        assertThrows<InvalidArgumentException> { ConversationalModelCredential.apiKey("") }
        assertThrows<InvalidArgumentException> { ConversationalModelCredential.credentialStore("") }
        assertThrows<InvalidArgumentException> { ConversationalModelCredential.capella("", "pw", "org") }
        assertTrue(ConversationalModelCredential.credentialStore("name").core is CoreModelCredential.CredentialStore)
    }
}
