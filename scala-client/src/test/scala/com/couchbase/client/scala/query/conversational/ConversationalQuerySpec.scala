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

package com.couchbase.client.scala.query.conversational

import com.couchbase.client.core.CoreKeyspace
import com.couchbase.client.core.api.kv.CoreAsyncResponse
import com.couchbase.client.core.api.query.{
  CoreAskOptions,
  CoreBeginChatOptions,
  CoreBeginChatResult,
  CoreChatState,
  CoreConversationalQueryMetaData,
  CoreConversationalQueryOps,
  CoreConversationalQueryOptions,
  CoreConversationalQueryResult,
  CorePauseOptions,
  CoreQueryMetaData,
  CoreQueryMetrics,
  CoreQueryStatus,
  CoreQueryWarning,
  CoreTokenUsage
}
import com.couchbase.client.core.cnc.tracing.NoopRequestSpan
import com.couchbase.client.core.endpoint.http.CoreCommonOptions
import com.couchbase.client.core.error.{FeatureNotAvailableException, InvalidArgumentException}
import com.couchbase.client.core.msg.query.QueryChunkRow
import com.couchbase.client.core.protostellar.query.ProtostellarCoreConversationalQueryOps
import com.couchbase.client.core.retry.FailFastRetryStrategy
import com.couchbase.client.scala.json.JsonObject
import com.couchbase.client.scala.query.QueryStatus
import com.couchbase.client.scala.query.conversational.ConversationalQuery.{
  AttachChatOptions,
  BeginChatOptions,
  Chat,
  Keyspace,
  ModelCredential,
  ModelInputs,
  ModelOptions,
  QueryOptions
}
import org.junit.jupiter.api.Assertions.{
  assertEquals,
  assertFalse,
  assertNull,
  assertThrows,
  assertTrue
}
import org.junit.jupiter.api.Test

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Optional
import java.util.concurrent.CompletableFuture
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

class ConversationalQuerySpec {
  import ConversationalQuerySpec._

  private val ops                      = new RecordingOps
  private val conversationalQuery      = new ConversationalQuery(ops)
  private val asyncConversationalQuery =
    new AsyncConversationalQuery(ops)(ExecutionContext.global)
  private val keyspaces = Seq(Keyspace("b", "s", "c"))
  private val handle    = Chat.Handle.fromJson("""{"chatId":"chat","owner":"node"}""").get
  private val capella   = ModelCredential.Capella("email", "password", "org")

  private def assertInvalidArgument(result: Try[_]): Unit = {
    result match {
      case Failure(_: InvalidArgumentException) =>
      case other => throw new AssertionError(s"Expected InvalidArgumentException, got $other")
    }
  }

  private def assertRecorded(result: Try[_]): Unit = {
    result match {
      case Failure(_: Recorded) =>
      case other                => throw new AssertionError(s"Expected Recorded, got $other")
    }
  }

  private def await[T](future: Future[T]): Try[T] = Try(Await.result(future, 10.seconds))

  @Test
  def handleRoundTrips(): Unit = {
    val json = """{"chatId":"abc","owner":"node"}"""
    assertEquals(json, Chat.Handle.fromJson(json).get.toJson())
    assertEquals(Chat.Handle.fromJson(json).get, Chat.Handle.fromJson(json).get)
  }

  @Test
  def handleWithNullOwnerRoundTrips(): Unit = {
    val json   = """{"chatId":"abc","owner":null}"""
    val handle = Chat.Handle.fromJson(json).get
    assertEquals(json, handle.toJson())
    assertNull(handle.toCoreChatState.owner)
  }

  @Test
  def handleIgnoresUnrecognizedFields(): Unit = {
    val handle = Chat.Handle.fromJson("""{"chatId":"abc","owner":"node","future":[1,2]}""").get
    assertEquals("abc", handle.toCoreChatState.chatId)
    assertEquals("node", handle.toCoreChatState.owner)
  }

  @Test
  def malformedHandlesAreRejected(): Unit = {
    Seq(
      null,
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
      """{"chatId":"","owner":"node"}""",
      """{"chatId":"abc","owner":null}garbage""",
      """{"chatId":"abc","owner":null}{}""",
      """{"chatId":"abc","owner":null} 1"""
    ).foreach(json => assertInvalidArgument(Chat.Handle.fromJson(json)))
  }

  @Test
  def attachChatRejectsModelOptionsUnsupportedByCapella(): Unit = {
    Seq(
      ModelOptions().endpoint("https://example.com"),
      ModelOptions().outputTokenLimit(100),
      ModelOptions().moderation(true),
      ModelOptions().raw(Map("temperature" -> 0.5))
    ).foreach(model =>
      assertInvalidArgument(conversationalQuery.attachChat(handle, model, capella))
    )
  }

  @Test
  def attachChatRejectsCredentialsInRaw(): Unit = {
    Seq("api_key", "cred_id").foreach { name =>
      assertInvalidArgument(
        conversationalQuery.attachChat(
          handle,
          AttachChatOptions().model(ModelOptions().raw(Map(name -> "secret")))
        )
      )
    }
  }

  @Test
  def attachChatTreatsEmptyAndZeroAsSupplied(): Unit = {
    assertInvalidArgument(
      conversationalQuery.attachChat(handle, ModelOptions().endpoint(""), capella)
    )
    assertInvalidArgument(
      conversationalQuery.attachChat(handle, ModelOptions().outputTokenLimit(0), capella)
    )
  }

  @Test
  def attachChatTreatsEmptyRawAsUnset(): Unit = {
    assertTrue(
      conversationalQuery.attachChat(handle, ModelOptions().raw(Map.empty), capella).isSuccess
    )
  }

  @Test
  def attachChatAcceptsValidOptions(): Unit = {
    assertTrue(
      conversationalQuery
        .attachChat(handle, ModelOptions().provider("p").name("n"), capella)
        .isSuccess
    )
  }

  @Test
  def chatSendsModelAndCredentialCapturedWhenCreated(): Unit = {
    val raw        = JsonObject.create.put("temperature", 0.5)
    val credential = ModelCredential.ApiKey("secret")
    val chat       = conversationalQuery
      .beginChat(keyspaces, ModelOptions().name("gpt").raw(Map("settings" -> raw)), credential)
      .get

    // Later changes to mutable raw values must not affect the chat.
    raw.put("temperature", 1.0)

    assertRecorded(chat.ask("prompt"))
    val askOptions = ops.askOptions
    assertEquals("gpt", askOptions.model.name)
    assertEquals(0.5, askOptions.model.raw.get("settings").get("temperature").doubleValue, 0.0)
    assertEquals("chat-1", ops.chatState.chatId)
    assertEquals("node-1", ops.chatState.owner)

    assertRecorded(chat.pause(Chat.PauseOptions().summarize(false)))
    assertEquals("gpt", ops.pauseOptions.model.name)
    assertEquals(askOptions.credential, ops.pauseOptions.credential)
    assertFalse(ops.pauseOptions.summarize)
  }

  @Test
  def attachedChatSendsModelAndCredentialCapturedWhenAttached(): Unit = {
    val raw  = JsonObject.create.put("temperature", 0.5)
    val chat = conversationalQuery
      .attachChat(handle, ModelOptions().raw(Map("settings" -> raw)), ModelCredential.ApiKey("k"))
      .get
    raw.put("temperature", 1.0)

    assertRecorded(chat.ask("prompt"))
    assertEquals(0.5, ops.askOptions.model.raw.get("settings").get("temperature").doubleValue, 0.0)
  }

  @Test
  def attachChatFailsIfRawCannotBeConverted(): Unit = {
    assertTrue(
      conversationalQuery
        .attachChat(handle, AttachChatOptions().model(ModelOptions().raw(Map("bad" -> new Object))))
        .isFailure
    )
  }

  @Test
  def inactivityTimeoutMustBePositiveAndFinite(): Unit = {
    Seq(Duration.Inf, Duration.MinusInf, Duration.Undefined, Duration.Zero, -500.milliseconds)
      .foreach { timeout =>
        assertInvalidArgument(
          conversationalQuery.beginChat(keyspaces, BeginChatOptions().inactivityTimeout(timeout))
        )
        assertInvalidArgument(
          await(
            asyncConversationalQuery.beginChat(
              keyspaces,
              BeginChatOptions().inactivityTimeout(timeout)
            )
          )
        )
      }
    assertTrue(
      conversationalQuery
        .beginChat(keyspaces, BeginChatOptions().inactivityTimeout(1.millisecond))
        .isSuccess
    )
  }

  @Test
  def successfulAskReturnsResult(): Unit = {
    ops.succeed = true
    val result = conversationalQuery.attachChat(handle).get.ask("prompt").get
    assertEquals(Some("SELECT 42 AS answer"), result.generatedStatement)
    assertEquals(42, result.rowsAs[JsonObject].get.head.num("answer"))

    val metaData = result.metaData
    assertEquals("request-id", metaData.requestId)
    assertEquals("ctx", metaData.clientContextId)
    assertEquals(QueryStatus.Success, metaData.status)
    assertEquals("done", metaData.profileAs[JsonObject].get.str("phase"))
    assertEquals(None, metaData.metrics)
    assertTrue(metaData.warnings.isEmpty)
    assertEquals(Some(3), metaData.requestTokens.get.totalTokens)
    assertEquals(Some(9), metaData.chatTokens.get.totalTokens)
    assertEquals(Some(250.milliseconds), metaData.naturalLanguageProcessingTime)
    assertEquals(Some(true), metaData.generatedStatementExecuted)
  }

  @Test
  def handleReflectsPauseAndResume(): Unit = {
    ops.succeed = true
    val chat = conversationalQuery.attachChat(handle).get
    assertEquals("request-id", chat.pause().get.requestId)
    assertNull(chat.handle().get.toCoreChatState.owner)
    assertEquals("request-id", chat.resume().get.requestId)
    assertEquals("resumed-node", chat.handle().get.toCoreChatState.owner)
  }

  @Test
  def endedChatHasNoHandle(): Unit = {
    ops.succeed = true
    val chat = conversationalQuery.attachChat(handle).get
    assertEquals("request-id", chat.end().get.requestId)
    assertInvalidArgument(chat.handle())
  }

  @Test
  def failedEndKeepsHandle(): Unit = {
    val chat = conversationalQuery.attachChat(handle).get
    assertRecorded(chat.end())
    assertEquals("chat", chat.handle().get.toCoreChatState.chatId)
  }

  @Test
  def asyncChatOperationsReportInvalidOptionsThroughFuture(): Unit = {
    val chat = asyncConversationalQuery.attachChat(handle).get
    // Converting an infinite timeout fails; the call must still return a Future.
    assertTrue(await(chat.ask("prompt", Chat.AskOptions().timeout(Duration.Inf))).isFailure)
    assertTrue(await(chat.pause(Chat.PauseOptions().timeout(Duration.Inf))).isFailure)
    assertTrue(await(chat.resume(Chat.ResumeOptions().timeout(Duration.Inf))).isFailure)
    assertTrue(await(chat.end(Chat.EndOptions().timeout(Duration.Inf))).isFailure)
    assertTrue(
      await(
        asyncConversationalQuery.query("prompt", keyspaces, QueryOptions().timeout(Duration.Inf))
      ).isFailure
    )
    assertTrue(
      await(
        asyncConversationalQuery.beginChat(keyspaces, BeginChatOptions().timeout(Duration.Inf))
      ).isFailure
    )
  }

  @Test
  def secretsAreRedacted(): Unit = {
    def assertRedacted(o: Any): Unit = {
      val s = o.toString
      assertFalse(s.contains("secret"), s)
      assertTrue(s.contains("<redacted>"), s)
    }

    assertRedacted(ModelCredential.ApiKey("secret"))
    assertRedacted(ModelCredential.Capella("a@b.com", "secret", "org"))
    assertRedacted(ModelOptions().raw(Map("token" -> "secret")))
    assertRedacted(ModelOptions().endpoint("https://example.com/?key=secret"))
  }

  @Test
  def optionsPassRetryStrategyAndParentSpan(): Unit = {
    val retry = FailFastRetryStrategy.INSTANCE
    val span  = NoopRequestSpan.INSTANCE

    val begin =
      BeginChatOptions()
        .retryStrategy(retry)
        .parentSpan(span)
        .toCore(ModelInputs.Empty)
        .commonOptions()
    assertEquals(Optional.of(retry), begin.retryStrategy())
    assertEquals(Optional.of(span), begin.parentSpan())

    val query = QueryOptions().retryStrategy(retry).parentSpan(span).toCore.commonOptions()
    assertEquals(Optional.of(retry), query.retryStrategy())
    assertEquals(Optional.of(span), query.parentSpan())

    val ask =
      Chat
        .AskOptions()
        .retryStrategy(retry)
        .parentSpan(span)
        .toCore(ModelInputs.Empty)
        .commonOptions()
    assertEquals(Optional.of(retry), ask.retryStrategy())
    assertEquals(Optional.of(span), ask.parentSpan())

    val pause =
      Chat
        .PauseOptions()
        .retryStrategy(retry)
        .parentSpan(span)
        .toCore(ModelInputs.Empty)
        .commonOptions()
    assertEquals(Optional.of(retry), pause.retryStrategy())

    assertEquals(
      Optional.of(retry),
      Chat.ResumeOptions().retryStrategy(retry).toCore.retryStrategy()
    )
    assertEquals(Optional.of(span), Chat.EndOptions().parentSpan(span).toCore.parentSpan())
  }

  @Test
  def unsupportedOverCouchbase2(): Unit = {
    assertThrows(
      classOf[FeatureNotAvailableException],
      () => ConversationalQuery.requireSupported(new ProtostellarCoreConversationalQueryOps())
    )
  }
}

object ConversationalQuerySpec {

  /** Thrown by the recording ops for every request except BEGIN, after recording it, unless they succeed. */
  private class Recorded extends RuntimeException

  /** Records the options the wrapper passes to core.
    *
    * If `succeed` is false, every request except BEGIN fails with [[Recorded]].  Otherwise, requests succeed, and update
    * the chat state the way core does.
    */
  private class RecordingOps extends CoreConversationalQueryOps {
    var succeed: Boolean               = false
    var askOptions: CoreAskOptions     = _
    var pauseOptions: CorePauseOptions = _
    var chatState: CoreChatState       = _

    override def queryAsync(
        prompt: String,
        keyspaces: java.util.List[CoreKeyspace],
        options: CoreConversationalQueryOptions
    ): CoreAsyncResponse[CoreConversationalQueryResult] = recorded()

    override def beginChatAsync(
        keyspaces: java.util.List[CoreKeyspace],
        options: CoreBeginChatOptions
    ): CoreAsyncResponse[CoreBeginChatResult] = {
      completed(new CoreBeginChatResult("chat-1", "node-1"))
    }

    override def askAsync(
        chat: CoreChatState,
        prompt: String,
        options: CoreAskOptions
    ): CoreAsyncResponse[CoreConversationalQueryResult] = {
      chatState = chat
      askOptions = options
      if (succeed) completed(result()) else recorded()
    }

    override def pauseAsync(
        chat: CoreChatState,
        options: CorePauseOptions
    ): CoreAsyncResponse[CoreConversationalQueryMetaData] = {
      chatState = chat
      pauseOptions = options
      if (!succeed) recorded()
      else {
        chat.owner(null)
        completed(metaData())
      }
    }

    override def resumeAsync(
        chat: CoreChatState,
        options: CoreCommonOptions
    ): CoreAsyncResponse[CoreConversationalQueryMetaData] = {
      chatState = chat
      if (!succeed) recorded()
      else {
        chat.owner("resumed-node")
        completed(metaData())
      }
    }

    override def endAsync(
        chat: CoreChatState,
        options: CoreCommonOptions
    ): CoreAsyncResponse[CoreConversationalQueryMetaData] = {
      chatState = chat
      if (!succeed) recorded()
      else {
        chat.close()
        completed(metaData())
      }
    }

    private def completed[T](value: T): CoreAsyncResponse[T] =
      new CoreAsyncResponse[T](
        CompletableFuture.completedFuture(value),
        new Runnable {
          override def run(): Unit = ()
        }
      )

    private def recorded[T](): CoreAsyncResponse[T] = {
      val future = new CompletableFuture[T]()
      future.completeExceptionally(new Recorded)
      new CoreAsyncResponse[T](
        future,
        new Runnable {
          override def run(): Unit = ()
        }
      )
    }

    private def result(): CoreConversationalQueryResult =
      new CoreConversationalQueryResult(
        java.util.Collections.singletonList(new QueryChunkRow("""{"answer":42}""".getBytes(UTF_8))),
        metaData(),
        "SELECT 42 AS answer"
      )

    private def metaData(): CoreConversationalQueryMetaData = {
      val base = new CoreQueryMetaData {
        override def requestId(): String                = "request-id"
        override def clientContextId(): String          = "ctx"
        override def status(): CoreQueryStatus          = CoreQueryStatus.SUCCESS
        override def signature(): Optional[Array[Byte]] = Optional.empty()
        override def profile(): Optional[Array[Byte]]   =
          Optional.of("""{"phase":"done"}""".getBytes(UTF_8))
        override def metrics(): Optional[CoreQueryMetrics]        = Optional.empty()
        override def warnings(): java.util.List[CoreQueryWarning] =
          java.util.Collections.emptyList()
      }
      new CoreConversationalQueryMetaData(
        base,
        new CoreTokenUsage(1, 2, 3),
        new CoreTokenUsage(4, 5, 9),
        java.time.Duration.ofMillis(250),
        true
      )
    }
  }
}
