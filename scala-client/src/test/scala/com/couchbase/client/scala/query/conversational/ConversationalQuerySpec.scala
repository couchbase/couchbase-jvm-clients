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

import com.couchbase.client.core.cnc.tracing.NoopRequestSpan
import com.couchbase.client.core.error.{FeatureNotAvailableException, InvalidArgumentException}
import com.couchbase.client.core.protostellar.query.ProtostellarCoreConversationalQueryOps
import com.couchbase.client.core.retry.FailFastRetryStrategy
import com.couchbase.client.scala.query.conversational.ConversationalQuery.{
  AttachChatOptions,
  BeginChatOptions,
  Chat,
  ModelCredential,
  ModelOptions,
  QueryOptions
}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows, assertTrue}
import org.junit.jupiter.api.Test

import java.util.Optional
import scala.util.Failure

class ConversationalQuerySpec {
  // attachChat is a local operation, so needs no ops.
  private val conversationalQuery = new ConversationalQuery(null)
  private val handle              = Chat.Handle(Some("node"), "chat")
  private val capella             = ModelCredential.Capella("email", "password", "org")

  private def assertInvalidArgument(result: scala.util.Try[_]): Unit = {
    result match {
      case Failure(_: InvalidArgumentException) =>
      case other => throw new AssertionError(s"Expected InvalidArgumentException, got $other")
    }
  }

  @Test
  def attachChatRejectsModelOptionsUnsupportedByCapella(): Unit = {
    assertInvalidArgument(
      conversationalQuery.attachChat(
        handle,
        ModelOptions().endpoint("https://example.com"),
        capella
      )
    )
  }

  @Test
  def attachChatRejectsCredentialsInRaw(): Unit = {
    assertInvalidArgument(
      conversationalQuery.attachChat(
        handle,
        AttachChatOptions().model(ModelOptions().raw(Map("api_key" -> "secret")))
      )
    )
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
  def optionsPassRetryStrategyAndParentSpan(): Unit = {
    val retry = FailFastRetryStrategy.INSTANCE
    val span  = NoopRequestSpan.INSTANCE

    val begin = BeginChatOptions().retryStrategy(retry).parentSpan(span).toCore.commonOptions()
    assertEquals(Optional.of(retry), begin.retryStrategy())
    assertEquals(Optional.of(span), begin.parentSpan())

    val query = QueryOptions().retryStrategy(retry).parentSpan(span).toCore.commonOptions()
    assertEquals(Optional.of(retry), query.retryStrategy())
    assertEquals(Optional.of(span), query.parentSpan())

    val ask =
      Chat.AskOptions().retryStrategy(retry).parentSpan(span).toCore(None, None).commonOptions()
    assertEquals(Optional.of(retry), ask.retryStrategy())
    assertEquals(Optional.of(span), ask.parentSpan())

    val pause =
      Chat.PauseOptions().retryStrategy(retry).parentSpan(span).toCore(None, None).commonOptions()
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
