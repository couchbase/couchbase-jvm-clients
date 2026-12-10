package com.couchbase.client.scala.query.conversational

import com.couchbase.client.core.api.query.{CoreChatState, CoreConversationalQueryOps}
import com.couchbase.client.scala.query.conversational.ConversationalQuery.{
  AttachChatOptions,
  BeginChatOptions,
  Chat,
  Keyspace,
  MetaData,
  ModelCredential,
  ModelInputs,
  ModelOptions,
  QueryOptions,
  Result
}
import com.couchbase.client.scala.query.conversational.AsyncConversationalQuery.AsyncChat
import com.couchbase.client.scala.util.CoreCommonConverters.convert

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** The asynchronous version of [[ConversationalQuery]], returning `Future`s.
  *
  * Obtained with `AsyncCluster.conversationalQuery()`.
  */
class AsyncConversationalQuery private[scala] (private val ops: CoreConversationalQueryOps)(
    implicit ec: ExecutionContext
) {

  /** Performs a one-shot conversational query: the query service generates a statement from the prompt and, unless
    * disabled with [[ConversationalQuery.QueryOptions.execute]], may execute it.
    *
    * @param prompt    the natural-language prompt
    * @param keyspaces the keyspaces the query service may use.  Must not be empty.  Use [[ConversationalQuery.Keyspace.fromCollection]]
    *                  to get the keyspace of a `Collection`
    * @param options   any options - see [[ConversationalQuery.QueryOptions]] for documentation
    *
    * @return a `Future` containing a `Success(ConversationalQuery.Result)` (which includes any generated
    *         statement and returned rows) if successful, else a `Failure`
    */
  def query(
      prompt: String,
      keyspaces: Seq[Keyspace],
      options: QueryOptions = QueryOptions.Default
  ): Future[ConversationalQuery.Result] = {
    convert(ops.queryAsync(prompt, ConversationalQuery.toCore(keyspaces), options.toCore))
      .map(result => convert(result))
  }

  /** Begins a new multi-turn chat, on a query node selected by the SDK.
    *
    * Any model and credential in the options are used for all operations on the returned `AsyncChat`.  They are
    * captured when this is called, so they are not affected by later changes, including to mutable values in
    * [[ConversationalQuery.ModelOptions.raw]].
    *
    * This does not check the model configuration or credential with the model provider.  Problems with them are
    * reported by later chat operations.
    *
    * Save the returned chat's [[AsyncConversationalQuery.AsyncChat.handle]] to continue the chat later.
    *
    * @param keyspaces the keyspaces the query service may use.  Must not be empty.  Use [[ConversationalQuery.Keyspace.fromCollection]]
    *                  to get the keyspace of a `Collection`
    * @param options   any options - see [[ConversationalQuery.BeginChatOptions]] for documentation
    *
    * @return a `Future` containing a `Success(AsyncChat)` if successful, else a `Failure`
    */
  def beginChat(
      keyspaces: Seq[Keyspace],
      options: BeginChatOptions = BeginChatOptions.Default
  ): Future[AsyncChat] = {
    Future
      .fromTry(Try(ModelInputs.from(options.model, options.credential)))
      .flatMap(inputs =>
        convert(ops.beginChatAsync(ConversationalQuery.toCore(keyspaces), options.toCore(inputs)))
          .map(result =>
            new AsyncChat(ops, new CoreChatState(result.chatId, result.ownerNodeUuid), inputs)
          )
      )
  }

  /** Begins a new multi-turn chat, on a query node selected by the SDK.
    *
    * A convenience overload, equivalent to providing the model and credential with
    * [[ConversationalQuery.BeginChatOptions]].
    *
    * @param keyspaces  the keyspaces the query service may use.  Must not be empty.  Use [[ConversationalQuery.Keyspace.fromCollection]]
    *                  to get the keyspace of a `Collection`
    * @param model      the model configuration for the returned `AsyncChat`.  It is not sent with this request
    * @param credential the model credential for the returned `AsyncChat`.  It is not sent with this request
    *
    * @return a `Future` containing a `Success(AsyncChat)` if successful, else a `Failure`
    */
  def beginChat(
      keyspaces: Seq[Keyspace],
      model: ModelOptions,
      credential: ModelCredential
  ): Future[AsyncChat] =
    beginChat(keyspaces, BeginChatOptions().model(model).credential(credential))

  /** Creates an `AsyncChat` from a previously saved [[ConversationalQuery.Chat.Handle]], to continue that chat.
    *
    * This is a local operation and performs no server I/O.  In particular, it does not resume a paused chat: use
    * [[AsyncConversationalQuery.AsyncChat.resume]] for that.
    *
    * Crucial: The returned `Chat` takes its model and credential only from the options.  It does not use
    * the model and credentials that were previously provided.  They are captured when this is called.
    *
    * This does not check the model configuration or credential with the model provider.  Problems with them are
    * reported by later chat operations.
    *
    * @param handle  the handle of the chat to continue
    * @param options any options - see [[ConversationalQuery.AttachChatOptions]] for documentation
    *
    * @return a `Try` containing a `Success(AsyncChat)`, else a `Failure(InvalidArgumentException)` if the model
    *         options are not supported with the credential
    */
  def attachChat(
      handle: Chat.Handle,
      options: AttachChatOptions = AttachChatOptions.Default
  ): Try[AsyncChat] =
    options.toModelInputs.map(inputs => new AsyncChat(ops, handle.toCoreChatState, inputs))

  /** Creates an `AsyncChat` from a previously saved [[ConversationalQuery.Chat.Handle]], to continue that chat.
    *
    * A convenience overload, equivalent to providing the model and credential with
    * [[ConversationalQuery.AttachChatOptions]].
    *
    * This is a local operation and performs no server I/O.  In particular, it does not resume a paused chat: use
    * [[AsyncConversationalQuery.AsyncChat.resume]] for that.
    *
    * @param handle     the handle of the chat to continue
    * @param model      the model configuration for the returned `AsyncChat`
    * @param credential the model credential for the returned `AsyncChat`
    *
    * @return a `Try` containing a `Success(AsyncChat)`, else a `Failure(InvalidArgumentException)` if the model
    *         options are not supported with the credential
    */
  def attachChat(
      handle: Chat.Handle,
      model: ModelOptions,
      credential: ModelCredential
  ): Try[AsyncChat] =
    attachChat(handle, AttachChatOptions().model(model).credential(credential))
}

object AsyncConversationalQuery {

  /** The asynchronous version of [[ConversationalQuery.Chat]], returning `Future`s.
    *
    * Created with [[AsyncConversationalQuery.beginChat]] or [[AsyncConversationalQuery.attachChat]].
    *
    * See [[ConversationalQuery.Chat]] for how chats are routed, and how to continue a chat elsewhere.
    *
    * This object is thread-safe, but concurrent operations may run in any order.  Applications must serialize `pause`,
    * `resume` and `end` operations on the same chat, including across chat instances, and any other operations whose
    * order matters.
    *
    * `ask`, `pause`, `resume` and `end` report all failures, including invalid arguments, through the returned `Future`.
    */
  class AsyncChat private[scala] (
      private val ops: CoreConversationalQueryOps,
      private val state: CoreChatState,
      private val inputs: ModelInputs
  )(implicit ec: ExecutionContext) {

    /** Sends a natural-language prompt as the next turn of this chat.  The query service generates a statement and,
      * unless disabled with [[ConversationalQuery.Chat.AskOptions.execute]], may execute it.
      *
      * @param prompt  the natural-language prompt
      * @param options any options - see [[ConversationalQuery.Chat.AskOptions]] for documentation
      *
      * @return a `Future` containing a `Success(ConversationalQuery.Result)` (which includes any generated
      *         statement and returned rows) if successful, else a `Failure`
      */
    def ask(
        prompt: String,
        options: Chat.AskOptions = Chat.AskOptions.Default
    ): Future[ConversationalQuery.Result] = {
      convert(ops.askAsync(state, prompt, options.toCore(inputs)))
        .map(result => convert(result))
    }

    /** Pauses this chat, so the query service persists it until it is resumed or expires.
      *
      * Pausing and resuming have server prerequisites, including the server edition and metadata storage; see the
      * Couchbase Server documentation.
      *
      * The query service may use the model to summarize the conversation first; see
      * [[ConversationalQuery.Chat.PauseOptions.summarize]].
      *
      * @param options any options - see [[ConversationalQuery.Chat.PauseOptions]] for documentation
      *
      * @return a `Future` containing a `Success(MetaData)` if successful, else a `Failure`
      */
    def pause(
        options: Chat.PauseOptions = Chat.PauseOptions.Default
    ): Future[MetaData] = {
      convert(ops.pauseAsync(state, options.toCore(inputs)))
        .map(result => convert(result))
    }

    /** Resumes this chat, restoring it to a live state on a query node.
      *
      * Pausing and resuming have server prerequisites, including the server edition and metadata storage; see the
      * Couchbase Server documentation.
      *
      * @param options any options - see [[ConversationalQuery.Chat.ResumeOptions]] for documentation
      *
      * @return a `Future` containing a `Success(MetaData)` if successful, else a `Failure`
      */
    def resume(
        options: Chat.ResumeOptions = Chat.ResumeOptions.Default
    ): Future[MetaData] = {
      convert(ops.resumeAsync(state, options.toCore))
        .map(result => convert(result))
    }

    /** Ends this chat.
      *
      * This does not delete a paused chat - that must be resumed first.
      *
      * After this succeeds, this `AsyncChat` is closed, and further operations on it fail with
      * `InvalidArgumentException`.  A previously saved handle can still be attached, but cannot continue the chat.
      *
      * @param options any options - see [[ConversationalQuery.Chat.EndOptions]] for documentation
      *
      * @return a `Future` containing a `Success(MetaData)` if successful, else a `Failure`
      */
    def end(
        options: Chat.EndOptions = Chat.EndOptions.Default
    ): Future[MetaData] = {
      convert(ops.endAsync(state, options.toCore))
        .map(result => convert(result))
    }

    /** Returns a snapshot of this chat's current handle, which can be saved and later passed to
      * [[AsyncConversationalQuery.attachChat]] or [[ConversationalQuery.attachChat]] to continue the chat.
      *
      * Note that it is a snapshot in time.
      *
      * This is a local operation.
      *
      * @return a `Try` containing a `Success(Chat.Handle)`, else a `Failure(InvalidArgumentException)` if this chat
      *         has been ended
      */
    def handle(): Try[Chat.Handle] = Chat.Handle.snapshot(state)
  }
}
