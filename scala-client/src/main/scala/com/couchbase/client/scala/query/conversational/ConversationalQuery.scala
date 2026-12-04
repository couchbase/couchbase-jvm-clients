package com.couchbase.client.scala.query.conversational

import com.couchbase.client.core.CoreKeyspace
import com.couchbase.client.core.api.query.{
  CoreAskOptions,
  CoreBeginChatOptions,
  CoreChatState,
  CoreConversationalQueryOps,
  CoreConversationalQueryOptions,
  CoreConversationalQueryOutput,
  CoreModelCredential,
  CoreModelOptions,
  CorePauseOptions,
  CoreQueryProfile,
  CoreQueryScanConsistency
}
import com.couchbase.client.core.api.shared.CoreMutationState
import com.couchbase.client.core.cnc.RequestSpan
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode
import com.couchbase.client.core.endpoint.http.CoreCommonOptions
import com.couchbase.client.core.error.{FeatureNotAvailableException, InvalidArgumentException}
import com.couchbase.client.core.msg.query.QueryChunkRow
import com.couchbase.client.core.protostellar.query.ProtostellarCoreConversationalQueryOps
import com.couchbase.client.core.retry.RetryStrategy
import com.couchbase.client.core.util.Validators.{notNull, notNullOrEmpty}
import com.couchbase.client.scala.Collection
import com.couchbase.client.scala.codec.JsonDeserializer
import com.couchbase.client.scala.json.JsonObject
import com.couchbase.client.scala.query.{
  QueryMetrics,
  QueryProfile,
  QueryScanConsistency,
  QueryStatus,
  QueryWarning
}
import com.couchbase.client.scala.transformers.JacksonTransformers
import com.couchbase.client.scala.util.CoreCommonConverters.convert
import com.couchbase.client.scala.util.{DurationConversions, RowTraversalUtil}
import com.couchbase.client.scala.util.DurationConversions._

import java.{lang, time}
import java.util.Locale
import scala.compat.java8.OptionConverters._
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** Provides conversational query: submitting natural-language prompts to the query service, which generates statements
  * and can execute them.
  *
  * Supports both one-shot queries, with [[query]], and multi-turn chats, with [[beginChat]] and [[attachChat]].
  *
  * Conversational query is not supported with `couchbase2://` connections.  Chats are additionally not supported on
  * Capella Private Link.
  *
  * Obtained with `Cluster.conversationalQuery()`.
  */
class ConversationalQuery private[scala] (private val ops: CoreConversationalQueryOps) {
  import ConversationalQuery._

  /** Performs a one-shot conversational query: the query service generates a statement from the prompt and, unless
    * disabled with [[ConversationalQuery.QueryOptions.execute]], may execute it.
    *
    * @param prompt    the natural-language prompt
    * @param keyspaces the keyspaces the query service may use.  Must not be empty.  Use [[ConversationalQuery.Keyspace.fromCollection]]
    *                  to get the keyspace of a `Collection`
    * @param options   any options - see [[ConversationalQuery.QueryOptions]] for documentation
    *
    * @return a `Try` containing a `Success(Result)` (which includes any generated statement and
    *         returned rows) if successful, else a `Failure`
    */
  def query(
      prompt: String,
      keyspaces: Seq[Keyspace],
      options: QueryOptions = QueryOptions.Default
  ): Try[Result] = {
    Try(ops.queryBlocking(prompt, toCore(keyspaces), options.toCore))
      .map(result => convert(result))
  }

  /** Begins a new multi-turn chat, on a query node selected by the SDK.
    *
    * Any model and credential in the options are used for all operations on the returned `Chat`.
    *
    * @param keyspaces the keyspaces the query service may use.  Must not be empty.  Use [[ConversationalQuery.Keyspace.fromCollection]]
    *                  to get the keyspace of a `Collection`
    * @param options   any options - see [[ConversationalQuery.BeginChatOptions]] for documentation
    *
    * @return a `Try` containing a `Success(Chat)` if successful, else a `Failure`
    */
  def beginChat(
      keyspaces: Seq[Keyspace],
      options: BeginChatOptions = BeginChatOptions.Default
  ): Try[Chat] = {
    Try(ops.beginChatBlocking(toCore(keyspaces), options.toCore))
      .map(result =>
        new Chat(
          ops,
          new CoreChatState(result.chatId, result.ownerNodeUuid),
          options.model,
          options.credential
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
    * @param model      the model configuration for the returned `Chat`.
    * @param credential the model credential for the returned `Chat`.
    *
    * @return a `Try` containing a `Success(Chat)` if successful, else a `Failure`
    */
  def beginChat(
      keyspaces: Seq[Keyspace],
      model: ModelOptions,
      credential: ModelCredential
  ): Try[Chat] =
    beginChat(keyspaces, BeginChatOptions().model(model).credential(credential))

  /** Creates a `Chat` from a previously saved [[ConversationalQuery.Chat.Handle]], to continue that chat.
    *
    * This is a local operation and performs no server I/O.  In particular, it does not resume a paused chat: use
    * [[ConversationalQuery.Chat.resume]] for that.
    *
    * Crucial: The returned `Chat` takes its model and credential only from the options.  It does not use
    * the model and credentials that were previously provided.
    *
    * @param handle  the handle of the chat to continue
    * @param options any options - see [[ConversationalQuery.AttachChatOptions]] for documentation
    *
    * @return a `Try` containing a `Success(Chat)`, else a `Failure(InvalidArgumentException)` if the model options
    *         are not supported with the credential
    */
  def attachChat(
      handle: Chat.Handle,
      options: AttachChatOptions = AttachChatOptions.Default
  ): Try[Chat] =
    options.validate.map(_ =>
      new Chat(
        ops,
        new CoreChatState(handle.chatId, handle.nodeUuid.orNull),
        options.model,
        options.credential
      )
    )

  /** Creates a `Chat` from a previously saved [[ConversationalQuery.Chat.Handle]], to continue that chat.
    *
    * A convenience overload, equivalent to providing the model and credential with
    * [[ConversationalQuery.AttachChatOptions]].
    *
    * This is a local operation and performs no server I/O.  In particular, it does not resume a paused chat: use
    * [[ConversationalQuery.Chat.resume]] for that.
    *
    * @param handle     the handle of the chat to continue
    * @param model      the model configuration for the returned `Chat`
    * @param credential the model credential for the returned `Chat`
    *
    * @return a `Try` containing a `Success(Chat)`, else a `Failure(InvalidArgumentException)` if the model options
    *         are not supported with the credential
    */
  def attachChat(handle: Chat.Handle, model: ModelOptions, credential: ModelCredential): Try[Chat] =
    attachChat(handle, AttachChatOptions().model(model).credential(credential))
}

object ConversationalQuery {

  private[scala] def requireSupported(ops: CoreConversationalQueryOps): Unit = {
    if (ops.isInstanceOf[ProtostellarCoreConversationalQueryOps]) {
      throw new FeatureNotAvailableException(
        "Conversational query cannot be used together with couchbase2://"
      )
    }
  }

  private def commonOptions(
      timeout: Option[Duration],
      retryStrategy: Option[RetryStrategy],
      parentSpan: Option[RequestSpan]
  ): CoreCommonOptions =
    CoreCommonOptions.ofOptional(
      timeout.map(v => DurationConversions.scalaDurationToJava(v)).asJava,
      retryStrategy.asJava,
      parentSpan.asJava
    )

  private[scala] def toCore(keyspaces: Seq[Keyspace]): java.util.List[CoreKeyspace] = {
    notNull(keyspaces, "Keyspaces")
    keyspaces.map(k => notNull(k, "Keyspace").toCore).asJava
  }

  /** A collection that conversational query may use, identified by its bucket, scope and collection names.
    *
    * Unlike a `Collection`, creating a keyspace does not require opening the bucket.
    *
    * @param bucket     the name of the bucket
    * @param scope      the name of the scope
    * @param collection the name of the collection
    */
  case class Keyspace(bucket: String, scope: String, collection: String) {
    private[scala] def toCore: CoreKeyspace = {
      notNullOrEmpty(bucket, "Bucket name")
      notNullOrEmpty(scope, "Scope name")
      notNullOrEmpty(collection, "Collection name")
      new CoreKeyspace(bucket, scope, collection)
    }
  }

  object Keyspace {

    /** Returns the keyspace of the given collection. */
    def fromCollection(collection: Collection): Keyspace = {
      val keyspace = collection.async.keyspace
      Keyspace(keyspace.bucket, keyspace.scope, keyspace.collection)
    }
  }

  /** Customize the execution of a one-shot conversational query. */
  case class QueryOptions(
      private[scala] val model: Option[ModelOptions] = None,
      private[scala] val credential: Option[ModelCredential] = None,
      private[scala] val hint: Option[String] = None,
      private[scala] val execute: Option[Boolean] = None,
      private[scala] val output: Option[Output] = None,
      private[scala] val useKnowledge: Option[Boolean] = None,
      private[scala] val scanConsistency: Option[QueryScanConsistency] = None,
      private[scala] val useReplica: Option[Boolean] = None,
      private[scala] val clientContextId: Option[String] = None,
      private[scala] val metrics: Option[Boolean] = None,
      private[scala] val profile: Option[QueryProfile] = None,
      private[scala] val timeout: Option[Duration] = None,
      private[scala] val rawParameters: Option[Map[String, Any]] = None,
      private[scala] val retryStrategy: Option[RetryStrategy] = None,
      private[scala] val parentSpan: Option[RequestSpan] = None
  ) {

    /** Sets the model configuration for this request.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def model(value: ModelOptions): QueryOptions = copy(model = Some(value))

    /** Sets the credential the query service uses to authenticate with the model provider.
      *
      * This is separate from Couchbase authentication.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def credential(value: ModelCredential): QueryOptions =
      copy(credential = Some(value))

    /** Provides an additional hint to the model.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def hint(value: String): QueryOptions = copy(hint = Some(value))

    /** Controls whether the query service executes the generated statement.
      *
      * Note that `execute(true)` does not guarantee execution.  To determine whether the statement was executed,
      * enable [[metrics]] and inspect [[MetaData.generatedStatementExecuted]].
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def execute(value: Boolean): QueryOptions = copy(execute = Some(value))

    /** Sets the type of statement to generate.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def output(value: Output): QueryOptions =
      copy(output = Some(value))

    /** Controls whether the query service uses its configured Knowledge entries.  If unset, the query service's
      * default applies, which is currently false.
      *
      * Knowledge entries are managed with ordinary query statements.  Their content may be sent to the model provider,
      * so do not store secrets in them.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def useKnowledge(value: Boolean): QueryOptions = copy(useKnowledge = Some(value))

    /** Scan consistency for any executed statement.
      *
      * A scan wait can be provided with `QueryScanConsistency.RequestPlus(Some(scanWait))`.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def scanConsistency(value: QueryScanConsistency): QueryOptions =
      copy(scanConsistency = Some(value))

    /** Tells the query engine that replicas can be used.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def useReplica(value: Boolean): QueryOptions = copy(useReplica = Some(value))

    /** Adds a client context ID to the request, that will be sent back in the response, allowing clients
      * to meaningfully trace requests/responses when many are exchanged.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def clientContextId(value: String): QueryOptions =
      copy(clientContextId = Some(value))

    /** Controls whether metrics are returned by the server.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def metrics(value: Boolean): QueryOptions = copy(metrics = Some(value))

    /** Set the profiling information level for query execution.  It can be retrieved with
      * [[MetaData.profileAs]].
      *
      * This is an Enterprise Edition feature.  On Community Edition the parameter will be accepted, but no profiling
      * information returned.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def profile(value: QueryProfile): QueryOptions = copy(profile = Some(value))

    /** Sets a maximum timeout for processing.
      *
      * Note that a timeout reported by the SDK does not guarantee that the query service has stopped processing the
      * request.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def timeout(value: Duration): QueryOptions = copy(timeout = Some(value))

    /** Sets the parent `RequestSpan`.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def parentSpan(value: RequestSpan): QueryOptions = copy(parentSpan = Some(value))

    /** Sets what retry strategy to use if the operation fails.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def retryStrategy(value: RetryStrategy): QueryOptions = copy(retryStrategy = Some(value))

    /** Allows providing custom query request parameters, for advanced usage.
      *
      * Note that the values will be passed through a JSON encoder, so do not provide already encoded JSON as the value. If
      * you want to pass objects or arrays, you can use `JsonObject` and `JsonArray` respectively.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def rawParameters(value: Map[String, Any]): QueryOptions =
      copy(rawParameters = Some(value))

    private[scala] def toCore: CoreConversationalQueryOptions = {
      val x = this

      val common = commonOptions(timeout, retryStrategy, parentSpan)

      new CoreConversationalQueryOptions {
        override def model(): CoreModelOptions = x.model.map(_.toCore).orNull

        override def credential(): CoreModelCredential = x.credential.map(convert).orNull

        override def hint(): String = x.hint.orNull

        override def execute(): lang.Boolean = x.execute.map(Boolean.box).orNull

        override def output(): CoreConversationalQueryOutput = x.output.map(convert).orNull

        override def useKnowledge(): lang.Boolean = x.useKnowledge.map(Boolean.box).orNull

        override def scanConsistency(): CoreQueryScanConsistency = x.scanConsistency match {
          case Some(_: QueryScanConsistency.RequestPlus) => CoreQueryScanConsistency.REQUEST_PLUS
          case Some(QueryScanConsistency.NotBounded)     => CoreQueryScanConsistency.NOT_BOUNDED
          case _                                         => null
        }

        override def consistentWith(): CoreMutationState = x.scanConsistency match {
          case Some(QueryScanConsistency.ConsistentWith(cw)) =>
            new CoreMutationState(cw.tokens.asJava)
          case _ => null
        }

        override def scanWait(): time.Duration = x.scanConsistency match {
          case Some(QueryScanConsistency.RequestPlus(Some(scanWait))) => scanWait
          case _                                                      => null
        }

        override def useReplica(): lang.Boolean = x.useReplica.map(Boolean.box).orNull

        override def clientContextId(): String = x.clientContextId.orNull

        override def metrics(): lang.Boolean = x.metrics.map(Boolean.box).orNull

        override def profile(): CoreQueryProfile = x.profile match {
          case Some(QueryProfile.Off)     => CoreQueryProfile.OFF
          case Some(QueryProfile.Phases)  => CoreQueryProfile.PHASES
          case Some(QueryProfile.Timings) => CoreQueryProfile.TIMINGS
          case _                          => null
        }

        override def raw(): JsonNode = x.rawParameters match {
          case Some(value) =>
            JacksonTransformers.MAPPER.convertValue(value.asJava, classOf[ObjectNode])
          case _ => null
        }

        override def commonOptions(): CoreCommonOptions = common
      }
    }
  }

  object QueryOptions {
    val Default = QueryOptions()
  }

  /** The results of a conversational query, or of a `Chat.ask`.
    *
    * @param rows               any rows returned from executing the generated statement
    * @param metaData           any additional information related to the request
    * @param generatedStatement the statement generated by the query service, if one was returned
    *
    * @define SupportedTypes The rows can be converted into the user's desired type.  This can be any type for which an
    *                        implicit `JsonDeserializer[T]` can be found, and can include `JsonObject`, a case class, String,
    *                        or one of a number of supported third-party JSON libraries; see
    *                        [[https://docs.couchbase.com/scala-sdk/current/howtos/json.html these JSON docs]] for a full list
    */
  case class Result(
      private[scala] val rows: Seq[QueryChunkRow],
      metaData: MetaData,
      generatedStatement: Option[String]
  ) {

    /** Returns a collection of any returned rows.  All rows are buffered from the query service first.
      *
      * $SupportedTypes
      */
    def rowsAs[T](implicit deserializer: JsonDeserializer[T]): Try[collection.Seq[T]] = {
      RowTraversalUtil.traverse(rows.iterator.map(row => {
        deserializer.deserialize(row.data())
      }))
    }
  }

  /** Additional information returned by the query service for a conversational query request, aside from any rows and
    * errors.
    *
    * @param requestId                     the request identifier string of the request
    * @param clientContextId               the client context id of the request
    * @param status                        the status returned from the query service
    * @param warnings                      any warnings returned from the query service
    * @param metrics                       metrics related to the request, if they were enabled
    * @param requestTokens                 model token usage for this request, if returned
    * @param chatTokens                    cumulative model token usage for the chat, if returned
    * @param naturalLanguageProcessingTime time spent on natural-language processing, if returned
    * @param generatedStatementExecuted    whether the generated statement was executed, if returned.  Requires metrics
    *                                      to be enabled
    */
  case class MetaData(
      requestId: String,
      clientContextId: String,
      status: QueryStatus,
      warnings: collection.Seq[QueryWarning],
      metrics: Option[QueryMetrics],
      requestTokens: Option[TokenUsage],
      chatTokens: Option[TokenUsage],
      naturalLanguageProcessingTime: Option[Duration],
      generatedStatementExecuted: Option[Boolean],
      private val _profileContent: Option[Array[Byte]]
  ) {

    /** Return the profile content, converted into the application's preferred representation.
      *
      * Note a profile must first be requested with [[QueryOptions.profile]] or
      * [[ConversationalQuery.Chat.AskOptions.profile]].
      *
      * @tparam T any supported type; see [[https://docs.couchbase.com/scala-sdk/current/howtos/json.html these JSON docs]] for a full list
      */
    def profileAs[T](implicit deserializer: JsonDeserializer[T]): Try[T] = {
      _profileContent match {
        case Some(content) => deserializer.deserialize(content)
        case _             => Failure(new IllegalArgumentException("No profile is available"))
      }
    }
  }

  /** Model token usage, as reported by the query service.
    *
    * Each counter is exactly as returned, and is absent if the query service did not return it.
    *
    * @param promptTokens     the number of prompt tokens
    * @param completionTokens the number of completion tokens
    * @param totalTokens      the total number of tokens
    */
  case class TokenUsage(
      promptTokens: Option[Int],
      completionTokens: Option[Int],
      totalTokens: Option[Int]
  )

  /** The type of statement the query service should generate from a natural-language prompt. */
  sealed trait Output

  object Output {

    /** Generate a SQL++ statement. */
    case object Sqlpp extends Output

    /** Generate a SQL++ statement that uses Full-Text Search. */
    case object FtsSqlpp extends Output

    /** Generate a JavaScript user-defined function.
      *
      * Creating the function requires a separate, ordinary query request.
      */
    case object JsUdf extends Output
  }

  /** Configures the model the query service uses for natural-language processing.
    *
    * Unset options are not sent, so the query service uses its own defaults for them.  Set options are sent as
    * supplied.
    *
    * With a [[ModelCredential.Capella]] credential, only `provider` and `name` are supported, and supplying any other
    * option will fail the operation.
    */
  case class ModelOptions(
      private[scala] val provider: Option[String] = None,
      private[scala] val name: Option[String] = None,
      private[scala] val endpoint: Option[String] = None,
      private[scala] val outputTokenLimit: Option[Int] = None,
      private[scala] val moderation: Option[Boolean] = None,
      private[scala] val raw: Option[Map[String, Any]] = None
  ) {

    /** Sets the model provider.  This is sent as supplied and not validated by the SDK.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def provider(value: String): ModelOptions = copy(provider = Some(value))

    /** Sets the model name.  This is sent as supplied and not validated by the SDK.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def name(value: String): ModelOptions = copy(name = Some(value))

    /** Sets a provider-specific endpoint URL.  An explicit endpoint can be used without a model credential.
      *
      * Not supported with [[ModelCredential.Capella]].
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def endpoint(value: String): ModelOptions = copy(endpoint = Some(value))

    /** Sets the maximum number of tokens the model may output.
      *
      * Not supported with [[ModelCredential.Capella]].
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def outputTokenLimit(value: Int): ModelOptions = copy(outputTokenLimit = Some(value))

    /** Sets whether provider moderation is enabled.
      *
      * Not supported with [[ModelCredential.Capella]].
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def moderation(value: Boolean): ModelOptions = copy(moderation = Some(value))

    /** Allows providing additional model configuration, for advanced usage and forward-compatibility.
      *
      * Values may be any JSON value.  If an entry conflicts with a typed option set on this object, the typed option
      * takes precedence.
      *
      * Credentials must be supplied with [[ModelCredential]]: `cred_id` and `api_key` entries (compared
      * case-insensitively) will fail the operation.
      *
      * Not supported with [[ModelCredential.Capella]].
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def raw(value: Map[String, Any]): ModelOptions = copy(raw = Some(value))

    // raw may contain secrets.
    override def toString: String =
      s"ModelOptions($provider,$name,$endpoint,$outputTokenLimit,$moderation,${raw.map(_ =>
          "<redacted>"
        )})"

    private[scala] def toCore: CoreModelOptions =
      new CoreModelOptions(
        provider.orNull,
        name.orNull,
        endpoint.orNull,
        outputTokenLimit.map(Int.box).orNull,
        moderation.map(Boolean.box).orNull,
        raw.map(v => JacksonTransformers.MAPPER.convertValue(v.asJava, classOf[ObjectNode])).orNull
      )
  }

  /** The credential the query service uses to authenticate with the model provider.
    *
    * This is separate from Couchbase authentication.
    */
  sealed trait ModelCredential

  object ModelCredential {

    /** Authenticates via Capella.
      *
      * @param email          a Capella account email
      * @param password       a Capella account password
      * @param organizationId a Capella organization id
      */
    case class Capella(email: String, password: String, organizationId: String)
        extends ModelCredential {
      override def toString: String = s"Capella(<redacted>)"
    }

    /** Uses a credential previously stored in the query service, directly with the model provider.
      *
      * @param credentialName the name of the stored credential
      */
    case class CredentialStore(credentialName: String) extends ModelCredential

    /** Uses an API key, directly with the model provider.
      *
      * @param key the API key
      */
    case class ApiKey(key: String) extends ModelCredential {
      override def toString: String = "ApiKey(<redacted>)"
    }
  }

  /** Customize a [[ConversationalQuery.beginChat]] operation. */
  case class BeginChatOptions(
      private[scala] val model: Option[ModelOptions] = None,
      private[scala] val credential: Option[ModelCredential] = None,
      private[scala] val inactivityTimeout: Option[Duration] = None,
      private[scala] val useKnowledge: Option[Boolean] = None,
      private[scala] val timeout: Option[Duration] = None,
      private[scala] val retryStrategy: Option[RetryStrategy] = None,
      private[scala] val parentSpan: Option[RequestSpan] = None
  ) {

    /** Sets the model configuration used for all operations on the returned `Chat`.
      *
      * It is not sent with the begin request itself.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def model(value: ModelOptions): BeginChatOptions = copy(model = Some(value))

    /** Sets the model credential used for all operations on the returned `Chat`.
      *
      * It is not sent with the begin request itself.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def credential(value: ModelCredential): BeginChatOptions = copy(credential = Some(value))

    /** Sets how long the chat may be inactive before the query service expires it.
      *
      * The query service accepts whole seconds; the SDK rounds up any fraction of a second.
      *
      * The query service's default and minimum are currently one hour.  The SDK does not check the minimum; the query
      * service rejects a smaller value, and the operation then fails with `InvalidArgumentException`.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def inactivityTimeout(value: Duration): BeginChatOptions = copy(inactivityTimeout = Some(value))

    /** Controls whether the query service uses its configured Knowledge entries for this chat.  If unset, the query
      * service's default applies, which is currently false.
      *
      * Knowledge entries are managed with ordinary query statements.  Their content may be sent to the model provider,
      * so do not store secrets in them.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def useKnowledge(value: Boolean): BeginChatOptions = copy(useKnowledge = Some(value))

    /** Sets a maximum timeout for processing.
      *
      * Note that a timeout reported by the SDK does not guarantee that the query service has stopped processing the
      * request.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def timeout(value: Duration): BeginChatOptions = copy(timeout = Some(value))

    /** Sets the parent `RequestSpan`.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def parentSpan(value: RequestSpan): BeginChatOptions = copy(parentSpan = Some(value))

    /** Sets what retry strategy to use if the operation fails.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def retryStrategy(value: RetryStrategy): BeginChatOptions = copy(retryStrategy = Some(value))

    private[scala] def toCore: CoreBeginChatOptions = {
      val x = this

      val common = commonOptions(timeout, retryStrategy, parentSpan)

      new CoreBeginChatOptions {
        override def model(): CoreModelOptions = x.model.map(_.toCore).orNull

        override def credential(): CoreModelCredential = x.credential.map(convert).orNull

        override def inactivityTimeout(): time.Duration =
          x.inactivityTimeout.map(v => DurationConversions.scalaDurationToJava(v)).orNull

        override def useKnowledge(): java.lang.Boolean = x.useKnowledge.map(Boolean.box).orNull

        override def commonOptions(): CoreCommonOptions = common
      }
    }
  }

  object BeginChatOptions {
    val Default = BeginChatOptions()
  }

  /** Customize a [[ConversationalQuery.attachChat]] operation. */
  case class AttachChatOptions(
      private[scala] val model: Option[ModelOptions] = None,
      private[scala] val credential: Option[ModelCredential] = None
  ) {

    /** Sets the model configuration used for all operations on the returned `Chat`.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def model(value: ModelOptions): AttachChatOptions = copy(model = Some(value))

    /** Sets the model credential used for all operations on the returned `Chat`.
      *
      * @return a copy of this with the change applied, for chaining.
      */
    def credential(value: ModelCredential): AttachChatOptions = copy(credential = Some(value))

    // The RFC requires checking the model inputs before attachChat returns, as BEGIN does.
    private[scala] def validate: Try[Unit] =
      Try(AttachChatOptions.validateModelInputs(model, credential))
  }

  object AttachChatOptions {
    val Default = AttachChatOptions()

    // TODO: Temporary copy of core's model input validation, which BEGIN uses.  Replace it with
    //  ClassicCoreConversationalQueryOps.validateModelInputs once that is available in core-io.
    //  This checks the Scala options directly, so empty strings and zero count as supplied (as they will in
    //  core-io), while an empty raw map counts as unset.
    private def validateModelInputs(
        model: Option[ModelOptions],
        credential: Option[ModelCredential]
    ): Unit = {
      val raw = model.flatMap(_.raw).filter(_.nonEmpty)

      raw.foreach(_.keys.foreach { name =>
        val lower = name.toLowerCase(Locale.ROOT)
        if (lower == "cred_id" || lower == "api_key") {
          throw InvalidArgumentException.fromMessage(
            "Model credentials must be provided with a model credential, not in raw model options: " + name
          )
        }
      })

      if (credential.exists(_.isInstanceOf[ModelCredential.Capella])) {
        model.foreach { m =>
          val unsupported = Seq(
            m.endpoint.map(_ => "endpoint"),
            m.outputTokenLimit.map(_ => "outputTokenLimit"),
            m.moderation.map(_ => "moderation"),
            raw.map(_ => "raw")
          ).flatten
          if (unsupported.nonEmpty) {
            throw InvalidArgumentException.fromMessage(
              "These model options are not supported with a Capella model credential: " +
                unsupported.mkString("[", ", ", "]")
            )
          }
        }
      }
    }
  }

  /** A multi-turn conversational query chat.
    *
    * Created with [[ConversationalQuery.beginChat]] or [[ConversationalQuery.attachChat]].
    *
    * Applications must serialize `pause`, `resume` and `end` operations on the same chat, including across `Chat`
    * instances.
    *
    * The model and credential are fixed when the `Chat` is created.  To use different ones with the same chat, create
    * a new `Chat` with `chat.handle().flatMap(handle => conversationalQuery.attachChat(handle, options))`.
    * With a [[ModelCredential.Capella]] credential, if an operation that uses the model sends neither a model provider
    * nor a model name, the query service may reuse the chat's previous provider and model.
    */
  class Chat private[scala] (
      private val ops: CoreConversationalQueryOps,
      private val state: CoreChatState,
      private val model: Option[ModelOptions],
      private val credential: Option[ModelCredential]
  ) {

    /** Sends a natural-language prompt as the next turn of this chat.  The query service generates a statement and,
      * unless disabled with [[Chat.AskOptions.execute]], may execute it.
      *
      * @param prompt  the natural-language prompt
      * @param options any options - see [[Chat.AskOptions]] for documentation
      *
      * @return a `Try` containing a `Success(Result)` (which includes any generated statement and
      *         returned rows) if successful, else a `Failure`
      */
    def ask(
        prompt: String,
        options: Chat.AskOptions = Chat.AskOptions.Default
    ): Try[Result] = {
      Try(ops.askBlocking(state, prompt, options.toCore(model, credential)))
        .map(result => convert(result))
    }

    /** Pauses this chat, so the query service persists it until it is resumed or expires.
      *
      * The query service may use the model to summarize the conversation first; see [[Chat.PauseOptions.summarize]].
      *
      * Pausing and resuming have server prerequisites, including the server edition and metadata storage; see the
      * Couchbase Server documentation.
      *
      * @param options any options - see [[Chat.PauseOptions]] for documentation
      *
      * @return a `Try` containing a `Success(MetaData)` if successful, else a `Failure`
      */
    def pause(
        options: Chat.PauseOptions = Chat.PauseOptions.Default
    ): Try[MetaData] = {
      Try(ops.pauseBlocking(state, options.toCore(model, credential)))
        .map(result => convert(result))
    }

    /** Resumes this chat, restoring it to a live state on a query node.
      *
      * This can be called even if the chat is believed to be live, since the SDK's routing information may be stale.
      *
      * Pausing and resuming have server prerequisites, including the server edition and metadata storage; see the
      * Couchbase Server documentation.
      *
      * @param options any options - see [[Chat.ResumeOptions]] for documentation
      *
      * @return a `Try` containing a `Success(MetaData)` if successful, else a `Failure`
      */
    def resume(
        options: Chat.ResumeOptions = Chat.ResumeOptions.Default
    ): Try[MetaData] = {
      Try(ops.resumeBlocking(state, options.toCore))
        .map(result => convert(result))
    }

    /** Ends this chat.
      *
      * This does not delete a paused chat, which must be resumed first.
      *
      * After this succeeds, this `Chat` is closed, and further operations on it fail with `InvalidArgumentException`.
      *
      * @param options any options - see [[Chat.EndOptions]] for documentation
      *
      * @return a `Try` containing a `Success(MetaData)` if successful, else a `Failure`
      */
    def end(
        options: Chat.EndOptions = Chat.EndOptions.Default
    ): Try[MetaData] = {
      Try(ops.endBlocking(state, options.toCore))
        .map(result => convert(result))
    }

    /** Returns a snapshot of this chat's current handle, which can be saved and later passed to
      * [[ConversationalQuery.attachChat]] to continue the chat.
      *
      * Note that it is a snapshot in time.
      *
      * @return a `Try` containing a `Success(Chat.Handle)`, else a `Failure(InvalidArgumentException)` if this `Chat`
      *         has been ended
      */
    def handle(): Try[Chat.Handle] = Chat.Handle.snapshot(state)
  }

  object Chat {

    /** An opaque, serializable snapshot of the client state needed to continue and route a chat.
      */
    case class Handle(
        private[scala] val nodeUuid: Option[String],
        private[scala] val chatId: String
    ) {

      /** Serializes this handle to JSON, so it can be later restored with [[Handle.fromJson]]. */
      def toJson(): String = {
        JsonObject.create.put("chatId", chatId).put("owner", nodeUuid.orNull).toString
      }
    }

    object Handle {

      private[scala] def snapshot(state: CoreChatState): Try[Handle] = {
        if (state.closed) {
          Failure(
            new InvalidArgumentException(
              "This chat has been ended, so cannot be used further",
              null,
              null
            )
          )
        } else {
          Success(Handle(Option(state.owner), state.chatId))
        }
      }

      /** Restores a handle previously serialized with [[Handle.toJson]].
        *
        * Fails with `InvalidArgumentException` if the handle is malformed.
        */
      def fromJson(json: String): Try[Handle] = {
        Try(JsonObject.fromJson(json)).flatMap(converted => {
          // Raw values, so fields of the wrong type are rejected rather than converted.
          def field(name: String): Option[Any] =
            if (converted != null && converted.containsKey(name)) Some(converted.get(name))
            else None

          // Both fields are required, but owner may be null (on a PAUSE-d chat, for instance).  Unrecognized fields are ignored.
          (field("chatId"), field("owner")) match {
            case (Some(chatId: String), Some(owner: String)) =>
              Success(Handle(Some(owner), chatId))
            case (Some(chatId: String), Some(null)) => Success(Handle(None, chatId))
            case _                                  =>
              Failure(new InvalidArgumentException(s"Malformed chat handle: $json", null, null))
          }
        })
      }
    }

    /** Customize a [[Chat.ask]] operation. */
    case class AskOptions(
        private[scala] val hint: Option[String] = None,
        private[scala] val execute: Option[Boolean] = None,
        private[scala] val output: Option[Output] = None,
        private[scala] val scanConsistency: Option[QueryScanConsistency] = None,
        private[scala] val useReplica: Option[Boolean] = None,
        private[scala] val clientContextId: Option[String] = None,
        private[scala] val metrics: Option[Boolean] = None,
        private[scala] val profile: Option[QueryProfile] = None,
        private[scala] val timeout: Option[Duration] = None,
        private[scala] val rawParameters: Option[Map[String, Any]] = None,
        private[scala] val retryStrategy: Option[RetryStrategy] = None,
        private[scala] val parentSpan: Option[RequestSpan] = None
    ) {

      /** Provides an additional hint to the model.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def hint(value: String): AskOptions = copy(hint = Some(value))

      /** Controls whether the query service executes the generated statement.
        *
        * Note that `execute(true)` does not guarantee execution.  To determine whether the statement was executed,
        * enable [[metrics]] and inspect [[MetaData.generatedStatementExecuted]].
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def execute(value: Boolean): AskOptions = copy(execute = Some(value))

      /** Sets the type of statement to generate.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def output(value: Output): AskOptions = copy(output = Some(value))

      /** Scan consistency for any executed statement.
        *
        * A scan wait can be provided with `QueryScanConsistency.RequestPlus(Some(scanWait))`.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def scanConsistency(value: QueryScanConsistency): AskOptions =
        copy(scanConsistency = Some(value))

      /** Tells the query engine that replicas can be used.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def useReplica(value: Boolean): AskOptions = copy(useReplica = Some(value))

      /** Adds a client context ID to the request, that will be sent back in the response, allowing clients
        * to meaningfully trace requests/responses when many are exchanged.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def clientContextId(value: String): AskOptions = copy(clientContextId = Some(value))

      /** Controls whether metrics are returned by the server.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def metrics(value: Boolean): AskOptions = copy(metrics = Some(value))

      /** Set the profiling information level for query execution.  It can be retrieved with
        * [[MetaData.profileAs]].
        *
        * This is an Enterprise Edition feature.  On Community Edition the parameter will be accepted, but no profiling
        * information returned.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def profile(value: QueryProfile): AskOptions = copy(profile = Some(value))

      /** Sets a maximum timeout for processing.
        *
        * Note that a timeout reported by the SDK does not guarantee that the query service has stopped processing the
        * request.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def timeout(value: Duration): AskOptions = copy(timeout = Some(value))

      /** Sets the parent `RequestSpan`.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def parentSpan(value: RequestSpan): AskOptions = copy(parentSpan = Some(value))

      /** Sets what retry strategy to use if the operation fails.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def retryStrategy(value: RetryStrategy): AskOptions = copy(retryStrategy = Some(value))

      /** Allows providing custom query request parameters, for advanced usage.
        *
        * Note that the values will be passed through a JSON encoder, so do not provide already encoded JSON as the
        * value. If you want to pass objects or arrays, you can use `JsonObject` and `JsonArray` respectively.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def rawParameters(value: Map[String, Any]): AskOptions = copy(rawParameters = Some(value))

      private[scala] def toCore(
          chatModel: Option[ModelOptions],
          chatCredential: Option[ModelCredential]
      ): CoreAskOptions = {
        QueryOptions(
          model = chatModel,
          credential = chatCredential,
          hint = hint,
          execute = execute,
          output = output,
          scanConsistency = scanConsistency,
          useReplica = useReplica,
          clientContextId = clientContextId,
          metrics = metrics,
          profile = profile,
          timeout = timeout,
          rawParameters = rawParameters,
          retryStrategy = retryStrategy,
          parentSpan = parentSpan
        ).toCore
      }
    }

    object AskOptions {
      val Default = AskOptions()
    }

    /** Customize a [[Chat.pause]] operation. */
    case class PauseOptions(
        private[scala] val summarize: Option[Boolean] = None,
        private[scala] val timeout: Option[Duration] = None,
        private[scala] val retryStrategy: Option[RetryStrategy] = None,
        private[scala] val parentSpan: Option[RequestSpan] = None
    ) {

      /** Controls whether the query service may summarize the conversation, using the model, before saving it.
        *
        * If unset or true, the model may be invoked.  If false, no model inputs are sent.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def summarize(value: Boolean): PauseOptions = copy(summarize = Some(value))

      /** Sets a maximum timeout for processing.
        *
        * Note that a timeout reported by the SDK does not guarantee that the query service has stopped processing the
        * request.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def timeout(value: Duration): PauseOptions = copy(timeout = Some(value))

      /** Sets the parent `RequestSpan`.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def parentSpan(value: RequestSpan): PauseOptions = copy(parentSpan = Some(value))

      /** Sets what retry strategy to use if the operation fails.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def retryStrategy(value: RetryStrategy): PauseOptions = copy(retryStrategy = Some(value))

      private[scala] def toCore(
          chatModel: Option[ModelOptions],
          chatCredential: Option[ModelCredential]
      ): CorePauseOptions = {
        val x      = this
        val common = commonOptions(timeout, retryStrategy, parentSpan)

        new CorePauseOptions {
          override def model(): CoreModelOptions = chatModel.map(_.toCore).orNull

          override def credential(): CoreModelCredential = chatCredential.map(convert).orNull

          override def summarize(): java.lang.Boolean = x.summarize.map(Boolean.box).orNull

          override def commonOptions(): CoreCommonOptions = common
        }
      }
    }

    object PauseOptions {
      val Default = PauseOptions()
    }

    /** Customize a [[Chat.resume]] operation. */
    case class ResumeOptions(
        private[scala] val timeout: Option[Duration] = None,
        private[scala] val retryStrategy: Option[RetryStrategy] = None,
        private[scala] val parentSpan: Option[RequestSpan] = None
    ) {

      /** Sets a maximum timeout for processing.
        *
        * Note that a timeout reported by the SDK does not guarantee that the query service has stopped processing the
        * request.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def timeout(value: Duration): ResumeOptions = copy(timeout = Some(value))

      /** Sets the parent `RequestSpan`.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def parentSpan(value: RequestSpan): ResumeOptions = copy(parentSpan = Some(value))

      /** Sets what retry strategy to use if the operation fails.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def retryStrategy(value: RetryStrategy): ResumeOptions = copy(retryStrategy = Some(value))

      private[scala] def toCore: CoreCommonOptions =
        commonOptions(timeout, retryStrategy, parentSpan)
    }

    object ResumeOptions {
      val Default = ResumeOptions()
    }

    /** Customize a [[Chat.end]] operation. */
    case class EndOptions(
        private[scala] val timeout: Option[Duration] = None,
        private[scala] val retryStrategy: Option[RetryStrategy] = None,
        private[scala] val parentSpan: Option[RequestSpan] = None
    ) {

      /** Sets a maximum timeout for processing.
        *
        * Note that a timeout reported by the SDK does not guarantee that the query service has stopped processing the
        * request.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def timeout(value: Duration): EndOptions = copy(timeout = Some(value))

      /** Sets the parent `RequestSpan`.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def parentSpan(value: RequestSpan): EndOptions = copy(parentSpan = Some(value))

      /** Sets what retry strategy to use if the operation fails.
        *
        * @return a copy of this with the change applied, for chaining.
        */
      def retryStrategy(value: RetryStrategy): EndOptions = copy(retryStrategy = Some(value))

      private[scala] def toCore: CoreCommonOptions =
        commonOptions(timeout, retryStrategy, parentSpan)
    }

    object EndOptions {
      val Default = EndOptions()
    }
  }
}
