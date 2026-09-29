use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::Arc,
};

use anyhow::Context;
use convex_sync_types::{
    AuthenticationToken,
    UdfPath,
    UserIdentityAttributes,
};
#[cfg(doc)]
use futures::Stream;
use futures::{
    future::{
        BoxFuture,
        Shared,
    },
    FutureExt,
    StreamExt,
};
use tokio::{
    sync::{
        broadcast,
        mpsc,
        oneshot,
        watch,
    },
    task::{
        AbortHandle,
        JoinError,
        JoinHandle,
    },
};
use tokio_stream::wrappers::BroadcastStream;
use url::Url;

pub use crate::base_client::AuthTokenFetcher;
#[cfg(doc)]
use crate::SubscriberId;
use crate::{
    base_client::{
        BaseConvexClient,
        OptimisticLocalStore,
        QueryResults,
    },
    client::{
        subscription::{
            QuerySetSubscription,
            QuerySubscription,
        },
        worker::{
            worker,
            ActionRequest,
            ClientRequest,
            MutationRequest,
            SubscribeRequest,
        },
    },
    sync::{
        web_socket_manager::WebSocketManager,
        SyncProtocol,
        WebSocketState,
    },
    value::Value,
    FunctionResult,
};

#[cfg(test)]
mod server_tests;
pub mod subscription;
mod worker;

const VERSION: Option<&str> = option_env!("CARGO_PKG_VERSION");

/// An observation from the client's background tasks.
///
/// Query results are delivered in protocol order without local coalescing. They
/// are consistent snapshots, not a record of every database transaction.
pub enum ClientEvent {
    /// A completed query-set transition received from the server. Its snapshot
    /// includes pending optimistic updates. Local changes alone emit no event.
    /// Pending subscriptions can have no result yet. Adding a subscriber to a
    /// cached query does not itself emit a transition.
    QueryResults(QueryResults),
    /// The transport connected or began connecting again. A connection alone
    /// does not mean that the query set has caught up.
    ConnectionState(WebSocketState),
    /// The client worker stopped, including cancellation or failure.
    Closed,
}

pub(crate) type ClientObserver = Arc<dyn Fn(ClientEvent) + Send + Sync>;

struct ClientWorker {
    shutdown: watch::Sender<bool>,
    abort: AbortHandle,
    closed: Shared<BoxFuture<'static, Result<(), Arc<JoinError>>>>,
}

impl ClientWorker {
    fn new(handle: JoinHandle<Result<(), JoinError>>, shutdown: watch::Sender<bool>) -> Self {
        let abort = handle.abort_handle();
        let closed = async move { handle.await.unwrap_or_else(Err).map_err(Arc::new) }
            .boxed()
            .shared();
        Self {
            shutdown,
            abort,
            closed,
        }
    }
}

impl Drop for ClientWorker {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

/// An asynchronous client to interact with a specific project to perform
/// mutations and manage query subscriptions using [`tokio`].
///
/// The Convex client requires a deployment url,
/// which can be found in the [dashboard](https://dashboard.convex.dev/) settings tab.
///
/// ```no_run
/// use convex::ConvexClient;
/// use futures::StreamExt;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
///     let mut sub = client.subscribe("listMessages", maplit::btreemap!{}).await?;
///     while let Some(result) = sub.next().await {
///         println!("{result:?}");
///     }
///     Ok(())
/// }
/// ```
///
/// The [`ConvexClient`] internally holds a connection and a [`tokio`]
/// background task to manage it. It is advised that you create one and
/// **reuse** it. You can safely clone with [`ConvexClient::clone()`] to share
/// the connection and outstanding subscriptions.
///
/// ## Examples
/// For example code, please refer to the examples directory.
pub struct ConvexClient {
    worker: Arc<ClientWorker>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
    watch_receiver: broadcast::Receiver<QueryResults>,
}

/// Clone the [`ConvexClient`], sharing the connection and outstanding
/// subscriptions.
impl Clone for ConvexClient {
    fn clone(&self) -> Self {
        Self {
            worker: self.worker.clone(),
            request_sender: self.request_sender.clone(),
            watch_receiver: self.watch_receiver.resubscribe(),
        }
    }
}

impl ConvexClient {
    /// Constructs a new client for communicating with `deployment_url`.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new(deployment_url: &str) -> anyhow::Result<Self> {
        ConvexClient::new_from_builder(ConvexClientBuilder::new(deployment_url)).await
    }

    #[doc(hidden)]
    pub async fn new_from_builder(builder: ConvexClientBuilder) -> anyhow::Result<Self> {
        let client_id = builder
            .client_id
            .unwrap_or_else(|| format!("rust-{}", VERSION.unwrap_or("unknown")));
        let ws_url = deployment_to_ws_url(builder.deployment_url.as_str().try_into()?)?;

        // Channels for the `listen` background thread
        let (response_sender, response_receiver) = mpsc::unbounded_channel();
        let (request_sender, request_receiver) = mpsc::unbounded_channel();

        // Listener for when each transaction completes
        let (watch_sender, watch_receiver) = broadcast::channel(1);

        let base_client = BaseConvexClient::new();

        let protocol = WebSocketManager::open(
            ws_url,
            response_sender,
            builder.on_state_change,
            client_id.as_str(),
            builder.observer.clone(),
        )
        .await?;

        let (shutdown, shutdown_receiver) = watch::channel(false);
        let listen_handle = tokio::spawn(worker(
            response_receiver,
            request_receiver,
            watch_sender,
            base_client,
            protocol,
            builder.observer,
            shutdown_receiver,
        ));
        let client = ConvexClient {
            worker: Arc::new(ClientWorker::new(listen_handle, shutdown)),
            request_sender,
            watch_receiver,
        };
        Ok(client)
    }

    /// Stop this shared client and wait for both background tasks to finish.
    ///
    /// This closes all clones and their subscriptions. Concurrent calls are
    /// allowed, and canceling a caller does not cancel shared shutdown. Streams
    /// can still yield already buffered results before ending. Dropping the
    /// last client requests cancellation without waiting. Closing cannot
    /// undo a mutation already submitted.
    ///
    /// Subsequent requests return errors. Auth setters retain their infallible
    /// signatures and panic when called after shutdown.
    pub async fn close(&self) -> anyhow::Result<()> {
        self.worker.shutdown.send_replace(true);
        self.worker.closed.clone().await.map_err(anyhow::Error::new)
    }

    /// Subscribe to the results of query `name` called with `args`.
    ///
    /// Returns a [`QuerySubscription`] which implements [`Stream`]<
    /// [`FunctionResult`]>. A new value appears on the stream each
    /// time the query function produces a new result.
    ///
    /// The subscription is automatically unsubscribed when it is dropped.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut sub = client.subscribe("listMessages", maplit::btreemap!{}).await?;
    /// while let Some(result) = sub.next().await {
    ///     println!("{result:?}");
    /// }
    /// # Ok(())
    /// # }
    pub async fn subscribe(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<QuerySubscription> {
        let (tx, rx) = oneshot::channel();

        let udf_path = name.parse()?;
        let request = SubscribeRequest { udf_path, args };

        self.send_request(ClientRequest::Subscribe(
            request,
            tx,
            self.request_sender.clone(),
        ))?;

        let res = rx.await?;
        Ok(res)
    }

    /// Make a oneshot request to a query `name` with `args`.
    ///
    /// Returns a [`FunctionResult`] representing the result of the query.
    ///
    /// This method is syntactic sugar for waiting for a single result on
    /// a subscription.
    /// It is equivalent to `client.subscribe(name,
    /// args).await?.next().unwrap()`
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.query("listMessages", maplit::btreemap!{}).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn query(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        self.subscribe(name, args)
            .await?
            .next()
            .await
            .ok_or_else(|| anyhow::anyhow!("Client closed before query completed"))
    }

    /// Perform a mutation `name` with `args` and return a future
    /// containing the return value of the mutation once it completes.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.mutation("sendMessage", maplit::btreemap!{
    ///     "body".into() => "Let it be.".into(),
    ///     "author".into() => "The Beatles".into(),
    /// }).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn mutation(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = MutationRequest {
            udf_path,
            args,
            optimistic_update: None,
        };

        self.send_request(ClientRequest::Mutation(request, tx))?;

        let res = rx.await??;
        Ok(res.await?)
    }

    /// Perform a mutation `name` with `args`, applying `optimistic_update` to
    /// local query results while the mutation is in flight, and return a
    /// future containing the return value of the mutation once it completes.
    ///
    /// The update is rolled back once the mutation's result is reflected in
    /// query results from the server, or when the mutation fails. It may be
    /// called multiple times: if new query results arrive while the mutation
    /// is in flight, the update is replayed on top of them.
    ///
    /// If the update returns an error on its first run, its writes are undone,
    /// the mutation isn't sent, and its error is returned. If it fails when
    /// replayed, it's dropped. The client doesn't catch panics. A panicking
    /// update is a bug: it ends the client's worker task, so this client and
    /// its clones stop working. The update runs on the client's
    /// background task, so it must be fast, must not block, and must not call
    /// back into the client. See [`OptimisticUpdate`](crate::OptimisticUpdate).
    ///
    /// An update can set a query to loading with
    /// [`set_query(…, None)`](OptimisticLocalStore::set_query). A
    /// [`QuerySubscription`] polled as a stream of results yields nothing
    /// for that. To be told, consume the subscription through
    /// [`QuerySubscription::states`], which yields
    /// [`QueryState::Loading`](crate::QueryState::Loading).
    ///
    /// ```no_run
    /// # use convex::{ConvexClient, Value};
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client
    ///     .mutation_with_optimistic_update(
    ///         "counter:increment",
    ///         maplit::btreemap! {},
    ///         |store| {
    ///             let path = "counter:get".parse()?;
    ///             let args = maplit::btreemap! {};
    ///             if let Some(&Value::Float64(count)) = store.get_query(&path, &args) {
    ///                 store.set_query(&path, &args, Some((count + 1.0).into()));
    ///             }
    ///             Ok(())
    ///         },
    ///     )
    ///     .await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn mutation_with_optimistic_update<F>(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
        optimistic_update: F,
    ) -> anyhow::Result<FunctionResult>
    where
        F: Fn(&mut OptimisticLocalStore) -> anyhow::Result<()> + Send + Sync + 'static,
    {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = MutationRequest {
            udf_path,
            args,
            optimistic_update: Some(Box::new(optimistic_update)),
        };

        self.send_request(ClientRequest::Mutation(request, tx))?;

        let res = rx.await??;
        Ok(res.await?)
    }

    /// Perform an action `name` with `args` and return a future
    /// containing the return value of the action once it completes.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.action("sendGif", maplit::btreemap!{
    ///     "body".into() => "Tatooine Sunrise.".into(),
    ///     "author".into() => "Luke Skywalker".into(),
    /// }).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn action(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = ActionRequest { udf_path, args };

        self.send_request(ClientRequest::Action(request, tx))?;

        let res = rx.await?;
        Ok(res.await?)
    }

    /// Get a consistent view of the results of multiple queries (query set).
    ///
    /// Returns a [`QuerySetSubscription`] which
    /// implements [`Stream`]<[`QueryResults`]>.
    /// Each item in the stream contains a consistent view
    /// of the results of all the queries in the query set.
    /// Slow consumers can skip intermediate snapshots. Use
    /// [`ConvexClientBuilder::with_observer`] to observe each received
    /// transition.
    ///
    /// Queries can be added to the query set via [`ConvexClient::subscribe`].
    /// Queries can be removed from the query set via dropping the
    /// [`QuerySubscription`] token returned by [`ConvexClient::subscribe`].
    ///
    ///
    /// [`QueryResults`] is a copy-on-write mapping from [`SubscriberId`] to
    /// its latest result [`Value`].
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut watch = client.watch_all();
    /// let sub1 = client.subscribe("listMessages", maplit::btreemap!{
    ///     "channel".into() => 1.into(),
    /// }).await?;
    /// let sub2 = client.subscribe("listMessages", maplit::btreemap!{
    ///     "channel".into() => 1.into(),
    /// }).await?;
    /// # Ok(())
    /// # }
    pub fn watch_all(&self) -> QuerySetSubscription {
        QuerySetSubscription::new(BroadcastStream::new(self.watch_receiver.resubscribe()))
    }

    /// Like `request_sender.send`, but the error doesn't hold the request,
    /// which isn't `Sync` and so can't be in an [`anyhow::Error`].
    fn send_request(&self, request: ClientRequest) -> anyhow::Result<()> {
        self.request_sender
            .send(request)
            .ok()
            .context("Convex client worker stopped")
    }

    /// Set auth for use when calling Convex functions.
    ///
    /// Set it with a token that you get from your auth provider via their login
    /// flow. If `None` is passed as the token, then auth is unset (logging
    /// out).
    ///
    /// Internally this wraps the static token in a trivial callback and the
    /// same token is re-sent on websocket reconnect.
    ///
    /// <div class="warning">
    ///
    /// Prefer [`ConvexClient::set_auth_callback``] - it will allow fetching a
    /// fresh token after a websocket reconnect. That's important because
    /// the original token might have expired while the socket was
    /// disconnected.
    ///
    /// </div>
    pub async fn set_auth(&mut self, token: Option<String>) {
        let fetcher: Option<AuthTokenFetcher> = token.map(|t| {
            Box::new(move |_force_refresh: bool| {
                let t = t.clone();
                Box::pin(async move { Ok(AuthenticationToken::User(t)) })
                    as Pin<Box<dyn Future<Output = anyhow::Result<AuthenticationToken>> + Send>>
            }) as AuthTokenFetcher
        });
        self.request_sender
            .send(ClientRequest::Authenticate(fetcher))
            .expect("Client is closed");
    }

    /// Set an auth token fetcher callback for use when calling Convex
    /// functions.
    ///
    /// The callback is invoked immediately (with `force_refresh=false`) and
    /// again on every websocket reconnect (with `force_refresh=true`),
    /// allowing dynamic token refresh.
    ///
    /// Pass `None` to clear the callback and log out.
    pub async fn set_auth_callback(&mut self, fetcher: Option<AuthTokenFetcher>) {
        self.request_sender
            .send(ClientRequest::Authenticate(fetcher))
            .expect("Client is closed");
    }

    /// Set admin auth for use when calling Convex functions as a deployment
    /// admin. Not typically required.
    ///
    /// You can get a deploy_key from the Convex dashboard's deployment settings
    /// page. Deployment admins can act as users as part of their
    /// development flow to see how a function would act.
    #[doc(hidden)]
    pub async fn set_admin_auth(
        &mut self,
        deploy_key: String,
        acting_as: Option<UserIdentityAttributes>,
    ) {
        let fetcher: AuthTokenFetcher = Box::new(move |_force_refresh: bool| {
            let deploy_key = deploy_key.clone();
            let acting_as = acting_as.clone();
            Box::pin(async move { Ok(AuthenticationToken::Admin(deploy_key, acting_as)) })
        });
        self.request_sender
            .send(ClientRequest::Authenticate(Some(fetcher)))
            .expect("Client is closed");
    }
}

fn deployment_to_ws_url(mut deployment_url: Url) -> anyhow::Result<Url> {
    let ws_scheme = match deployment_url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        scheme => anyhow::bail!("Unknown scheme {scheme}. Expected http or https."),
    };
    deployment_url
        .set_scheme(ws_scheme)
        .expect("Scheme not supported");
    deployment_url.set_path("api/sync");
    Ok(deployment_url)
}

/// A builder for creating a [`ConvexClient`] with custom configuration.
pub struct ConvexClientBuilder {
    deployment_url: String,
    client_id: Option<String>,
    on_state_change: Option<mpsc::Sender<WebSocketState>>,
    observer: Option<ClientObserver>,
}

impl ConvexClientBuilder {
    /// Create a new [`ConvexClientBuilder`] with the given deployment URL.
    pub fn new(deployment_url: &str) -> Self {
        Self {
            deployment_url: deployment_url.to_string(),
            client_id: None,
            on_state_change: None,
            observer: None,
        }
    }

    /// Set a custom client ID for this client.
    pub fn with_client_id(mut self, client_id: &str) -> Self {
        self.client_id = Some(client_id.to_string());
        self
    }

    /// Set a channel to be notified of changes to the WebSocket connection
    /// state. Notifications are best effort and are dropped when the channel is
    /// full. Use [`Self::with_observer`] when every connection change matters.
    pub fn with_on_state_change(mut self, on_state_change: mpsc::Sender<WebSocketState>) -> Self {
        self.on_state_change = Some(on_state_change);
        self
    }

    /// Observe each query-set transition and connection change without an
    /// intermediate SDK queue. The observer is installed before tasks start.
    ///
    /// The callback must not block or panic. It may run concurrently on the
    /// connection and query workers; query-result callbacks remain ordered.
    /// A bounded application queue must detect overflow itself. For example,
    /// revoke a consumer's lifetime synchronously if enqueueing fails or a
    /// connection becomes unavailable, and never restore it on reconnect.
    ///
    /// Initial connection state is `Connecting`; repeated state notifications
    /// are possible. Results received before disconnect can still be in flight
    /// when the connection notification arrives. Fence those results in the
    /// application. Shutdown can discard unapplied messages before `Closed`.
    /// This API does not make query subscriptions a change log.
    pub fn with_observer(mut self, observer: impl Fn(ClientEvent) + Send + Sync + 'static) -> Self {
        self.observer = Some(Arc::new(observer));
        self
    }

    /// Build the [`ConvexClient`] with the configured options.
    ///
    /// ```no_run
    /// # use convex::ConvexClientBuilder;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let client = ConvexClientBuilder::new("https://cool-music-123.convex.cloud").build().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn build(self) -> anyhow::Result<ConvexClient> {
        ConvexClient::new_from_builder(self).await
    }
}
