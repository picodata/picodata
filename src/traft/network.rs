use crate::error_code::ErrorCode;
use crate::instance::Instance;
use crate::instance::InstanceName;
use crate::mailbox::Mailbox;
use crate::metrics;
use crate::reachability::InstanceReachabilityManagerRef;
use crate::rpc;
use crate::schema::ADMIN_ID;
use crate::sql::dispatch::{RefAddArgs, SqlExecuteArgs};
use crate::storage::{Catalog, Instances, PeerAddresses};
use crate::tlog;
use crate::tlog_ratelimited;
use crate::traft;
use crate::traft::error::Error;
use crate::traft::RaftId;
use crate::traft::RaftMessageExt;
use crate::traft::Result;
use crate::unwrap_ok_or;
use crate::util::relay_connection_config;
use ::raft::prelude as raft;
use ::tarantool::error::TarantoolErrorCode;
use ::tarantool::fiber;
use ::tarantool::fiber::r#async::oneshot;
use ::tarantool::fiber::r#async::timeout::Error as TOError;
use ::tarantool::fiber::r#async::timeout::IntoTimeout as _;
use ::tarantool::fiber::r#async::watch;
use ::tarantool::network::AsClient as _;
use ::tarantool::network::Client;
use ::tarantool::network::ClientError;
use ::tarantool::network::ReconnClient;
use ::tarantool::session::with_su;
use ::tarantool::tuple::{ToTupleBuffer, Tuple, TupleBuffer};
use ::tarantool::util::IntoClones;
use ::tarantool::uuid::Uuid;
use futures::future::poll_fn;
use futures::Future;
use futures::FutureExt as _;
use smol_str::SmolStr;
use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;
#[cfg(debug_assertions)]
use tarantool::fiber::NoYieldsGuard;
use tarantool::network::client::tls;
use tarantool::time::Instant;

pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
pub const DEFAULT_CUNCURRENT_FUTURES: usize = 10;

#[derive(Clone, Debug)]
pub struct WorkerOptions {
    pub raft_msg_handler: &'static str,
    pub connect_timeout: Duration,
    pub max_concurrent_futs: usize,
    pub tls_connector: Option<tls::TlsConnector>,
    /// If set, a request whose connection cannot be established retries
    /// connecting at this interval until its deadline, e.g. while the peer
    /// restarts. Otherwise it fails on the first failed attempt.
    ///
    /// Only the connection is retried, never a sent request: it may have
    /// been executed already.
    pub connect_retry_interval: Option<Duration>,
    /// The procedures whose requests fail on the first failed connection
    /// attempt, even with `connect_retry_interval`.
    pub no_connect_retry: &'static [&'static str],
    /// If `true`, a request that times out drops the connection: a Raft
    /// message is answered at once, so a timeout means the peer is
    /// unreachable.
    ///
    /// If `false`, a timeout drops the connection only if nothing has come
    /// over it since the request was queued. A request may time out just
    /// because it is slow, e.g. an SQL query, while the connection serves
    /// other requests. A connection silent for a whole request timeout is
    /// still dropped, so a peer that vanished without closing it is noticed.
    pub reconnect_on_any_timeout: bool,
    /// If `true`, the worker records the metrics of the SQL connection pool,
    /// `pico_sql_pool_*`, labeled with the peer's instance name.
    pub sql_metrics: bool,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            raft_msg_handler: crate::proc_name!(crate::traft::node::proc_raft_interact),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            max_concurrent_futs: DEFAULT_CUNCURRENT_FUTURES,
            tls_connector: None,
            connect_retry_interval: None,
            no_connect_retry: &[],
            reconnect_on_any_timeout: true,
            sql_metrics: false,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// Request
////////////////////////////////////////////////////////////////////////////////

pub struct Request {
    pub proc: &'static str,
    pub args: RequestArgs,
    pub deadline: Instant,
    pub on_result: OnRequestResult,
}

/// The arguments of a [`Request`]. The worker encodes them straight into the
/// send buffer of the connection.
pub enum RequestArgs {
    /// Arguments encoded in advance.
    Buffer(TupleBuffer),
    /// The arguments of `.proc_sql_execute`, which refer to the plan instead
    /// of copying it.
    SqlExecute(SqlExecuteArgs),
    /// The arguments of `pico.dispatch.lref.add`.
    RefAdd(RefAddArgs),
}

impl From<TupleBuffer> for RequestArgs {
    fn from(args: TupleBuffer) -> Self {
        Self::Buffer(args)
    }
}

impl ToTupleBuffer for RequestArgs {
    fn write_tuple_data(&self, w: &mut impl std::io::Write) -> tarantool::Result<()> {
        match self {
            Self::Buffer(args) => args.write_tuple_data(w),
            Self::SqlExecute(args) => args.write_tuple_data(w),
            Self::RefAdd(args) => args.write_tuple_data(w),
        }
    }
}

impl RequestArgs {
    /// Checked right before the request is sent to `target`.
    fn check_target(&self, target: RaftId) -> Result<()> {
        match self {
            Self::Buffer(_) => {}
            Self::SqlExecute(args) => args.check_target(target)?,
            Self::RefAdd(args) => args.check_target(target)?,
        }
        Ok(())
    }

    /// Checked between the connection attempts of a request that waits for
    /// `target`.
    fn check_waiting_target(&self, target: RaftId) -> Result<()> {
        match self {
            Self::Buffer(_) => {}
            Self::SqlExecute(args) => args.check_waiting_target(target)?,
            Self::RefAdd(args) => args.check_waiting_target(target)?,
        }
        Ok(())
    }
}

impl Request {
    #[inline(always)]
    pub fn with_callback<H>(
        proc: &'static str,
        args: impl Into<RequestArgs>,
        on_result: H,
        deadline: Instant,
    ) -> Self
    where
        H: FnOnce(Result<Tuple>) + 'static,
    {
        Self {
            proc,
            args: args.into(),
            deadline,
            on_result: OnRequestResult::Callback(Box::new(on_result)),
        }
    }

    #[inline(always)]
    fn raft_msg(proc: &'static str, args: TupleBuffer, deadline: Instant) -> Self {
        Self {
            proc,
            args: args.into(),
            deadline,
            on_result: OnRequestResult::ReportUnreachable,
        }
    }
}

pub enum OnRequestResult {
    Callback(Box<dyn FnOnce(Result<Tuple>)>),
    /// The result goes to the future of [`ConnectionPool::call_with_args`].
    /// Once the future is dropped, the request is abandoned: if it has not
    /// been sent yet, it never is.
    Reply(oneshot::Sender<Result<Tuple>>),
    ReportUnreachable,
}

impl OnRequestResult {
    pub fn handle(self, result: Result<Tuple>) {
        match self {
            Self::Callback(cb) => cb(result),
            Self::Reply(tx) => {
                if tx.send(result).is_err() {
                    tlog!(
                        Debug,
                        "rpc response ignored because caller dropped the future"
                    )
                }
            }
            Self::ReportUnreachable => unreachable!(),
        }
    }

    /// Whether nobody waits for the result any more, e.g. the caller failed
    /// on another request or its fiber was cancelled.
    pub fn is_abandoned(&self) -> bool {
        matches!(self, Self::Reply(tx) if tx.is_closed())
    }
}

type Queue = Mailbox<Request>;

////////////////////////////////////////////////////////////////////////////////
// PoolWorker
////////////////////////////////////////////////////////////////////////////////

pub struct PoolWorker {
    // Despite instances are usually identified by `instance_name` in
    // picodata, raft commutication relies on `raft_id`, so it is
    // primary for worker.
    raft_id: RaftId,
    // Store instance_name for the debugging purposes only.
    instance_name: Option<InstanceName>,
    inbox: Queue,
    fiber: fiber::JoinHandle<'static, ()>,
    inbox_ready: watch::Sender<()>,
    stop: oneshot::Sender<()>,
    #[allow(unused)]
    options: WorkerOptions,

    /// Stored proc name which is called to pass raft messages between nodes.
    /// This should always be ".proc_raft_interact".
    ///
    /// The only reason this is a parameter at all is because it is used in a
    /// couple of unit tests, which is stupid and we should probably fix this.
    raft_msg_handler: &'static str,
}

impl PoolWorker {
    #[inline]
    pub fn run(
        raft_id: RaftId,
        instance_name: impl Into<Option<InstanceName>>,
        instance_uuid: Option<Uuid>,
        full_address: traft::Address,
        options: WorkerOptions,
        instance_reachability: Option<InstanceReachabilityManagerRef>,
    ) -> Result<PoolWorker> {
        let inbox = Mailbox::new();
        let (stop_sender, stop_receiver) = oneshot::channel();
        let (inbox_ready_sender, inbox_ready_receiver) = watch::channel(());
        let instance_name = instance_name.into();
        let (address, port) = full_address
            .rsplit_once(':')
            .ok_or_else(|| Error::AddressParseFailure(full_address.clone()))?;
        let (address, port) = (address.to_owned(), port.to_owned());
        let port: u16 = port
            .parse()
            .map_err(|_| Error::AddressParseFailure(full_address.clone()))?;
        let metrics = options.sql_metrics.then(|| {
            let instance = match &instance_name {
                Some(name) => name.to_string(),
                None => raft_id.to_string(),
            };
            Rc::new(metrics::sql_pool_metrics(&instance))
        });
        let fiber = fiber::Builder::new()
            .name(
                instance_name
                    .as_ref()
                    .map(|instance_name| format!("to:{instance_name}"))
                    .unwrap_or_else(|| format!("to:raft:{raft_id}")),
            )
            .func_async({
                let inbox = inbox.clone();
                let options = options.clone();
                async move {
                    futures::select! {
                        _ = Self::worker_loop(
                                raft_id,
                                inbox,
                                inbox_ready_receiver,
                                instance_uuid,
                                address,
                                port,
                                options,
                                instance_reachability,
                                metrics,
                            ).fuse() => (),
                        _ = stop_receiver.fuse() => ()
                    }
                }
            })
            .start()
            .unwrap();

        Ok(Self {
            raft_id,
            instance_name,
            fiber,
            inbox,
            inbox_ready: inbox_ready_sender,
            stop: stop_sender,
            raft_msg_handler: options.raft_msg_handler,
            options,
        })
    }

    async fn worker_loop(
        raft_id: RaftId,
        inbox: Queue,
        mut inbox_ready: watch::Receiver<()>,
        instance_uuid: Option<Uuid>,
        address: String,
        port: u16,
        options: WorkerOptions,
        instance_reachability: Option<InstanceReachabilityManagerRef>,
        metrics: Option<Rc<metrics::SqlPoolMetrics>>,
    ) {
        let mut config = relay_connection_config();
        config.connect_timeout = Some(options.connect_timeout);
        config.instance_uuid = instance_uuid;
        // Shared by the requests: a clone of `ReconnClient` copies its strings.
        let client = Rc::new(ReconnClient::with_config_and_tls(
            address.clone(),
            port,
            config,
            options.tls_connector,
        ));

        let mut client_ver: usize = 0;
        let mut futures = VecDeque::new();
        let reconnect_on_any_timeout = options.reconnect_on_any_timeout;
        // When a response last came over the connection, of any version.
        // See `WorkerOptions::reconnect_on_any_timeout`.
        let mut last_response_at = fiber::clock();
        // `client.reconnect_count()` already added to the metrics.
        let mut reconnects_counted = 0;
        loop {
            let requests = inbox.try_receive_n(options.max_concurrent_futs - futures.len());
            // If there are no new requests and no requests are being sent - wait.
            if requests.is_empty() && futures.is_empty() {
                inbox_ready
                    .changed()
                    .await
                    .expect("sender cannot be dropped at this point");
                continue;
            }

            // Generate futures for new requests.
            for request in requests {
                let client = Rc::clone(&client);
                let connect_retry_interval = options
                    .connect_retry_interval
                    .filter(|_| !options.no_connect_retry.contains(&request.proc));
                let Request {
                    proc,
                    args,
                    deadline,
                    on_result,
                } = request;
                futures.push_back((
                    client_ver,
                    fiber::clock(),
                    Box::pin(async move {
                        // `Ok(None)` if the request was abandoned. One not sent
                        // yet is not sent then: it may be a DML, and its caller
                        // has already reported the query failed. One sent is
                        // not waited for any more, and ends so once anything
                        // comes over the connection.
                        // `Ok(Some(Err(_)))` if it is not sent because the peer
                        // is no longer the right one for it, or because its
                        // deadline has passed.
                        let result = async {
                            let connection = match connect_retry_interval {
                                Some(interval) => {
                                    // `Some(None)` if nobody waits for the
                                    // request, `Some(Some(_))` if the peer is
                                    // no longer the right one for it.
                                    let not_wanted = || {
                                        if on_result.is_abandoned() {
                                            return Some(None);
                                        }
                                        args.check_waiting_target(raft_id).err().map(Some)
                                    };
                                    let connection =
                                        wait_connected(&client, interval, deadline, not_wanted)
                                            .await?;
                                    match connection {
                                        Ok(connection) => connection,
                                        Err(reason) => return Ok(reason.map(Err)),
                                    }
                                }
                                None => client.ensure_connected().await?,
                            };
                            // Nothing yields from here until the request is in
                            // the send buffer of `connection`, which has passed
                            // the handshake. So the checks below, and the
                            // timeout written into the arguments, still hold
                            // when the request is sent.
                            if on_result.is_abandoned() {
                                return Ok(None);
                            }
                            // `Timeout` polls this future before it checks the
                            // deadline, so a request that gets here late would
                            // be sent with no time left and then reported as
                            // timed out, while the peer executes it.
                            if fiber::clock() >= deadline {
                                return Ok(Some(Err(Error::timeout())));
                            }
                            if let Err(e) = args.check_target(raft_id) {
                                return Ok(Some(Err(e)));
                            }
                            let received = connection.received_count();
                            let mut call = connection.call(proc, &args);
                            // Once its caller has given up, the request is not
                            // waited for: that frees its arguments, and the
                            // client skips the response without decoding it.
                            // Checked whenever the worker polls its requests.
                            let response = poll_fn(|cx| {
                                if on_result.is_abandoned() {
                                    return Poll::Ready(None);
                                }
                                call.as_mut().poll(cx).map(Some)
                            })
                            .await;
                            if let Some(response) = response {
                                return Ok(Some(Ok(response?)));
                            }
                            drop(call);
                            drop(args);
                            // Still sent until the connection shows it is
                            // alive: a peer gone without closing it is noticed
                            // at the deadline, see `last_response_at`. A
                            // closed one is replaced on the next request, and
                            // the new one must not be dropped at the deadline.
                            connection.wait_received(received).await;
                            Ok(None)
                        }
                        .deadline(deadline)
                        .await;
                        (on_result, result)
                    }),
                ));
            }
            if let Some(metrics) = &metrics {
                metrics.requests_in_flight.set(futures.len() as _);
            }

            // Poll all futures until at least one completes, remove the ones which completed.
            // If there were errors `highest_client_ver` will contain the highest client version that had errors.
            let mut highest_client_ver = None;
            poll_fn(|cx| {
                let mut has_ready: bool = false;
                let mut cursor = 0;
                while cursor < futures.len() {
                    let poll_result = Future::poll(futures[cursor].2.as_mut(), cx);
                    if let Poll::Ready((on_result, result)) = poll_result {
                        let (client_ver, queued_at, _) = futures.remove(cursor).unwrap();
                        has_ready = true;

                        let result = match result {
                            Ok(Some(Ok(response))) => Ok(response),
                            // Not sent either, and the connection showed
                            // nothing.
                            Ok(Some(Err(e))) => {
                                // A Raft message past its deadline is dropped:
                                // it tells nothing about the peer.
                                if !matches!(on_result, OnRequestResult::ReportUnreachable) {
                                    on_result.handle(Err(e));
                                }
                                continue;
                            }
                            // Abandoned: nobody waits for the result, and the
                            // connection gives no reason to reconnect.
                            Ok(None) => continue,
                            Err(e) => Err(e),
                        };

                        let is_connected;
                        match result {
                            // A response came over the connection.
                            Ok(_)
                            | Err(TOError::Failed(ClientError::ErrorResponse(_)))
                            | Err(TOError::Failed(ClientError::ResponseDecode(_))) => {
                                is_connected = true;
                                last_response_at = fiber::clock();
                            }
                            Err(TOError::Failed(ClientError::RequestEncode(_))) => {
                                is_connected = true;
                            }
                            Err(TOError::Failed(ClientError::ConnectionClosed(_))) => {
                                is_connected = false;
                            }
                            Err(TOError::Expired) => {
                                is_connected =
                                    !reconnect_on_any_timeout && last_response_at >= queued_at;
                            }
                        }

                        if !is_connected {
                            match highest_client_ver {
                                Some(ref mut ver) => {
                                    if client_ver > *ver {
                                        *ver = client_ver
                                    }
                                }
                                None => highest_client_ver = Some(client_ver),
                            }
                        }

                        match on_result {
                            on_result @ (OnRequestResult::Callback(_)
                            | OnRequestResult::Reply(_)) => {
                                on_result.handle(result.map_err(Error::from));
                            }
                            OnRequestResult::ReportUnreachable => {
                                // The peer is up but has no raft node yet (it is still
                                // joining or restarting), so it cannot know the leader.
                                // Report it as such, so that heartbeats to it are not
                                // throttled and it learns the leader as soon as it can.
                                // Otherwise a learner may wait for up to
                                // governor_auto_offline_timeout / 3 to hear from us.
                                let is_peer_uninitialized = matches!(
                                    &result,
                                    Err(TOError::Failed(ClientError::ErrorResponse(e)))
                                        if e.error_code() == ErrorCode::Uninitialized as u32
                                            || e.error_code() == TarantoolErrorCode::NoSuchProc as u32
                                );
                                match result {
                                    Err(TOError::Failed(ClientError::ErrorResponse(e))) => {
                                        tlog!(Warning, "error when sending message to peer: {}{e}", picodata_plugin::util::DisplayErrorLocation(&e);
                                            "raft_id" => raft_id,
                                        );
                                    }
                                    Err(e) => {
                                        tlog_ratelimited!(Warning, "error when sending message to peer: {e}, raft_id: {raft_id}");
                                    }
                                    Ok(_) => {}
                                }
                                if let Some(instance_reachability) = &instance_reachability {
                                    instance_reachability
                                        .borrow_mut()
                                        .report_communication_result(
                                            raft_id,
                                            is_connected,
                                            None,
                                            is_peer_uninitialized.then_some(true),
                                        );
                                }
                            }
                        }
                    } else {
                        cursor += 1;
                    }
                }
                // Counts every attempt to connect anew, those that the
                // requests make while they wait for the peer and the one after
                // the peer has closed an idle connection included.
                if let Some(metrics) = &metrics {
                    let count = client.reconnect_count();
                    let new = count - reconnects_counted;
                    metrics.reconnects_total.inc_by(new as _);
                    reconnects_counted = count;
                }
                if has_ready {
                    Poll::Ready(())
                } else {
                    // Must check if there's something in the inbox (actually
                    // it's more of an outbox, you put stuff in it, which you
                    // want to be sent to someone else).
                    let mut f = inbox_ready.changed();
                    // Don't you just love async rust!
                    f.poll_unpin(cx).map(|_| ())
                }
            })
            .await;

            if let Some(metrics) = &metrics {
                metrics.requests_in_flight.set(futures.len() as _);
            }

            // Reconnect if there were errors and the future which completed with error used the latest client version.
            if let Some(ver) = highest_client_ver {
                if ver >= client_ver {
                    client.reconnect();
                    client_ver = client_ver.wrapping_add(1);
                    tlog!(Debug, "reconnecting to {address}:{port}"; "client_version" => client_ver);
                } else {
                    // A request that waited for the peer has failed on an
                    // attempt made after the version moved on. Else that
                    // attempt stays, and a request without retries would fail
                    // with its error though the peer is long back.
                    client.forget_failed_attempt();
                }
            }
        }
    }

    pub fn send(&self, msg: RaftMessageExt, timeout: Duration) -> Result<()> {
        let raft_id = msg.inner.to;
        let args = msg.to_tuple_buffer()?;
        let deadline = fiber::clock().saturating_add(timeout);
        self.inbox
            .send(Request::raft_msg(self.raft_msg_handler, args, deadline));
        if self.inbox_ready.send(()).is_err() {
            tlog!(Warning, "failed sending request to peer, worker loop receiver dropped";
                "raft_id" => raft_id,
            );
        }
        Ok(())
    }

    /// Send an RPC `request` and invoke `cb` whenever the result is ready.
    ///
    /// An error will be passed to `cb` in one of the following situations:
    /// - in case `request` failed to serialize
    /// - in case peer was disconnected
    /// - in case response failed to deserialize
    /// - in case peer responded with an error
    #[inline(always)]
    pub fn rpc<R>(
        &self,
        request: &R,
        timeout: Duration,
        cb: impl FnOnce(Result<R::Response>) + 'static,
    ) where
        R: rpc::RequestArgs,
    {
        self.rpc_raw(R::PROC_NAME, request, timeout, cb)
    }

    /// Send an RPC `request` and invoke `cb` whenever the result is ready.
    ///
    /// An error will be passed to `cb` in one of the following situations:
    /// - in case `args` failed to serialize
    /// - in case peer was disconnected
    /// - in case response failed to deserialize
    /// - in case peer responded with an error
    pub fn rpc_raw<Args, Response>(
        &self,
        proc: &'static str,
        args: &Args,
        timeout: Duration,
        cb: impl FnOnce(Result<Response>) + 'static,
    ) where
        Args: ToTupleBuffer + ?Sized,
        Response: tarantool::tuple::DecodeOwned,
    {
        let Some(request) = prepare_request(proc, args, timeout, cb) else {
            // The error is already passed to the callback
            return;
        };
        self.send_request(request);
    }

    /// Same as [`Self::rpc_raw`], but passes the whole IPROTO return tuple to
    /// `on_result`, however many values the procedure returned.
    pub fn rpc_raw_response(
        &self,
        proc: &'static str,
        args: tarantool::Result<RequestArgs>,
        timeout: Duration,
        on_result: OnRequestResult,
    ) {
        let Some(request) = prepare_raw_response_request(proc, args, timeout, on_result) else {
            // The error is already passed to `on_result`
            return;
        };
        self.send_request(request);
    }

    fn send_request(&self, request: Request) {
        self.inbox.send(request);
        if self.inbox_ready.send(()).is_err() {
            tlog!(
                Warning,
                "failed sending request to peer, worker loop receiver dropped"
            );
        }
    }

    fn stop(self) {
        let _ = self.stop.send(());
        self.fiber.join();
    }
}

impl std::fmt::Debug for PoolWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolWorker")
            .field("raft_id", &self.raft_id)
            .field("instance_name", &self.instance_name)
            .finish()
    }
}

pub fn prepare_request<Args, Response>(
    proc: &'static str,
    args: &Args,
    timeout: Duration,
    cb: impl FnOnce(Result<Response>) + 'static,
) -> Option<Request>
where
    Args: ToTupleBuffer + ?Sized,
    Response: tarantool::tuple::DecodeOwned,
{
    let args = unwrap_ok_or!(args.to_tuple_buffer(),
        Err(e) => {
            // Send the encoding error into the callback so that it's received
            // where the response is expected
            cb(Err(e.into()));
            return None;
        }
    );
    let convert_result = |bytes: Result<Tuple>| {
        let tuple: Tuple = bytes?;
        let res = crate::rpc::decode_iproto_return_value(tuple)?;
        Ok(res)
    };
    let deadline = fiber::clock().saturating_add(timeout);
    let request = Request::with_callback(proc, args, move |res| cb(convert_result(res)), deadline);
    Some(request)
}

fn prepare_raw_response_request(
    proc: &'static str,
    args: tarantool::Result<RequestArgs>,
    timeout: Duration,
    on_result: OnRequestResult,
) -> Option<Request> {
    let args = unwrap_ok_or!(args,
        Err(e) => {
            // Send the encoding error into `on_result` so that it's received
            // where the response is expected
            on_result.handle(Err(e.into()));
            return None;
        }
    );
    let deadline = fiber::clock().saturating_add(timeout);
    Some(Request {
        proc,
        args,
        deadline,
        on_result,
    })
}

/// Waits until `client` is connected, retrying a failed connection attempt
/// every `interval`. Returns the connection once it has passed the handshake,
/// see [`ReconnClient::ensure_connected`], and `Ok(Err(reason))` if
/// `not_wanted` gives a reason between the attempts, e.g. nobody waits for the
/// request any more, or the peer is no longer the right one for it: then it is
/// not worth waiting for the peer. Returns the last connection error if the
/// next attempt would be after `deadline`.
///
/// An error means that the request has not been sent, so this is safe for any
/// request, a DML one included. A request that fails after being sent is not
/// retried by anyone.
///
/// The requests to a peer share their attempts: [`ReconnClient`] caches
/// a failed attempt, a failed handshake included, and a request retries only
/// if the cached error is still the one it slept on, i.e. no other request has
/// retried meanwhile. So a peer that is down, or that accepts connections but
/// does not greet, gets one attempt per `interval`, however many requests wait
/// for it. A handshake the peer refuses is not retried, see
/// [`may_connect_later`].
async fn wait_connected<R>(
    client: &ReconnClient,
    interval: Duration,
    deadline: Instant,
    not_wanted: impl Fn() -> Option<R>,
) -> std::result::Result<std::result::Result<Client, R>, ClientError> {
    let mut slept_on: Option<std::sync::Arc<::tarantool::error::Error>> = None;
    loop {
        let e = match client.ensure_connected().await {
            Ok(connection) => return Ok(Ok(connection)),
            Err(ClientError::ConnectionClosed(e)) if may_connect_later(&e) => e,
            Err(e) => return Err(e),
        };
        if slept_on
            .as_ref()
            .is_some_and(|slept_on| std::sync::Arc::ptr_eq(slept_on, &e))
        {
            // Makes `ensure_connected` try again. A no-op while another
            // request is connecting, then its result is returned instead.
            client.reconnect();
            slept_on = None;
            continue;
        }
        if deadline.duration_since(fiber::clock()) <= interval {
            return Err(ClientError::ConnectionClosed(e));
        }
        slept_on = Some(e);
        fiber::r#async::sleep(interval).await;
        if let Some(reason) = not_wanted() {
            // Else the failed attempt stays until a request fails on it, and a
            // request without retries would fail though the peer is long back.
            client.forget_failed_attempt();
            return Ok(Err(reason));
        }
    }
}

/// Whether another connection attempt may succeed after the attempt failed
/// with `e`. A peer that has refused the handshake itself, e.g. the password
/// or the cluster uuid, would refuse it again, unless it is still loading: an
/// instance listens before it can authenticate anyone.
fn may_connect_later(e: &::tarantool::error::Error) -> bool {
    match e {
        ::tarantool::error::Error::Remote(e) => {
            e.error_code() == TarantoolErrorCode::Loading as u32
        }
        _ => true,
    }
}

////////////////////////////////////////////////////////////////////////////////
// ConnectionPool
////////////////////////////////////////////////////////////////////////////////

// TODO: restart worker on `PeerAddress` changes
#[derive(Debug)]
pub struct ConnectionPool {
    worker_options: WorkerOptions,
    workers: UnsafeCell<HashMap<RaftId, PoolWorker>>,
    raft_ids: UnsafeCell<HashMap<InstanceName, RaftId>>,
    peer_addresses: PeerAddresses,
    instances: Instances,
    pub(crate) instance_reachability: Option<InstanceReachabilityManagerRef>,
    pub(crate) test_override: Option<OverrideChannel>,
}

impl ConnectionPool {
    #[inline(always)]
    pub fn new(storage: Catalog, worker_options: WorkerOptions) -> Self {
        Self::new_impl(storage, worker_options, false)
    }

    #[inline(always)]
    pub fn for_tests(storage: Catalog, worker_options: WorkerOptions) -> Self {
        Self::new_impl(storage, worker_options, true)
    }

    pub fn new_impl(storage: Catalog, worker_options: WorkerOptions, for_tests: bool) -> Self {
        let mut test_override = None;
        if for_tests {
            test_override = Some(Mailbox::new());
        }

        Self {
            worker_options,
            workers: Default::default(),
            raft_ids: Default::default(),
            peer_addresses: storage.peer_addresses,
            instances: storage.instances,
            instance_reachability: None,
            test_override,
        }
    }

    #[allow(dead_code)]
    #[allow(unused_variables)]
    pub fn disconnect(&mut self, id: RaftId) {
        todo!();
    }

    fn get_or_create_by_raft_id(&self, raft_id: RaftId) -> Result<&PoolWorker> {
        // TODO(gmoshkin): Check if there's a possible race here. Put a comment
        // here that there isn't one when done, or write a good test.
        // SAFETY: shared state mutations in this function are guarded by no yield guards
        // which makes them safe in context of tx thread.
        {
            // We're mutating shared state here which may lead to errors
            // if we yield in an inapropriate moment.
            #[cfg(debug_assertions)]
            let _guard = NoYieldsGuard::new();

            let workers = unsafe { &*self.workers.get() };
            if let Some(worker) = workers.get(&raft_id) {
                return Ok(worker);
            }
        }

        let (instance_name, instance_uuid, address) = read_catalog_as_admin(|| {
            let mut instance_name: Option<InstanceName> = None;
            let mut instance_uuid: Option<SmolStr> = None;
            if let Ok(tuple) = self.instances.get_raw(&raft_id) {
                instance_name = tuple.field(Instance::FIELD_INSTANCE_NAME)?;
                instance_uuid = tuple.field(Instance::FIELD_UUID)?;
            }
            let address = self.peer_addresses.try_get(
                raft_id,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )?;
            Ok((instance_name, instance_uuid, address))
        })?;
        // The address may lead to another instance, e.g. one that has got the
        // address of an expelled one, or by a stale DNS record.
        let instance_uuid = instance_uuid.and_then(|uuid| Uuid::parse_str(&uuid).ok());
        let worker = PoolWorker::run(
            raft_id,
            instance_name.clone(),
            instance_uuid,
            address,
            self.worker_options.clone(),
            self.instance_reachability.clone(),
        )?;

        {
            // We're mutating shared state here which may lead to errors
            // if we yield in an inapropriate moment.
            #[cfg(debug_assertions)]
            let _guard = NoYieldsGuard::new();

            if let Some(instance_name) = instance_name {
                let raft_ids = unsafe { &mut *self.raft_ids.get() };
                raft_ids.insert(instance_name, raft_id);
            }

            let workers = unsafe { &mut *self.workers.get() };
            Ok(workers.entry(raft_id).or_insert(worker))
        }
    }

    fn get_or_create_by_instance_name(&self, instance_name: &str) -> Result<&PoolWorker> {
        // SAFETY: shared state mutations in this function are guarded by no yield guards
        // which makes them safe in context of tx thread.
        {
            // We're mutating shared state here which may lead to errors
            // if we yield in an inappropriate moment.
            #[cfg(debug_assertions)]
            let _guard = NoYieldsGuard::new();

            let raft_ids = unsafe { &*self.raft_ids.get() };
            if let Some(raft_id) = raft_ids.get(instance_name) {
                let workers = unsafe { &*self.workers.get() };
                let worker = workers
                    .get(raft_id)
                    .expect("instance_name is present, but the worker isn't");
                return Ok(worker);
            }
        }

        let instance_name = InstanceName::from(instance_name);
        let raft_id = read_catalog_as_admin(|| {
            let tuple = self.instances.get_raw(&instance_name)?;
            tuple.field(Instance::FIELD_RAFT_ID)?.ok_or_else(|| {
                Error::other("storage corrupted: couldn't decode instance's raft id")
            })
        })?;
        self.get_or_create_by_raft_id(raft_id)
    }

    /// Send a message to `msg.to` asynchronously. If the message can't
    /// be sent, it's a responsibility of the raft node to re-send it
    /// later.
    ///
    /// Calling this function may result in **fiber rescheduling**, so
    /// it's not appropriate for use inside a transaction. Anyway,
    /// sending a message inside a transaction is always a bad idea.
    #[inline]
    pub fn send(&self, msg: RaftMessageExt, timeout: Duration) -> Result<()> {
        self.get_or_create_by_raft_id(msg.inner.to)?
            .send(msg, timeout)
    }

    /// Send a request to instance with `id` (see `IdOfInstance`) returning a
    /// future.
    ///
    /// The value of `proc_name` must be the same as `R::PROC_NAME`. We require
    /// this argument to be passed explicitly just so that it's easier to
    /// understand the code and see from what places which stored procedures are
    /// being called.
    ///
    /// If the request failed, it's a responsibility of the caller
    /// to re-send it later.
    #[inline(always)]
    pub fn call<R>(
        &self,
        id: &impl IdOfInstance,
        proc_name: &'static str,
        req: &R,
        timeout: Duration,
    ) -> impl Future<Output = Result<R::Response>>
    where
        R: rpc::RequestArgs,
    {
        debug_assert_eq!(R::PROC_NAME, proc_name);
        self.call_raw(id, R::PROC_NAME, req, timeout)
    }

    /// Call an rpc on instance with `id` (see `IdOfInstance`) returning a
    /// future.
    ///
    /// This method is similar to [`Self::call`] but allows to call rpcs
    /// without using [`crate::rpc::RequestArgs`] trait.
    ///
    /// If the request failed, it's a responsibility of the caller
    /// to re-send it later.
    pub fn call_raw<Args, Response>(
        &self,
        id: &impl IdOfInstance,
        proc: &'static str,
        args: &Args,
        timeout: Duration,
    ) -> impl Future<Output = Result<Response>>
    where
        Response: tarantool::tuple::DecodeOwned + 'static,
        Args: ToTupleBuffer + ?Sized,
    {
        let (tx, mut rx) = oneshot::channel();

        let on_response = move |res| {
            if tx.send(res).is_err() {
                tlog!(
                    Debug,
                    "rpc response ignored because caller dropped the future"
                )
            }
        };

        if let Some(test_override) = &self.test_override {
            handle_test_override(test_override, id, proc, args, timeout, on_response);
        } else {
            let worker = id.get_or_create_in(self);
            match worker {
                Ok(worker) => {
                    // `on_response` callback will handle the RPC response or a
                    // request encoding error, and the result will be available
                    // via the `rx` channel
                    worker.rpc_raw(proc, args, timeout, on_response);
                }
                Err(e) => {
                    // Report the error directly to the `on_response` callback
                    // and it will be available to the caller once we extract
                    // it from the `rx` channel bellow
                    on_response(Err(e));
                }
            }
        }

        // We use an explicit type implementing Future instead of defining an
        // async fn, because we need to tell rust explicitly that the `id` &
        // `req` arguments are not borrowed by the returned future.
        let f = poll_fn(move |cx| {
            let rx = Pin::new(&mut rx);
            Future::poll(rx, cx).map(|r| r.unwrap_or_else(|_| Err(Error::other("disconnected"))))
        });
        f
    }

    /// Call a stored procedure and return its whole IPROTO return tuple.
    ///
    /// Unlike [`Self::call_raw`], the procedure may return any number of
    /// values, and none of them is decoded. SQL dispatch uses it for
    /// `.proc_sql_execute`, which returns two values: `(pcall_ok, payload)`.
    /// The worker encodes `args` straight into the send buffer.
    ///
    /// The request is sent only while the returned future is alive. If the
    /// future is dropped before the request is sent, e.g. while it waits for
    /// the connection, the request is never sent: its caller has given up on
    /// it and may have reported a failure already. A request sent already
    /// runs on the peer to the end. To send a request without waiting for
    /// its response, use [`Self::call_and_forget`].
    pub fn call_with_args(
        &self,
        id: &impl IdOfInstance,
        proc: &'static str,
        args: tarantool::Result<RequestArgs>,
        timeout: Duration,
    ) -> impl Future<Output = Result<Tuple>> {
        let (tx, mut rx) = oneshot::channel();
        self.send_raw_response(id, proc, args, timeout, OnRequestResult::Reply(tx));

        poll_fn(move |cx| {
            let rx = Pin::new(&mut rx);
            Future::poll(rx, cx).map(|r| r.unwrap_or_else(|_| Err(Error::other("disconnected"))))
        })
    }

    /// Call a stored procedure without waiting for its response. Unlike
    /// a dropped future of [`Self::call_with_args`], the request is sent even
    /// though nobody waits for it. A failure is only logged.
    pub fn call_and_forget<Args>(
        &self,
        id: &impl IdOfInstance,
        proc: &'static str,
        args: &Args,
        timeout: Duration,
    ) where
        Args: ToTupleBuffer + ?Sized,
    {
        let on_result = OnRequestResult::Callback(Box::new(move |result: Result<Tuple>| {
            if let Err(e) = result {
                tlog!(Debug, "unawaited call of {proc} failed: {e}");
            }
        }));
        let args = args.to_tuple_buffer().map(Into::into);
        self.send_raw_response(id, proc, args, timeout, on_result);
    }

    fn send_raw_response(
        &self,
        id: &impl IdOfInstance,
        proc: &'static str,
        args: tarantool::Result<RequestArgs>,
        timeout: Duration,
        on_result: OnRequestResult,
    ) {
        if let Some(test_override) = &self.test_override {
            handle_test_override_raw_response(test_override, id, proc, args, timeout, on_result);
            return;
        }
        match id.get_or_create_in(self) {
            Ok(worker) => worker.rpc_raw_response(proc, args, timeout, on_result),
            Err(e) => on_result.handle(Err(e)),
        }
    }
}

/// Reads the system tables needed to connect to a peer as admin.
///
/// Connecting to a peer is internal, but the caller may be any user, e.g. the
/// user of an SQL query. Their privileges on the system tables must not decide
/// whether the connection is created.
///
/// The switch to admin is local to the current fiber, so the other fibers of
/// the session keep their user. `f` must not panic: unwinding out of
/// [`with_su`] aborts the process.
fn read_catalog_as_admin<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    with_su(ADMIN_ID, f)?
}

impl Drop for ConnectionPool {
    fn drop(&mut self) {
        for (_, worker) in self.workers.get_mut().drain() {
            worker.stop();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// test override
////////////////////////////////////////////////////////////////////////////////

/// A channel for RPC requests which is used for the mock implementation in tests.
pub type OverrideChannel = Mailbox<(RaftIdOrName, Request)>;

#[cold]
fn handle_test_override<Args, Response>(
    test_override: &OverrideChannel,
    id: &impl IdOfInstance,
    proc: &'static str,
    args: &Args,
    timeout: Duration,
    cb: impl FnOnce(Result<Response>) + 'static,
) where
    Response: tarantool::tuple::DecodeOwned + 'static,
    Args: ToTupleBuffer + ?Sized,
{
    let id = id.clone().into_raft_id_or_name();
    let Some(request) = prepare_request(proc, args, timeout, cb) else {
        // The error is already passed to the callback
        return;
    };
    test_override.send((id, request));
}

#[cold]
fn handle_test_override_raw_response(
    test_override: &OverrideChannel,
    id: &impl IdOfInstance,
    proc: &'static str,
    args: tarantool::Result<RequestArgs>,
    timeout: Duration,
    on_result: OnRequestResult,
) {
    let id = id.clone().into_raft_id_or_name();
    let Some(request) = prepare_raw_response_request(proc, args, timeout, on_result) else {
        // The error is already passed to `on_result`
        return;
    };
    test_override.send((id, request));
}

////////////////////////////////////////////////////////////////////////////////
// IdOfInstance
////////////////////////////////////////////////////////////////////////////////

/// Types implementing this trait can be used to identify a `Instance` when
/// accessing ConnectionPool.
pub trait IdOfInstance: std::hash::Hash + Clone + std::fmt::Debug {
    fn get_or_create_in<'p>(&self, pool: &'p ConnectionPool) -> Result<&'p PoolWorker>;
    fn into_raft_id_or_name(self) -> RaftIdOrName;
}

impl IdOfInstance for RaftId {
    #[inline(always)]
    fn get_or_create_in<'p>(&self, pool: &'p ConnectionPool) -> Result<&'p PoolWorker> {
        pool.get_or_create_by_raft_id(*self)
    }

    #[inline]
    fn into_raft_id_or_name(self) -> RaftIdOrName {
        RaftIdOrName::RaftId(self)
    }
}

impl IdOfInstance for InstanceName {
    #[inline(always)]
    fn get_or_create_in<'p>(&self, pool: &'p ConnectionPool) -> Result<&'p PoolWorker> {
        pool.get_or_create_by_instance_name(self)
    }

    #[inline]
    fn into_raft_id_or_name(self) -> RaftIdOrName {
        RaftIdOrName::Name(self)
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq, Hash)]
pub enum RaftIdOrName {
    RaftId(RaftId),
    Name(InstanceName),
}

impl IdOfInstance for RaftIdOrName {
    #[inline]
    fn get_or_create_in<'p>(&self, pool: &'p ConnectionPool) -> Result<&'p PoolWorker> {
        match self {
            Self::RaftId(raft_id) => pool.get_or_create_by_raft_id(*raft_id),
            Self::Name(name) => pool.get_or_create_by_instance_name(name),
        }
    }

    #[inline]
    fn into_raft_id_or_name(self) -> RaftIdOrName {
        self
    }
}

////////////////////////////////////////////////////////////////////////////////
// tests
////////////////////////////////////////////////////////////////////////////////

// TODO test connecting twice (reconnecting)
// thread 'main' panicked at 'JoinHandle dropped before being joined',
// picodata::traft::network::ConnectionPool::connect

mod tests {
    use super::*;
    use crate::tarantool::test_util;
    use std::rc::Rc;
    use tarantool::fiber;
    use tarantool::tlua;

    fn heartbeat_to_from(to: RaftId, from: RaftId) -> RaftMessageExt {
        let mut msg = raft::Message::new();
        msg.set_msg_type(raft::MessageType::MsgHeartbeat);
        msg.to = to;
        msg.from = from;
        // NOTE: applied_index doesn't matter here because we don't check it in these tests
        RaftMessageExt::new(msg, 1)
    }

    #[::tarantool::test]
    fn call_raw() {
        let l = tarantool::lua_state();
        l.exec(
            r#"
            function test_stored_proc(a, b)
                return a + b
            end

            function test_stored_proc_raw_response(a, b)
                return true, a + b
            end

            box.schema.func.create('test_stored_proc')
            box.schema.func.create('test_stored_proc_raw_response')
            "#,
        )
        .unwrap();

        let node = traft::node::Node::for_tests();

        // Connect to the current Tarantool instance
        let pool = ConnectionPool::new(node.storage.clone(), Default::default());
        let listen = test_util::listen_address();

        let instance = traft::Instance {
            raft_id: 1337,
            name: "default_1_1".into(),
            ..traft::Instance::default()
        };
        node.storage.instances.put(&instance).unwrap();
        node.storage
            .peer_addresses
            .put(
                instance.raft_id,
                &listen,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();

        crate::luamod::setup();
        crate::preload_vshard();
        crate::init_sbroad();
        crate::init_stored_procedures();

        let f = pool.call_raw(
            &instance.raft_id,
            "test_stored_proc",
            &(1u32, 2u32),
            Duration::MAX,
        );
        let result: u32 = fiber::block_on(f).unwrap();
        assert_eq!(result, 3u32);

        // `call_raw` rejects a response of more than one value.
        let f = pool.call_raw::<_, u32>(
            &instance.raft_id,
            "test_stored_proc_raw_response",
            &(1u32, 2u32),
            Duration::MAX,
        );
        let err = fiber::block_on(f).unwrap_err().to_string();
        assert!(
            err.contains("expected a msgpack array of length 1"),
            "{err}"
        );

        let f = pool.call_with_args(
            &instance.raft_id,
            "test_stored_proc_raw_response",
            (1u32, 2u32).to_tuple_buffer().map(Into::into),
            Duration::MAX,
        );
        let response = fiber::block_on(f).unwrap();
        assert_eq!(response.decode::<(bool, u32)>().unwrap(), (true, 3));
    }

    /// A peer that closed the connection, e.g. by restarting, gets the next
    /// request over a new connection instead of failing it.
    #[::tarantool::test]
    fn call_after_peer_closed_connection() {
        let l = tarantool::lua_state();
        let listen = test_util::listen_address();
        let (host, port) = listen.rsplit_once(':').unwrap();
        // A TCP proxy to this instance which can drop its connections.
        let proxy_port: u16 = l
            .eval_with(
                r#"
                local host, port = ...
                local socket = require('socket')
                local fiber = require('fiber')
                local conns = {}
                local function pump(from, to)
                    while from:readable() do
                        local data = from:sysread(65536)
                        if data == nil or data == '' or to:write(data) == nil then
                            break
                        end
                    end
                    from:shutdown(2)
                    to:shutdown(2)
                end
                local server = socket.tcp_server('127.0.0.1', 0, function(client)
                    local upstream = socket.tcp_connect(host, port)
                    table.insert(conns, client)
                    table.insert(conns, upstream)
                    local back = fiber.new(pump, upstream, client)
                    back:set_joinable(true)
                    pump(client, upstream)
                    -- The server closes `client` once the handler returns.
                    back:join()
                end)
                rawset(_G, 'test_proxy_drop_connections', function()
                    for _, s in ipairs(conns) do
                        s:shutdown(2)
                    end
                    conns = {}
                end)
                function test_stored_proc(a, b)
                    return a + b
                end
                box.schema.func.create('test_stored_proc')
                return server:name().port
                "#,
                (host, port),
            )
            .unwrap();

        let node = traft::node::Node::for_tests();
        let options = WorkerOptions {
            sql_metrics: true,
            ..Default::default()
        };
        let pool = ConnectionPool::new(node.storage.clone(), options);
        let instance = traft::Instance {
            raft_id: 1337,
            name: "default_1_1".into(),
            ..traft::Instance::default()
        };
        node.storage.instances.put(&instance).unwrap();
        node.storage
            .peer_addresses
            .put(
                instance.raft_id,
                &smol_str::format_smolstr!("127.0.0.1:{proxy_port}"),
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();

        crate::luamod::setup();
        crate::preload_vshard();
        crate::init_sbroad();
        crate::init_stored_procedures();

        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let reconnects_before = metrics.reconnects_total.get();
        let call = || {
            let f = pool.call_raw::<_, u32>(
                &instance.raft_id,
                "test_stored_proc",
                &(1u32, 2u32),
                Duration::from_secs(5),
            );
            fiber::block_on(f)
        };
        assert_eq!(call().unwrap(), 3);
        // The first connection is not a reconnect.
        assert_eq!(metrics.reconnects_total.get(), reconnects_before);

        l.exec("test_proxy_drop_connections()").unwrap();
        // Let the client notice the closed connection.
        fiber::sleep(Duration::from_millis(100));

        assert_eq!(call().unwrap(), 3);
        // The pool has connected anew though no request has failed.
        assert_eq!(metrics.reconnects_total.get(), reconnects_before + 1);
    }

    /// A peer that refuses connections, as a restarting instance does, until
    /// `test_proxy_listen()` starts a TCP proxy to this instance on its port.
    fn refusing_peer() -> (&'static traft::node::Node, traft::Instance) {
        let l = tarantool::lua_state();
        let listen = test_util::listen_address();
        let (host, port) = listen.rsplit_once(':').unwrap();
        let proxy_port: u16 = l
            .eval_with(
                r#"
                local host, port = ...
                local socket = require('socket')
                local fiber = require('fiber')
                local probe = socket.tcp_server('127.0.0.1', 0, function() end)
                local proxy_port = probe:name().port
                probe:close()
                local function pump(from, to)
                    while from:readable() do
                        local data = from:sysread(65536)
                        if data == nil or data == '' or to:write(data) == nil then
                            break
                        end
                    end
                    from:shutdown(2)
                    to:shutdown(2)
                end
                local clients = {}
                local function proxy(client)
                    clients[client] = true
                    local upstream = socket.tcp_connect(host, port)
                    local back = fiber.new(pump, upstream, client)
                    back:set_joinable(true)
                    pump(client, upstream)
                    back:join()
                    clients[client] = nil
                end
                -- Closes the connections of the clients, as a peer that
                -- restarts.
                rawset(_G, 'test_proxy_drop', function()
                    for client in pairs(clients) do
                        client:shutdown(2)
                    end
                end)
                rawset(_G, 'test_proxy_listen', function()
                    socket.tcp_server('127.0.0.1', proxy_port, proxy)
                end)
                -- Accepts connections but holds them without the greeting,
                -- as a peer whose tx thread is busy, until
                -- `test_proxy_release()`.
                local released = false
                local release = fiber.cond()
                local held = 0
                rawset(_G, 'test_proxy_listen_silent', function()
                    socket.tcp_server('127.0.0.1', proxy_port, function(client)
                        held = held + 1
                        while not released do
                            release:wait()
                        end
                        held = held - 1
                        proxy(client)
                    end)
                end)
                rawset(_G, 'test_proxy_held', function()
                    return held
                end)
                rawset(_G, 'test_proxy_release', function()
                    released = true
                    release:broadcast()
                end)
                function test_stored_proc(a, b)
                    return a + b
                end
                box.schema.func.create('test_stored_proc', {if_not_exists = true})
                return proxy_port
                "#,
                (host, port),
            )
            .unwrap();

        let node = traft::node::Node::for_tests();
        let instance = traft::Instance {
            raft_id: 1337,
            name: "default_1_1".into(),
            ..traft::Instance::default()
        };
        node.storage.instances.put(&instance).unwrap();
        node.storage
            .peer_addresses
            .put(
                instance.raft_id,
                &smol_str::format_smolstr!("127.0.0.1:{proxy_port}"),
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();

        crate::luamod::setup();
        crate::preload_vshard();
        crate::init_sbroad();
        crate::init_stored_procedures();
        (node, instance)
    }

    /// With `connect_retry_interval`, a request to a peer that refuses
    /// connections, e.g. while it restarts, waits for the peer within its
    /// deadline. Without it, the request fails at once.
    #[::tarantool::test]
    fn call_retries_connection_until_peer_listens() {
        let (node, instance) = refusing_peer();

        let call = |pool: &ConnectionPool, timeout| {
            let f = pool.call_raw::<_, u32>(
                &instance.raft_id,
                "test_stored_proc",
                &(1u32, 2u32),
                timeout,
            );
            fiber::block_on(f)
        };

        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let reconnects_before = metrics.reconnects_total.get();
        let pool = ConnectionPool::new(node.storage.clone(), Default::default());
        let started = Instant::now_fiber();
        let err = call(&pool, Duration::from_secs(5)).unwrap_err().to_string();
        assert!(err.contains("refused"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(1));
        // Only the pool with `sql_metrics` records them.
        assert_eq!(metrics.reconnects_total.get(), reconnects_before);

        let interval = Duration::from_millis(50);
        let retrying_pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(interval),
                sql_metrics: true,
                ..Default::default()
            },
        );

        // A request whose deadline passes before the peer listens fails with
        // the connection error, not with a timeout.
        let started = Instant::now_fiber();
        let err = call(&retrying_pool, Duration::from_millis(300))
            .unwrap_err()
            .to_string();
        assert!(err.contains("refused"), "{err}");
        assert!(started.elapsed() >= Duration::from_millis(300) - interval);

        let listen_after = Duration::from_millis(300);
        let started = Instant::now_fiber();
        let reconnects_before = metrics.reconnects_total.get();
        let name = instance.name.clone();
        let listener = fiber::start(move || {
            fiber::sleep(listen_after);
            let metrics = crate::metrics::sql_pool_metrics(&name);
            let waiting = (
                metrics.requests_in_flight.get(),
                metrics.reconnects_total.get(),
                started.elapsed(),
            );
            tarantool::lua_state().exec("test_proxy_listen()").unwrap();
            waiting
        });
        // Concurrent requests share the connection attempts.
        let calls = (0..10).map(|_| {
            retrying_pool.call_raw::<_, u32>(
                &instance.raft_id,
                "test_stored_proc",
                &(1u32, 2u32),
                Duration::from_secs(5),
            )
        });
        for result in fiber::block_on(futures::future::join_all(calls)) {
            assert_eq!(result.unwrap(), 3);
        }
        assert!(started.elapsed() >= listen_after);
        let (in_flight, reconnects, waited) = listener.join();
        // All the requests waited for the connection, and they made one
        // attempt per interval between them, each counted once.
        assert_eq!(in_flight, 10);
        let reconnects = reconnects - reconnects_before;
        let intervals = (waited.as_millis() / interval.as_millis()) as u64;
        assert!(
            reconnects >= 1 && reconnects <= intervals + 1,
            "{reconnects} in {waited:?}"
        );
        assert_eq!(metrics.requests_in_flight.get(), 0);
    }

    /// A request of a procedure in `no_connect_retry` fails on the first
    /// failed connection attempt, even in a pool that retries connecting.
    #[::tarantool::test]
    fn call_without_connect_retry_fails_at_once() {
        let (node, instance) = refusing_peer();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(Duration::from_millis(50)),
                no_connect_retry: &["test_stored_proc"],
                ..Default::default()
            },
        );
        let started = Instant::now_fiber();
        let f = pool.call_raw::<_, u32>(
            &instance.raft_id,
            "test_stored_proc",
            &(1u32, 2u32),
            Duration::from_secs(5),
        );
        let err = fiber::block_on(f).unwrap_err().to_string();
        assert!(err.contains("refused"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    /// A peer that greets with the uuid of another instance is refused: the
    /// address of an expelled instance may be given to a new one, and a DNS
    /// name may lead to another host for a while.
    #[::tarantool::test]
    fn call_checks_instance_uuid() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec("test_proxy_listen()").unwrap();
        let iproto = traft::ConnectionType::System(traft::SystemConnectionType::Iproto);
        let address = node
            .storage
            .peer_addresses
            .try_get(instance.raft_id, &iproto)
            .unwrap();
        let peer_uuid: String = l.eval("return box.info.uuid").unwrap();
        let other_uuid = "1d9f3b4c-5e6a-4b7c-8d9e-0f1a2b3c4d5e";
        for (raft_id, uuid) in [(1338, peer_uuid.as_str()), (1339, other_uuid)] {
            let instance = traft::Instance {
                raft_id,
                name: format!("i{raft_id}").into(),
                uuid: uuid.into(),
                ..traft::Instance::default()
            };
            node.storage.instances.put(&instance).unwrap();
            node.storage
                .peer_addresses
                .put(raft_id, &address, &iproto)
                .unwrap();
        }
        let pool = ConnectionPool::new(node.storage.clone(), Default::default());
        let call = |raft_id| {
            let args = (1u32, 2u32);
            let f = pool.call_raw::<_, u32>(
                &raft_id,
                "test_stored_proc",
                &args,
                Duration::from_secs(3),
            );
            fiber::block_on(f)
        };

        assert_eq!(call(1338).unwrap(), 3);
        let err = call(1339).unwrap_err().to_string();
        let expected = format!("the peer is instance {peer_uuid}, not {other_uuid}");
        assert!(err.contains(&expected), "{err}");
    }

    /// A request dropped while it waits for the peer leaves no failed
    /// connection attempt behind: a request without retries that comes once
    /// the peer is back connects anew.
    #[::tarantool::test]
    fn abandoned_wait_leaves_no_failed_attempt() {
        let (node, instance) = refusing_peer();
        let interval = Duration::from_millis(50);
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(interval),
                no_connect_retry: &["test_stored_proc"],
                sql_metrics: true,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let wait_in_flight = |expected| {
            let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(1));
            while metrics.requests_in_flight.get() != expected && Instant::now_fiber() < deadline {
                fiber::sleep(interval / 5);
            }
            assert_eq!(metrics.requests_in_flight.get(), expected);
        };
        let timeout = Duration::from_secs(5);

        // Never sent, so the procedure need not exist.
        let args = (1,).to_tuple_buffer().map(Into::into);
        let abandoned = pool.call_with_args(&instance.raft_id, "test_retried", args, timeout);
        wait_in_flight(1);
        drop(abandoned);
        wait_in_flight(0);

        tarantool::lua_state().exec("test_proxy_listen()").unwrap();
        let f = pool.call_raw::<_, u32>(
            &instance.raft_id,
            "test_stored_proc",
            &(1u32, 2u32),
            timeout,
        );
        assert_eq!(fiber::block_on(f).unwrap(), 3);
    }

    /// A request that waits for the peer until its deadline leaves no failed
    /// connection attempt behind either, though another request has failed
    /// meanwhile and the worker has reconnected since it was queued.
    #[::tarantool::test]
    fn expired_wait_leaves_no_failed_attempt() {
        let (node, instance) = refusing_peer();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(Duration::from_millis(50)),
                no_connect_retry: &["test_stored_proc"],
                ..Default::default()
            },
        );
        let wait = |timeout| {
            // Never sent, so the procedure need not exist.
            let args = (1,).to_tuple_buffer().map(Into::into);
            pool.call_with_args(&instance.raft_id, "test_retried", args, timeout)
        };
        // The first one makes the worker reconnect, the second one fails on
        // an attempt made after that.
        let (first, second) = fiber::block_on(futures::future::join(
            wait(Duration::from_millis(200)),
            wait(Duration::from_millis(500)),
        ));
        for result in [first, second] {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("refused"), "{err}");
        }

        tarantool::lua_state().exec("test_proxy_listen()").unwrap();
        let f = pool.call_raw::<_, u32>(
            &instance.raft_id,
            "test_stored_proc",
            &(1u32, 2u32),
            Duration::from_secs(5),
        );
        assert_eq!(fiber::block_on(f).unwrap(), 3);
    }

    /// A sent request whose caller has given up is not waited for: it frees
    /// its arguments, e.g. the plan of a query that has failed on another
    /// replicaset, and its response is not decoded.
    #[::tarantool::test]
    fn abandoned_sent_call_is_not_waited_for() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_sleep_started', false)
            rawset(_G, 'test_sleep', function(seconds)
                test_sleep_started = true
                require('fiber').sleep(seconds)
                return seconds
            end)
            box.schema.func.create('test_sleep', {if_not_exists = true})
            test_proxy_listen()
            "#,
        )
        .unwrap();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                sql_metrics: true,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let timeout = Duration::from_secs(5);

        let args = (2.0,).to_tuple_buffer().map(Into::into);
        let abandoned = pool.call_with_args(&instance.raft_id, "test_sleep", args, timeout);
        let started = Instant::now_fiber();
        while !l.eval::<bool>("return test_sleep_started").unwrap() {
            assert!(started.elapsed() < Duration::from_secs(1));
            fiber::sleep(Duration::from_millis(10));
        }
        drop(abandoned);

        // Any event of the worker makes it look at its requests.
        let reconnects = metrics.reconnects_total.get();
        let f = pool.call_raw::<_, u32>(
            &instance.raft_id,
            "test_stored_proc",
            &(1u32, 2u32),
            timeout,
        );
        assert_eq!(fiber::block_on(f).unwrap(), 3);
        // The sleep goes on, but its request is gone from the worker.
        assert_eq!(metrics.requests_in_flight.get(), 0);
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(metrics.reconnects_total.get(), reconnects);
    }

    /// A sent request whose caller has given up still tells a silent
    /// connection: if nothing comes over it until the deadline of the request,
    /// the worker connects anew, as for a request that is waited for.
    #[::tarantool::test]
    fn abandoned_sent_call_notices_silent_connection() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_silent_started', false)
            rawset(_G, 'test_silent', function()
                test_silent_started = true
                require('fiber').sleep(2)
            end)
            box.schema.func.create('test_silent', {if_not_exists = true})
            test_proxy_listen()
            "#,
        )
        .unwrap();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                sql_metrics: true,
                reconnect_on_any_timeout: false,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let call = || {
            let f = pool.call_raw::<_, u32>(
                &instance.raft_id,
                "test_stored_proc",
                &(1u32, 2u32),
                Duration::from_secs(5),
            );
            fiber::block_on(f)
        };
        assert_eq!(call().unwrap(), 3);
        // The next request is queued after the last response.
        fiber::sleep(Duration::from_millis(10));
        let reconnects = metrics.reconnects_total.get();

        let timeout = Duration::from_millis(300);
        let args = ().to_tuple_buffer().map(Into::into);
        let abandoned = pool.call_with_args(&instance.raft_id, "test_silent", args, timeout);
        let started = Instant::now_fiber();
        while !l.eval::<bool>("return test_silent_started").unwrap() {
            assert!(started.elapsed() < Duration::from_secs(1));
            fiber::sleep(Duration::from_millis(10));
        }
        drop(abandoned);
        fiber::sleep(timeout);

        assert_eq!(call().unwrap(), 3);
        assert_eq!(metrics.reconnects_total.get(), reconnects + 1);
    }

    /// A sent request whose caller has given up ends when its connection is
    /// closed: the next request connects anew by itself, and the new
    /// connection must not be dropped at the deadline of the old request.
    #[::tarantool::test]
    fn abandoned_sent_call_ends_on_closed_connection() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_pause_started', false)
            rawset(_G, 'test_pause', function(seconds)
                test_pause_started = true
                require('fiber').sleep(seconds)
            end)
            box.schema.func.create('test_pause', {if_not_exists = true})
            test_proxy_listen()
            "#,
        )
        .unwrap();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                sql_metrics: true,
                reconnect_on_any_timeout: false,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let pause = |seconds: f64, timeout| {
            let args = (seconds,).to_tuple_buffer().map(Into::into);
            pool.call_with_args(&instance.raft_id, "test_pause", args, timeout)
        };
        fiber::block_on(pause(0.0, Duration::from_secs(5))).unwrap();
        // The next request is queued after the last response.
        fiber::sleep(Duration::from_millis(10));
        let reconnects = metrics.reconnects_total.get();

        l.exec("test_pause_started = false").unwrap();
        let abandoned = pause(2.0, Duration::from_millis(300));
        let started = Instant::now_fiber();
        while !l.eval::<bool>("return test_pause_started").unwrap() {
            assert!(started.elapsed() < Duration::from_secs(1));
            fiber::sleep(Duration::from_millis(10));
        }
        drop(abandoned);
        l.exec("test_proxy_drop()").unwrap();
        // Lets the client see the connection closed.
        fiber::sleep(Duration::from_millis(50));
        // In flight on a new connection past the deadline of the abandoned
        // request, so no response comes after that one was queued.
        fiber::block_on(pause(0.5, Duration::from_secs(5))).unwrap();

        fiber::block_on(pause(0.0, Duration::from_secs(5))).unwrap();
        assert_eq!(metrics.reconnects_total.get(), reconnects + 1);
    }

    /// A sent request whose caller has given up ends once its response comes,
    /// though the worker has looked at it before that and there was nothing
    /// to wake the worker for since.
    #[::tarantool::test]
    fn abandoned_sent_call_ends_on_late_response() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_nap_started', false)
            rawset(_G, 'test_nap', function(seconds)
                test_nap_started = true
                require('fiber').sleep(seconds)
            end)
            box.schema.func.create('test_nap', {if_not_exists = true})
            test_proxy_listen()
            "#,
        )
        .unwrap();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                sql_metrics: true,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let nap = |seconds: f64, timeout| {
            let args = (seconds,).to_tuple_buffer().map(Into::into);
            pool.call_with_args(&instance.raft_id, "test_nap", args, timeout)
        };

        let abandoned = nap(0.2, Duration::from_secs(5));
        let started = Instant::now_fiber();
        while !l.eval::<bool>("return test_nap_started").unwrap() {
            assert!(started.elapsed() < Duration::from_secs(1));
            fiber::sleep(Duration::from_millis(10));
        }
        drop(abandoned);
        // Makes the worker look at its requests, and fails unsent, so that no
        // response comes for it.
        let err = fiber::block_on(nap(0.0, Duration::ZERO)).unwrap_err();
        assert!(err.to_string().contains("timeout"), "{err}");
        assert_eq!(metrics.requests_in_flight.get(), 1);

        while metrics.requests_in_flight.get() != 0 && started.elapsed() < Duration::from_secs(2) {
            fiber::sleep(Duration::from_millis(10));
        }
        assert_eq!(metrics.requests_in_flight.get(), 0);
    }

    /// A request of `call_with_args` whose future is dropped while it waits
    /// for the connection, e.g. as its query failed on another replicaset or
    /// its fiber was cancelled, is never sent: it may be a DML, and the client
    /// has got the error already. A request of `call_and_forget` is sent
    /// though nobody waits for it.
    #[::tarantool::test]
    fn abandoned_call_is_not_sent() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_calls', {})
            function test_record_call(name)
                table.insert(test_calls, name)
                return true
            end
            box.schema.func.create('test_record_call', {if_not_exists = true})
            "#,
        )
        .unwrap();

        let interval = Duration::from_millis(50);
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(interval),
                sql_metrics: true,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let timeout = Duration::from_secs(5);
        let call = |name: &str| {
            let args = (name,).to_tuple_buffer().map(Into::into);
            pool.call_with_args(&instance.raft_id, "test_record_call", args, timeout)
        };
        let wait_in_flight = |expected| {
            let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(1));
            while metrics.requests_in_flight.get() != expected && Instant::now_fiber() < deadline {
                fiber::sleep(interval / 5);
            }
            assert_eq!(metrics.requests_in_flight.get(), expected);
        };

        let abandoned = call("abandoned");
        pool.call_and_forget(
            &instance.raft_id,
            "test_record_call",
            &("forgotten",),
            timeout,
        );
        wait_in_flight(2);
        // The worker drops the request at its next connection attempt.
        drop(abandoned);
        wait_in_flight(1);

        l.exec("test_proxy_listen()").unwrap();
        let response = fiber::block_on(call("awaited")).unwrap();
        assert_eq!(response.decode::<(bool,)>().unwrap(), (true,));
        wait_in_flight(0);

        let mut calls: Vec<String> = l.eval("return test_calls").unwrap();
        calls.sort();
        assert_eq!(calls, ["awaited", "forgotten"]);
    }

    /// A request of `call_with_args` whose future is dropped while its
    /// connection is up but not yet authenticated is not sent either: the TCP
    /// connection of a peer whose tx thread is busy, or of a frozen one, is
    /// accepted by the kernel long before the peer greets.
    #[::tarantool::test]
    fn abandoned_call_is_not_sent_before_handshake() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_calls', {})
            function test_record_call(name)
                table.insert(test_calls, name)
                return true
            end
            box.schema.func.create('test_record_call', {if_not_exists = true})
            "#,
        )
        .unwrap();

        let interval = Duration::from_millis(50);
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(interval),
                sql_metrics: true,
                ..Default::default()
            },
        );
        let metrics = crate::metrics::sql_pool_metrics(&instance.name);
        let timeout = Duration::from_secs(5);
        let call = |name: &str| {
            let args = (name,).to_tuple_buffer().map(Into::into);
            pool.call_with_args(&instance.raft_id, "test_record_call", args, timeout)
        };
        let wait_for = |what: &str, done: &dyn Fn() -> bool| {
            let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(1));
            while !done() && Instant::now_fiber() < deadline {
                fiber::sleep(interval / 5);
            }
            assert!(done(), "{what}");
        };

        l.exec("test_proxy_listen_silent()").unwrap();
        let abandoned = call("abandoned");
        wait_for("the peer holds the connection", &|| {
            let held: u32 = l.eval("return test_proxy_held()").unwrap();
            held == 1
        });
        // Let the worker take the request as far as it goes without the
        // greeting.
        fiber::sleep(interval * 2);
        assert_eq!(metrics.requests_in_flight.get(), 1);
        drop(abandoned);

        l.exec("test_proxy_release()").unwrap();
        let response = fiber::block_on(call("awaited")).unwrap();
        assert_eq!(response.decode::<(bool,)>().unwrap(), (true,));
        wait_for("no requests in flight", &|| {
            metrics.requests_in_flight.get() == 0
        });

        let calls: Vec<String> = l.eval("return test_calls").unwrap();
        assert_eq!(calls, ["awaited"]);
    }

    /// A request that the worker gets to only after its deadline is not sent:
    /// the peer would execute it, while the caller is told it timed out.
    #[::tarantool::test]
    fn expired_call_is_not_sent() {
        let (node, instance) = refusing_peer();
        let l = tarantool::lua_state();
        l.exec(
            r#"
            rawset(_G, 'test_calls', {})
            function test_record_call(name, delay)
                if delay ~= nil then
                    require('fiber').sleep(delay)
                end
                table.insert(test_calls, name)
                return true
            end
            box.schema.func.create('test_record_call', {if_not_exists = true})
            test_proxy_listen()
            "#,
        )
        .unwrap();

        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                connect_retry_interval: Some(Duration::from_millis(50)),
                ..Default::default()
            },
        );
        let call = |name: &str, delay: Option<f64>, timeout| {
            let args = (name, delay).to_tuple_buffer().map(Into::into);
            pool.call_with_args(&instance.raft_id, "test_record_call", args, timeout)
        };
        let timeout = Duration::from_secs(5);

        // The late request finds the connection ready, so only the deadline
        // can stop it.
        fiber::block_on(call("warm", None, timeout)).unwrap();
        // Keeps the connection open after the late request times out, as the
        // other requests in flight do: the pool would close an idle one, and
        // the late request with it, before it was written.
        let slow = call("slow", Some(0.2), timeout);
        let err = fiber::block_on(call("late", None, Duration::ZERO)).unwrap_err();
        assert!(err.to_string().contains("timeout"), "{err}");
        fiber::block_on(slow).unwrap();

        let calls: Vec<String> = l.eval("return test_calls").unwrap();
        assert_eq!(calls, ["warm", "slow"]);
    }

    /// A handshake the peer refuses, here for a wrong password, fails the
    /// request at once instead of being retried till the deadline: the peer
    /// would refuse it again, and log a failed authentication every time.
    #[::tarantool::test]
    fn refused_handshake_is_not_retried() {
        use crate::schema::PICO_SERVICE_USER_NAME;
        use ::tarantool::error::BoxError;

        let listen = test_util::listen_address();
        let (host, port) = listen.rsplit_once(':').unwrap();
        let mut config = relay_connection_config();
        config.creds = Some((PICO_SERVICE_USER_NAME.into(), "wrong password".into()));
        let client = ReconnClient::with_config(host.into(), port.parse().unwrap(), config);

        let started = Instant::now_fiber();
        let deadline = started.saturating_add(Duration::from_secs(5));
        let interval = Duration::from_millis(50);
        let wait = wait_connected(&client, interval, deadline, || None::<()>);
        let res = fiber::block_on(wait);
        assert!(
            matches!(
                &res,
                Err(ClientError::ConnectionClosed(e))
                    if matches!(**e, ::tarantool::error::Error::Remote(_))
            ),
            "{:?}",
            res.map(|_| ())
        );
        assert!(started.elapsed() < Duration::from_secs(1));

        // A restarting instance refuses to authenticate until it is loaded.
        let error = |code| ::tarantool::error::Error::Remote(BoxError::new(code, ""));
        assert!(may_connect_later(&error(TarantoolErrorCode::Loading)));
        assert!(!may_connect_later(&error(
            TarantoolErrorCode::PasswordMismatch
        )));
    }

    /// With `reconnect_on_any_timeout: false`, a request that times out while
    /// the connection answers other requests keeps the connection. One that
    /// times out on a silent connection drops it, as by default.
    #[::tarantool::test]
    fn slow_request_timeout_keeps_live_connection() {
        let l = tarantool::lua_state();
        l.exec(
            r#"
            function test_session_id(sleep_seconds)
                if sleep_seconds > 0 then
                    require('fiber').sleep(sleep_seconds)
                end
                return box.session.id()
            end
            box.schema.func.create('test_session_id', {if_not_exists = true})
            "#,
        )
        .unwrap();

        let node = traft::node::Node::for_tests();
        let pool = ConnectionPool::new(
            node.storage.clone(),
            WorkerOptions {
                reconnect_on_any_timeout: false,
                ..Default::default()
            },
        );
        let listen = test_util::listen_address();

        let instance = traft::Instance {
            raft_id: 1337,
            name: "default_1_1".into(),
            ..traft::Instance::default()
        };
        node.storage.instances.put(&instance).unwrap();
        node.storage
            .peer_addresses
            .put(
                instance.raft_id,
                &listen,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();

        let session_id = |sleep_seconds: f64, timeout: Duration| {
            pool.call_raw::<_, u64>(
                &instance.raft_id,
                "test_session_id",
                &(sleep_seconds,),
                timeout,
            )
        };
        let first = fiber::block_on(session_id(0.0, Duration::from_secs(5))).unwrap();

        // A slow request times out while the connection answers another one.
        let slow = session_id(1.0, Duration::from_millis(300));
        let fast = session_id(0.0, Duration::from_secs(5));
        let (slow, fast) = fiber::block_on(futures::future::join(slow, fast));
        assert!(slow.is_err());
        assert_eq!(fast.unwrap(), first);
        assert_eq!(
            fiber::block_on(session_id(0.0, Duration::from_secs(5))).unwrap(),
            first
        );

        // A request that times out on a silent connection drops it.
        fiber::sleep(Duration::from_millis(10));
        let slow = fiber::block_on(session_id(1.0, Duration::from_millis(300)));
        assert!(slow.is_err());
        let next = fiber::block_on(session_id(0.0, Duration::from_secs(5))).unwrap();
        assert_ne!(next, first);
    }

    #[::tarantool::test(skip_if(
        cfg(asan),
        reason = "Relies on call_timeout which is too small for ASAN-instrumented runs"
    ))]
    fn unresponsive_connection() {
        use tarantool::fiber::YieldResult::*;

        let l = tarantool::lua_state();

        // Mock the handler
        let (tx, rx) = fiber::Channel::new(0).into_clones();
        l.set(
            "test_interact",
            tlua::function1(move |pb: tlua::LuaVarbinary| {
                use protobuf::Message as _;
                let mut msg = raft::Message::default();
                msg.merge_from_bytes(pb.as_bytes()).unwrap();
                tx.send((msg.msg_type(), msg.to, msg.from)).unwrap();

                // Lock forever, never respond. This trick allows to check
                // how pool behaves in case of the irresponsive TCP connection.
                fiber::Cond::new().wait()
            }),
        );

        let node = traft::node::Node::for_tests();

        // Connect to the current Tarantool instance
        let opts = WorkerOptions {
            raft_msg_handler: "test_interact",
            ..Default::default()
        };
        let call_timeout = Duration::from_secs(3);
        let response_timeout = call_timeout * 2;
        let pool = ConnectionPool::new(node.storage.clone(), opts);

        let listen = test_util::listen_address();

        let instance = traft::Instance {
            raft_id: 1337,
            name: "default_1_1".into(),
            ..traft::Instance::default()
        };
        node.storage.instances.put(&instance).unwrap();
        node.storage
            .peer_addresses
            .put(
                instance.raft_id,
                &listen,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();

        crate::luamod::setup();
        crate::preload_vshard();
        crate::init_sbroad();
        crate::init_stored_procedures();

        tlog!(Info, "TEST: connecting {listen}");
        // pool.connect(1337, listen);

        // Send a request
        assert_eq!(
            fiber::check_yield(|| pool.send(heartbeat_to_from(1337, 1), call_timeout).unwrap()),
            Yielded(()) // because no worker exists so a fiber is started.
        );

        // Assert it arrives
        // Assert equality
        assert_eq!(
            rx.recv_timeout(response_timeout),
            Ok((raft::MessageType::MsgHeartbeat, 1337u64, 1u64))
        );

        // Assert unknown recipient error
        assert_eq!(
            pool.send(heartbeat_to_from(9999, 3), call_timeout)
                .unwrap_err()
                .to_string(),
            "address of peer with id 9999 not found",
        );

        // Set up on_disconnect trigger
        let on_disconnect_cond = Rc::new(fiber::Cond::new());
        l.exec_with("box.session.on_disconnect(...)", {
            let cond = on_disconnect_cond.clone();
            tlua::function0(move || cond.broadcast())
        })
        .unwrap();

        // Wait for it
        on_disconnect_cond
            .wait_timeout(response_timeout)
            .then(|| tlog!(Info, "TEST: on_disconnect triggered"))
            .or_else(|| panic!("on_disconnect timed out"));

        // Send the second request
        assert_eq!(
            fiber::check_yield(|| pool.send(heartbeat_to_from(1337, 4), call_timeout).unwrap()),
            DidntYield(()) // because the worker already exists
        );

        // Gets the latest message
        assert_eq!(
            rx.recv_timeout(response_timeout),
            Ok((raft::MessageType::MsgHeartbeat, 1337u64, 4u64))
        );
    }

    #[::tarantool::test(skip_if(
        cfg(asan),
        reason = "Relies on call_timeout which is too small for ASAN-instrumented runs"
    ))]
    fn multiple_messages() {
        let l = tarantool::lua_state();

        // Mock the handler
        let (tx, rx) = fiber::Channel::new(0).into_clones();
        l.set(
            "test_interact",
            tlua::function1(move |pb: tlua::LuaVarbinary| {
                use protobuf::Message as _;
                let mut msg = raft::Message::default();
                msg.merge_from_bytes(pb.as_bytes()).unwrap();
                tx.send((msg.msg_type(), msg.to, msg.from)).unwrap();
            }),
        );

        let node = traft::node::Node::for_tests();

        // Connect to the current Tarantool instance
        let opts = WorkerOptions {
            raft_msg_handler: "test_interact",
            ..Default::default()
        };
        // NOTE: keep these timeouts generous.
        //
        // `pool.send` sets the deadline for the request to `fiber::clock() +
        // call_timeout`. But `fiber::clock` doesn't ask the OS what time it is,
        // it returns the time remembered by the event loop, which is only
        // updated once per event loop iteration. The code above runs without
        // yielding, so by the time we get here that remembered time can be much
        // older than the real one: tens or even hundreds of milliseconds on a
        // busy CI machine.
        //
        // So in the end the request only gets `call_timeout` minus that
        // difference. And if the difference turns out to be bigger than
        // `call_timeout`, the request is already expired before anyone tries to
        // send it: it gets dropped, the handler below never receives anything
        // and the test fails waiting for a message which will never arrive.
        let call_timeout = Duration::from_secs(10);
        const RECV_TIMEOUT: Duration = Duration::from_secs(10);

        let pool = ConnectionPool::new(node.storage.clone(), opts);
        let listen = test_util::listen_address();

        let instance = traft::Instance {
            raft_id: 1337,
            name: "default_1_1".into(),
            ..traft::Instance::default()
        };
        node.storage.instances.put(&instance).unwrap();
        node.storage
            .peer_addresses
            .put(
                instance.raft_id,
                &listen,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();

        crate::luamod::setup();
        crate::preload_vshard();
        crate::init_sbroad();
        crate::init_stored_procedures();

        tlog!(Info, "TEST: connecting {listen}");

        // Send several messages one by one
        for i in 0..10 {
            // Send a request
            pool.send(heartbeat_to_from(1337, i), call_timeout).unwrap();

            // Assert it arrives
            // Assert equality
            assert_eq!(
                rx.recv_timeout(RECV_TIMEOUT),
                Ok((raft::MessageType::MsgHeartbeat, 1337u64, i))
            );
        }

        // Send multiple messages concurrently
        // Send first batch
        for i in 0..10 {
            pool.send(heartbeat_to_from(1337, i), call_timeout).unwrap();
        }
        for i in 0..10 {
            assert_eq!(
                rx.recv_timeout(RECV_TIMEOUT),
                Ok((raft::MessageType::MsgHeartbeat, 1337u64, i))
            );
        }
        // Send second batch
        for i in 10..20 {
            pool.send(heartbeat_to_from(1337, i), call_timeout).unwrap();
        }
        for i in 10..20 {
            assert_eq!(
                rx.recv_timeout(RECV_TIMEOUT),
                Ok((raft::MessageType::MsgHeartbeat, 1337u64, i))
            );
        }
    }

    #[cfg(feature = "load_test")]
    #[::tarantool::test]
    fn high_load() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::time::Instant;

        let l = tarantool::lua_state();

        // Mock the handler
        let counter = Rc::new(AtomicU64::new(0));
        let counter_moved = counter.clone();
        l.set(
            "test_interact",
            tlua::function1(move |pb: tlua::LuaVarbinary| {
                use protobuf::Message as _;
                let mut msg = raft::Message::default();
                msg.merge_from_bytes(pb.as_bytes()).unwrap();
                counter_moved.fetch_add(1, Ordering::Relaxed);
            }),
        );

        let storage = Catalog::for_tests();
        // Connect to the current Tarantool instance
        let opts = WorkerOptions {
            raft_msg_handler: "test_interact",
            ..Default::default()
        };
        let call_timeout = Duration::from_secs(3);
        let pool = ConnectionPool::new(storage.clone(), opts);
        let listen = test_util::listen_address();

        let instance = traft::Instance {
            raft_id: 1337,
            ..traft::Instance::default()
        };
        storage.instances.put(&instance).unwrap();
        storage
            .peer_addresses
            .put(
                instance.raft_id,
                &listen,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )
            .unwrap();
        tlog!(Info, "TEST: connecting {listen}");

        let timeout = Duration::from_secs(10);
        let mut expected = 0;
        // Up to 32768 batch
        for batch_exp in 0..15 {
            let batch_size = 2_u64.pow(batch_exp);
            for i in 0..batch_size {
                pool.send(heartbeat_to_from(1337, i), call_timeout).unwrap();
            }
            expected += batch_size;
            let start = Instant::now();
            while counter.load(Ordering::Relaxed) != expected {
                if Instant::now().duration_since(start) > timeout {
                    panic!("Max batch is {batch_size} with timeout {timeout:?}");
                }
                fiber::r#yield().unwrap();
            }
        }
    }
}
