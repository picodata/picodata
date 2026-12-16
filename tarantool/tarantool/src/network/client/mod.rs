//! Tarantool based async [`Client`].
//!
//! Can be used only from inside Tarantool as it makes heavy use of fibers and coio.
//!
//! # Example
//! ```no_run
//! # async {
//! use tarantool::network::client::Client;
//! // Most of the client's methods are in the `AsClient` trait
//! use tarantool::network::client::AsClient as _;
//!
//! let client = Client::connect("localhost", 3301).await.unwrap();
//! client.ping().await.unwrap();
//!
//! // Requests can also be easily combined with fiber::r#async::timeout
//! use tarantool::fiber::r#async::timeout::IntoTimeout as _;
//! use std::time::Duration;
//!
//! client.ping().timeout(Duration::from_secs(10)).await.unwrap();
//! # };
//! ```
//!
//! # Reusing Connection
//! Client can be cloned, and safely moved to a different fiber if needed, to reuse the same connection.
//! When multiple fibers use the same connection, all requests are pipelined through the same network socket, but each fiber
//! gets back a correct response. Reducing the number of active sockets lowers the overhead of system calls and increases
//! the overall server performance.
//!
//! # Implementation
//! Internally the client uses [`Protocol`] to get bytes that it needs to send
//! and push bytes that it gets from the network.
//!
//! On creation the client does the handshake: it reads the greeting and passes
//! IPROTO_ID and authentication. Then it spawns sender and receiver worker
//! threads. Which in turn use coio based [`TcpStream`] as the transport layer.

pub mod reconnect;
pub mod stream;
pub mod tcp;
pub mod tls;

use std::collections::HashMap;
use std::io::Cursor;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use std::time::Duration;

use self::stream::Stream;
use self::tcp::TcpStream;
use self::tls::{TlsConnector, TlsStream};

use super::protocol::api::{Call, Eval, Execute, Ping, Request, ResponseBody};
use super::protocol::{self, Protocol, SyncIndex};
use crate::error;
use crate::error::BoxError;
use crate::fiber;
use crate::fiber::r#async::oneshot;
use crate::fiber::r#async::timeout::{self, IntoTimeout as _};
use crate::fiber::r#async::IntoOnDrop as _;
use crate::fiber::FiberId;
use crate::fiber::NoYieldsRefCell;
use crate::tuple::{ToTupleBuffer, Tuple};
use crate::unwrap_ok_or;

use futures::{AsyncReadExt, AsyncWriteExt};

#[deprecated = "use `ClientError` instead"]
pub type Error = ClientError;

/// Error returned by [`Client`].
#[derive(thiserror::Error, Debug)]
pub enum ClientError {
    /// The connection was closed because of this error.
    ///
    /// The error is wrapped in a [`Arc`], because some libraries require
    /// error types to implement [`Sync`], which isn't implemented for [`Rc`].
    #[error("{0}")]
    ConnectionClosed(Arc<crate::error::Error>),

    /// Error happened during encoding of the request.
    ///
    /// The error is wrapped in a [`Arc`], because some libraries require
    /// error types to implement [`Sync`], which isn't implemented for [`Rc`].
    #[error("{0}")]
    RequestEncode(crate::error::Error),

    /// Error happened during decoding of the response.
    ///
    /// The error is wrapped in a [`Arc`], because some libraries require
    /// error types to implement [`Sync`], which isn't implemented for [`Rc`].
    #[error("{0}")]
    ResponseDecode(crate::error::Error),

    /// Service responded with an error.
    ///
    /// The error is wrapped in a [`Arc`], because some libraries require
    /// error types to implement [`Sync`], which isn't implemented for [`Rc`].
    #[error("{0}")]
    ErrorResponse(BoxError),
}

impl From<ClientError> for crate::error::Error {
    #[inline(always)]
    fn from(err: ClientError) -> Self {
        match err {
            ClientError::ConnectionClosed(err) => crate::error::Error::ConnectionClosed(err),
            ClientError::RequestEncode(err) => err,
            ClientError::ResponseDecode(err) => err,
            ClientError::ErrorResponse(err) => crate::error::Error::Remote(err),
        }
    }
}

#[derive(Clone, Debug)]
enum State {
    Alive,
    ClosedManually,
    /// This can only be [`Error::ConnectionClosed`].
    ClosedWithError(Arc<error::Error>),
}

impl State {
    fn is_alive(&self) -> bool {
        matches!(self, Self::Alive)
    }

    fn is_closed(&self) -> bool {
        !self.is_alive()
    }
}

/// A request waiting for its response.
#[derive(Debug)]
struct Waiter {
    /// [`Request::prepare_response_body`] of the request.
    prepare: fn(&[u8]) -> Result<ResponseBody, error::Error>,
    tx: oneshot::Sender<Result<ResponseBody, ClientError>>,
}

#[derive(Debug)]
struct ClientInner {
    protocol: Protocol,
    awaiting_response: HashMap<SyncIndex, Waiter>,
    state: State,
    /// The same tcp stream sender & receiver fibers a working with. Only stored
    /// here for closing.
    stream: Stream,
    sender_fiber_id: Option<FiberId>,
    receiver_fiber_id: Option<FiberId>,
    clients_count: usize,
    /// See [`Client::received_count`].
    received_count: u64,
    /// Woken when a message is received or the connection is closed, see
    /// [`Client::wait_received`].
    received_wakers: Vec<Waker>,
}

impl ClientInner {
    /// `protocol` has passed the handshake, see [`handshake`].
    pub fn new(protocol: Protocol, stream: Stream) -> Self {
        debug_assert!(protocol.is_ready());
        Self {
            protocol,
            awaiting_response: HashMap::new(),
            state: State::Alive,
            stream,
            sender_fiber_id: None,
            receiver_fiber_id: None,
            clients_count: 1,
            received_count: 0,
            received_wakers: Vec::new(),
        }
    }
}

/// Wakes sender if `protocol` has new outgoing data.
fn maybe_wake_sender(client: &ClientInner) {
    if client.protocol.ready_outgoing_len() == 0 {
        // No point in waking the sender if there's nothing to send
        return;
    }
    if let Some(id) = client.sender_fiber_id {
        fiber::wakeup(id);
    }
}

/// Actual client that can be used to send and receive messages to tarantool instance.
///
/// Can be cloned and moved into different fibers for connection to be reused.
///
/// See [`super::client`] for examples and [`AsClient`] trait for API.
// WARNING: Attention should be payed not to borrow inner client across await and yield points.
#[derive(Debug)]
pub struct Client(Rc<NoYieldsRefCell<ClientInner>>);

impl Client {
    /// Creates a new client and tries to establish connection
    /// to `url:port`
    ///
    /// Returns once the peer has greeted the client and, if the config asks
    /// for it, accepted IPROTO_ID and authenticated it. So a request is
    /// written to the connection as soon as it is sent, and never waits in
    /// the client for the handshake.
    ///
    /// # Errors
    /// Error is returned if an attempt to connect failed, the handshake
    /// included: always [`ClientError::ConnectionClosed`].
    pub async fn connect(url: &str, port: u16) -> Result<Self, ClientError> {
        Self::connect_with_config(url, port, Default::default()).await
    }

    /// Creates a new client and tries to establish connection
    /// to `url:port` with given timeout. When timeout is None
    /// function behaves as a synchronous.
    ///
    /// Takes explicit `config` in comparison to [`Client::connect`]
    /// where default values are used.
    ///
    /// # Errors
    /// Error is returned if an attempt to connect failed.
    pub async fn connect_with_config(
        url: &str,
        port: u16,
        config: protocol::Config,
    ) -> Result<Self, ClientError> {
        Self::connect_with_config_and_tls(url, port, config, None).await
    }

    /// Same as [`Client::connect_with_config`], over TLS if `tls_connector` is
    /// given. [`protocol::Config::connect_timeout`] covers the TLS handshake
    /// and the iproto handshake too.
    pub async fn connect_with_config_and_tls(
        url: &str,
        port: u16,
        config: protocol::Config,
        tls_connector: Option<TlsConnector>,
    ) -> Result<Self, ClientError> {
        let deadline = config
            .connect_timeout
            .map(|timeout| fiber::clock().saturating_add(timeout));
        let timeout = config.connect_timeout.unwrap_or(Duration::MAX);
        let tcp_stream = TcpStream::connect_timeout_async(url, port, timeout)
            .await
            .map_err(connection_closed)?;

        let mut protocol = Protocol::with_config(config);
        let establish = async {
            let mut stream = match tls_connector {
                Some(tls_connector) => {
                    let tls_stream = TlsStream::connect(&tls_connector, tcp_stream, url)
                        .await
                        .map_err(connection_closed)?;
                    Stream::Secure(tls_stream)
                }
                None => Stream::Plain(tcp_stream),
            };
            handshake(&mut stream, &mut protocol).await?;
            Ok::<_, ClientError>(stream)
        };
        let stream = match deadline {
            Some(deadline) => establish.deadline(deadline).await.map_err(|e| match e {
                timeout::Error::Expired => connection_closed(tcp::Error::Timeout),
                timeout::Error::Failed(e) => e,
            })?,
            None => establish.await?,
        };

        let client = ClientInner::new(protocol, stream.clone());
        let client = Rc::new(NoYieldsRefCell::new(client));

        let receiver_fiber_id = fiber::Builder::new()
            .func_async(receiver(client.clone(), stream.clone()))
            .name(format!("iproto-in/{url}:{port}"))
            .start_non_joinable()
            .unwrap();

        let sender_fiber_id = fiber::Builder::new()
            .func_async(sender(client.clone(), stream))
            .name(format!("iproto-out/{url}:{port}"))
            .start_non_joinable()
            .unwrap();

        {
            let mut client_mut = client.borrow_mut();
            client_mut.receiver_fiber_id = Some(receiver_fiber_id);
            client_mut.sender_fiber_id = Some(sender_fiber_id);
        }

        Ok(Self(client))
    }

    /// The number of messages received over the connection since the
    /// handshake, responses to the requests whose futures were dropped
    /// included. Tells whether the peer has sent anything since a moment, e.g.
    /// whether a connection is alive though nobody waits for its responses.
    pub fn received_count(&self) -> u64 {
        self.0.borrow().received_count
    }

    /// Waits until [`Self::received_count`] is no longer `count`, or until the
    /// connection is closed, e.g. by the peer.
    pub async fn wait_received(&self, count: u64) {
        std::future::poll_fn(|cx| {
            let mut client = self.0.borrow_mut();
            if client.received_count != count || client.state.is_closed() {
                return Poll::Ready(());
            }
            let waker = cx.waker();
            if !client.received_wakers.iter().any(|w| w.will_wake(waker)) {
                client.received_wakers.push(waker.clone());
            }
            Poll::Pending
        })
        .await
    }

    fn check_state(&self) -> Result<(), Arc<error::Error>> {
        match &self.0.borrow().state {
            State::Alive => Ok(()),
            State::ClosedManually => unreachable!("All client handles are dropped at this point"),
            State::ClosedWithError(err) => Err(err.clone()),
        }
    }
}

/// Generic API for an entity that behaves as Tarantool Client.
#[async_trait::async_trait(?Send)]
pub trait AsClient {
    /// Send [`Request`] and wait for response.
    /// This function yields.
    ///
    /// # Errors
    /// In case of `ClosedWithErr` it is suggested to recreate the connection.
    /// Other errors are self-descriptive.
    async fn send<R: Request>(&self, request: &R) -> Result<R::Response, ClientError>;

    /// Execute a PING command.
    async fn ping(&self) -> Result<(), ClientError> {
        self.send(&Ping).await
    }

    /// Call a remote stored procedure.
    ///
    /// `conn.call("func", &("1", "2", "3"))` is the remote-call equivalent of `func('1', '2', '3')`.
    /// That is, `conn.call` is a remote stored-procedure call.
    /// The return from `conn.call` is whatever the function returns.
    async fn call<T>(&self, fn_name: &str, args: &T) -> Result<Tuple, ClientError>
    where
        T: ToTupleBuffer + ?Sized,
    {
        self.send(&Call { fn_name, args }).await
    }

    /// Evaluates and executes the expression in Lua-string, which may be any statement or series of statements.
    ///
    /// An execute privilege is required; if the user does not have it, an administrator may grant it with
    /// `box.schema.user.grant(username, 'execute', 'universe')`.
    ///
    /// To ensure that the return from `eval` is whatever the Lua expression returns, begin the Lua-string with the
    /// word `return`.
    async fn eval<T>(&self, expr: &str, args: &T) -> Result<Tuple, ClientError>
    where
        T: ToTupleBuffer + ?Sized,
    {
        self.send(&Eval { args, expr }).await
    }

    /// Execute sql query remotely.
    async fn execute<T>(&self, sql: &str, bind_params: &T) -> Result<Vec<Tuple>, ClientError>
    where
        T: ToTupleBuffer + ?Sized,
    {
        self.send(&Execute { sql, bind_params }).await
    }
}

#[async_trait::async_trait(?Send)]
impl AsClient for Client {
    async fn send<R: Request>(&self, request: &R) -> Result<R::Response, ClientError> {
        if let Err(e) = self.check_state() {
            return Err(ClientError::ConnectionClosed(e));
        }

        let res = self.0.borrow_mut().protocol.send_request(request);
        let sync = unwrap_ok_or!(res,
            Err(e) => {
                return Err(ClientError::RequestEncode(e));
            }
        );

        let (tx, rx) = oneshot::channel();
        let waiter = Waiter {
            prepare: R::prepare_response_body,
            tx,
        };
        self.0.borrow_mut().awaiting_response.insert(sync, waiter);
        maybe_wake_sender(&self.0.borrow());
        // Cleanup `awaiting_response` entry in case of `send` future cancelation
        // at this `.await`.
        // `send` can be canceled for example with `Timeout`.
        let body = rx
            .on_drop(|| {
                let _ = self.0.borrow_mut().awaiting_response.remove(&sync);
            })
            .await
            .expect("Channel should be open")?;
        R::decode_prepared_response(body).map_err(response_error)
    }
}

fn connection_closed(e: impl Into<error::Error>) -> ClientError {
    ClientError::ConnectionClosed(Arc::new(e.into()))
}

/// Reads the greeting and passes IPROTO_ID and authentication, if `protocol`
/// is configured for them, so that `protocol` [`Protocol::is_ready`].
///
/// Done before the client is created, so no request is encoded before it. A
/// request encoded while the handshake was in progress would wait for it in
/// the client, and go out once it is done, even if its future had been dropped
/// by then: its caller may have reported it failed already.
async fn handshake(stream: &mut Stream, protocol: &mut Protocol) -> Result<(), ClientError> {
    let mut buf = Vec::new();
    while !protocol.is_ready() {
        let outgoing = protocol.take_outgoing_data();
        if !outgoing.is_empty() {
            stream
                .write_all(&outgoing)
                .await
                .map_err(connection_closed)?;
        }
        buf.resize(protocol.read_size_hint(), 0);
        stream
            .read_exact(&mut buf)
            .await
            .map_err(connection_closed)?;
        protocol
            .process_incoming(&mut Cursor::new(&buf[..]))
            .map_err(connection_closed)?;
    }
    Ok(())
}

/// Converts an error of preparing or decoding a response. A decoder may return
/// an error the response carries.
fn response_error(e: error::Error) -> ClientError {
    match e {
        error::Error::Remote(e) => ClientError::ErrorResponse(e),
        e => ClientError::ResponseDecode(e),
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let clients_count = self.0.borrow().clients_count;
        if clients_count == 1 {
            let mut client = self.0.borrow_mut();
            // Stop fibers
            client.state = State::ClosedManually;

            let receiver_fiber_id = client.receiver_fiber_id;
            let sender_fiber_id = client.sender_fiber_id;

            // We need to close the stream here, because otherwise receiver will
            // never wake up, because our async runtime blocks forever until the
            // future is ready.
            if let Err(e) = client.stream.shutdown() {
                crate::say_error!("Client::drop: failed closing iproto stream: {e}");
            }

            // Drop ref before executing code that switches fibers.
            drop(client);

            // Cancel the worker fibers and wake them up so they can exit their loops
            if let Some(id) = receiver_fiber_id {
                fiber::cancel(id);
                fiber::wakeup(id);
            }

            if let Some(id) = sender_fiber_id {
                fiber::cancel(id);
                fiber::wakeup(id);
            }
        } else {
            self.0.borrow_mut().clients_count -= 1;
        }
    }
}

impl Clone for Client {
    fn clone(&self) -> Self {
        self.0.borrow_mut().clients_count += 1;
        Self(self.0.clone())
    }
}

macro_rules! handle_result {
    ($client:expr, $e:expr) => {
        match $e {
            Ok(value) => value,
            Err(err) => {
                let err = Arc::new(error::Error::from(err));
                // Notify all subscribers on closing
                let subscriptions: HashMap<_, _> = $client.awaiting_response.drain().collect();
                for (_, subscription) in subscriptions {
                    // We don't care about errors at this point
                    let _ = subscription
                        .tx
                        .send(Err(ClientError::ConnectionClosed(err.clone())));
                }
                $client.state = State::ClosedWithError(err);
                for waker in $client.received_wakers.drain(..) {
                    waker.wake();
                }
                return;
            }
        }
    };
}

/// The sender and the receiver keep a buffer only up to this capacity, so that
/// a rare large message does not hold its memory for the lifetime of the
/// connection.
const MAX_KEPT_BUFFER_CAPACITY: usize = 1024 * 1024;

/// Sender work loop. Yields on each iteration and during awaits.
async fn sender(client: Rc<NoYieldsRefCell<ClientInner>>, mut writer: impl AsyncWriteExt + Unpin) {
    // The sender and the protocol swap two buffers: new requests are encoded
    // into one while the other is being written. Once both have grown to the
    // usual size of the traffic, a send needs no allocations.
    let mut data = Vec::new();
    loop {
        if client.borrow().state.is_closed() || fiber::is_cancelled() {
            return;
        }
        client.borrow_mut().protocol.swap_outgoing_data(&mut data);
        if data.is_empty() {
            // Wait for explicit wakeup, it should happen when there is new outgoing data
            fiber::fiber_yield();
        } else {
            let result = writer.write_all(&data).await;
            handle_result!(client.borrow_mut(), result);
            if data.capacity() > MAX_KEPT_BUFFER_CAPACITY {
                data = Vec::new();
            }
        }
    }
}

/// Prepares the receive buffer for a read that completes a message of `size`
/// bytes, where `buf[start..end]` holds the received bytes that are not
/// processed yet. Moves them to the front of the buffer and makes the buffer
/// long enough for the message.
fn make_room(buf: &mut Vec<u8>, start: &mut usize, end: &mut usize, size: usize) {
    // Room past the message lets a read bring the start of the next one.
    // Without it each message about as long as the buffer would take two
    // reads and a move of its body.
    let len = size + 4096;
    if buf.capacity() > MAX_KEPT_BUFFER_CAPACITY && len <= MAX_KEPT_BUFFER_CAPACITY {
        // The buffer has grown for a large message, and the next one is small:
        // keep the unprocessed bytes in a new buffer and free the large one.
        let mut small = Vec::with_capacity(len);
        small.extend_from_slice(&buf[*start..*end]);
        *buf = small;
    } else if *start > 0 {
        // Move the incomplete message to the front, so that the message fits
        // once the buffer is at least `size` bytes long.
        buf.copy_within(*start..*end, 0);
    }
    *end -= *start;
    *start = 0;
    if buf.len() < len {
        buf.resize(len, 0);
    }
}

/// Receiver work loop. Yields on each iteration and during awaits.
// Clippy falsely reports that we're holding a `NoYieldsRefCell` reference across an
// `await`, even though we're explicitly dropping the reference right before
// awaiting. Thank you clippy, very helpful!
#[allow(clippy::await_holding_refcell_ref)]
async fn receiver(
    client_cell: Rc<NoYieldsRefCell<ClientInner>>,
    mut reader: impl AsyncReadExt + Unpin,
) {
    // `buf[start..end]` holds the received bytes that are not processed yet.
    // A read takes as much as the free part of the buffer holds, so one read
    // usually brings several responses, where reading by the size hint took at
    // least two for each. Over plain TCP each read is a syscall.
    let mut buf = Vec::new();
    let mut start = 0;
    let mut end = 0;
    loop {
        let client = client_cell.borrow();
        if client.state.is_closed() || fiber::is_cancelled() {
            return;
        }

        let size = client.protocol.read_size_hint();

        // Reference must be dropped before yielding.
        drop(client);

        if end - start < size {
            make_room(&mut buf, &mut start, &mut end, size);
            let res = match reader.read(&mut buf[end..]).await {
                // The peer has closed the connection.
                Ok(0) => Err(std::io::ErrorKind::UnexpectedEof.into()),
                res => res,
            };
            let mut client = client_cell.borrow_mut();
            end += handle_result!(client, res);
            continue;
        }

        let mut client = client_cell.borrow_mut();
        let message = &buf[start..start + size];
        start += size;

        let result = client.protocol.process_incoming_slice(message);
        let result = handle_result!(client, result);
        if let Some((sync, body)) = result {
            // The length of a message comes first, and gives `None`.
            client.received_count += 1;
            for waker in client.received_wakers.drain(..) {
                waker.wake();
            }
            if let Some(waiter) = client.awaiting_response.remove(&sync) {
                // The body is taken out of `buf` here, because the next read
                // overwrites it.
                let response = match body {
                    Ok(body) => (waiter.prepare)(body).map_err(response_error),
                    Err(e) => Err(ClientError::ErrorResponse(e)),
                };
                waiter
                    .tx
                    .send(response)
                    .expect("cannot be closed at this point");
            } else {
                // The request was cancelled, its response is not copied. Not
                // a warning: a caller may drop a request it no longer needs,
                // as a timed out one, and net.box skips such a response too.
                crate::say_verbose!("received unwaited message for {sync:?}");
            }
        }
        // A response puts nothing to send, as the handshake is done before
        // the receiver starts, so the sender is not woken here.
    }
}

#[cfg(feature = "internal_test")]
mod tests {
    use super::*;
    use crate::error::TarantoolErrorCode;
    use crate::fiber::r#async::timeout;
    use crate::space::Space;
    use crate::test::util::listen_port;
    #[cfg(feature = "picodata")]
    use crate::test::util::{get_tls_connector, tls_listen_port};
    use std::time::Duration;

    async fn test_client() -> Client {
        Client::connect_with_config(
            "127.0.0.1",
            listen_port(),
            protocol::Config {
                creds: Some(("test_user".into(), "password".into())),
                auth_method: crate::auth::AuthMethod::ChapSha1,
                ..Default::default()
            },
        )
        .timeout(Duration::from_secs(3))
        .await
        .unwrap()
    }

    #[cfg(feature = "picodata")]
    async fn test_tls_client() -> Client {
        Client::connect_with_config_and_tls(
            "127.0.0.1",
            tls_listen_port(),
            protocol::Config {
                creds: Some(("test_user".into(), "password".into())),
                auth_method: crate::auth::AuthMethod::ChapSha1,
                ..Default::default()
            },
            Some(get_tls_connector()),
        )
        .timeout(Duration::from_secs(3))
        .await
        .unwrap()
    }

    #[crate::test(tarantool = "crate")]
    async fn connect_with_timeout() {
        // Without timeout, the connection hangs on address like this
        let client = Client::connect_with_config(
            "123123", // Invalid host
            listen_port(),
            protocol::Config {
                connect_timeout: Some(Duration::from_secs(1)),
                ..Default::default()
            },
        );
        let res = client.await.unwrap_err();
        if cfg!(target_os = "macos") {
            assert!(res.to_string().contains("No route to host"));
        } else {
            assert_eq!(res.to_string(), "connect timeout");
        }
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_connect_with_timeout() {
        // Without timeout, the connection hangs on address like this
        let client = Client::connect_with_config_and_tls(
            "123123", // Invalid host
            tls_listen_port(),
            protocol::Config {
                connect_timeout: Some(Duration::from_secs(1)),
                ..Default::default()
            },
            Some(get_tls_connector()),
        );
        let res = client.await.unwrap_err();
        if cfg!(target_os = "macos") {
            assert!(res.to_string().contains("No route to host"));
        } else {
            assert_eq!(res.to_string(), "connect timeout");
        }
    }

    /// `connect` returns only once the peer has greeted the client, so that no
    /// request waits in the client for the handshake. `connect_timeout` covers
    /// the wait for the greeting.
    #[crate::test(tarantool = "crate")]
    async fn connect_waits_for_greeting() {
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let greet_after = Duration::from_millis(300);
        let server = std::thread::spawn(move || {
            // The first connection is never greeted, though the kernel has
            // completed its TCP handshake, so it is connected for the client.
            let (silent, _) = listener.accept().unwrap();
            let (mut stream, _) = listener.accept().unwrap();
            std::thread::sleep(greet_after);
            let mut greeting = [b' '; 128];
            greeting[64..108].fill(b'A'); // base64 salt
            stream.write_all(&greeting).unwrap();
            (silent, stream)
        });
        let config = |timeout| {
            let mut config = protocol::Config::default();
            config.connect_timeout = Some(timeout);
            config
        };

        // The deadline of `connect` is counted by the fiber clock.
        let elapsed = |started: crate::time::Instant| fiber::clock().duration_since(started);
        let started = fiber::clock();
        let timeout = Duration::from_millis(100);
        let err = Client::connect_with_config("127.0.0.1", port, config(timeout))
            .await
            .unwrap_err();
        assert!(matches!(err, ClientError::ConnectionClosed(_)), "{err:?}");
        assert_eq!(err.to_string(), "connect timeout");
        assert!(elapsed(started) >= timeout);

        let started = fiber::clock();
        let client = Client::connect_with_config("127.0.0.1", port, config(Duration::from_secs(3)))
            .await
            .unwrap();
        assert!(elapsed(started) >= greet_after - timeout);
        drop(client);
        server.join().unwrap();
    }

    /// A fiber cancelled while it waits for the greeting yields, so that
    /// `connect_timeout` expires. Before, the fiber polled the socket again
    /// and again without yielding, and the thread hung until the peer wrote or
    /// closed the connection.
    #[crate::test(tarantool = "crate")]
    fn cancelled_connect_yields() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        // The kernel completes the TCP handshake, and nobody greets. Closing
        // the listener resets the connection.
        let close_after = Duration::from_secs(1);
        let server = std::thread::spawn(move || {
            std::thread::sleep(close_after);
            drop(listener);
        });

        let started = std::time::Instant::now();
        let connect = fiber::start(move || {
            let mut config = protocol::Config::default();
            config.connect_timeout = Some(Duration::from_millis(100));
            fiber::block_on(Client::connect_with_config("127.0.0.1", port, config))
        });
        fiber::sleep(Duration::from_millis(20));
        connect.cancel();
        let err = connect.join().unwrap_err();
        assert_eq!(err.to_string(), "connect timeout");
        assert!(started.elapsed() < close_after);
        server.join().unwrap();
    }

    #[crate::test(tarantool = "crate")]
    async fn connect() {
        let _client = Client::connect("127.0.0.1", listen_port()).await.unwrap();
    }

    /// `received_count` counts the responses to the requests whose futures
    /// were dropped too, as they show the connection alive as well.
    #[crate::test(tarantool = "crate")]
    async fn received_count_counts_responses_to_dropped_requests() {
        let client = test_client().await;
        let received = client.received_count();
        client.ping().await.unwrap();
        assert_eq!(client.received_count(), received + 1);

        let dropped = client
            .eval("require('fiber').sleep(0.1)", &())
            .timeout(Duration::from_millis(10))
            .await;
        assert!(matches!(dropped, Err(timeout::Error::Expired)));
        assert_eq!(client.received_count(), received + 1);
        crate::fiber::r#async::sleep(Duration::from_millis(200)).await;
        assert_eq!(client.received_count(), received + 2);
    }

    /// `wait_received` ends once a message comes, the response to a dropped
    /// request included, or once the peer closes the connection.
    #[crate::test(tarantool = "crate")]
    async fn wait_received_ends_on_message_or_close() {
        use std::io::Write;

        // Must end once the event comes, not at the timeout: there `timeout`
        // polls the future once more and finds it ready.
        async fn wait_received(client: &Client, count: u64) {
            let started = crate::time::Instant::now_fiber();
            let wait = async {
                client.wait_received(count).await;
                Ok::<_, ()>(())
            };
            wait.timeout(Duration::from_secs(1)).await.unwrap();
            assert!(started.elapsed() < Duration::from_millis(500));
        }

        let client = test_client().await;
        let received = client.received_count();
        let dropped = client
            .eval("require('fiber').sleep(0.1)", &())
            .timeout(Duration::from_millis(10))
            .await;
        assert!(matches!(dropped, Err(timeout::Error::Expired)));
        wait_received(&client, received).await;
        assert_eq!(client.received_count(), received + 1);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        // Greets the client and closes the connection a bit later.
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut greeting = [b' '; 128];
            greeting[64..108].fill(b'A'); // base64 salt
            stream.write_all(&greeting).unwrap();
            std::thread::sleep(Duration::from_millis(100));
        });
        let client = Client::connect("127.0.0.1", port).await.unwrap();
        wait_received(&client, client.received_count()).await;
        assert!(client.ping().await.is_err());
        server.join().unwrap();
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_connect() {
        let _client = Client::connect_with_config_and_tls(
            "127.0.0.1",
            tls_listen_port(),
            protocol::Config::default(),
            Some(get_tls_connector()),
        )
        .await
        .unwrap();
    }

    #[crate::test(tarantool = "crate")]
    async fn connect_failure() {
        // Can be any other unused port
        let err = Client::connect("127.0.0.1", 0).await.unwrap_err();
        assert!(matches!(dbg!(err), ClientError::ConnectionClosed(_)))
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_connect_failure() {
        let err = Client::connect_with_config_and_tls(
            "127.0.0.1",
            0,
            protocol::Config::default(),
            Some(get_tls_connector()),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ClientError::ConnectionClosed(_)))
    }

    async fn test_ping(client: Client) {
        for _ in 0..5 {
            client.ping().timeout(Duration::from_secs(3)).await.unwrap();
        }
    }

    #[crate::test(tarantool = "crate")]
    async fn ping() {
        test_ping(test_client().await).await;
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_ping() {
        test_ping(test_tls_client().await).await;
    }

    #[crate::test(tarantool = "crate")]
    async fn connect_with_cluster_uuid_and_ping() {
        // Ensure that sending cluster_uuid via IPROTO_ID does not break vanilla Tarantool.
        let client = Client::connect_with_config(
            "127.0.0.1",
            listen_port(),
            protocol::Config {
                creds: Some(("test_user".into(), "password".into())),
                auth_method: crate::auth::AuthMethod::ChapSha1,
                cluster_uuid: Some("11111111-2222-3333-4444-555555555555".into()),
                ..Default::default()
            },
        )
        .timeout(Duration::from_secs(3))
        .await
        .unwrap();

        client.ping().timeout(Duration::from_secs(3)).await.unwrap();
    }

    fn test_ping_concurrent(client: Client) {
        let fiber_a = fiber::start_async(async {
            client.ping().timeout(Duration::from_secs(3)).await.unwrap()
        });
        let fiber_b = fiber::start_async(async {
            client.ping().timeout(Duration::from_secs(3)).await.unwrap()
        });
        fiber_a.join();
        fiber_b.join();
    }

    #[crate::test(tarantool = "crate")]
    fn ping_concurrent() {
        let client = fiber::block_on(test_client());
        test_ping_concurrent(client);
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn tls_ping_concurrent() {
        let client = fiber::block_on(test_tls_client());
        test_ping_concurrent(client);
    }

    async fn test_execute(client: Client, key1: u64, key2: u64) {
        Space::find("test_s1")
            .unwrap()
            .insert(&(key1, "6001"))
            .unwrap();
        Space::find("test_s1")
            .unwrap()
            .insert(&(key2, "6002"))
            .unwrap();

        let lua = crate::lua_state();
        // Error is silently ignored on older versions, before 'compat' was introduced.
        _ = lua.exec("require'compat'.sql_seq_scan_default = 'old'");

        let result = client
            .execute(r#"SELECT * FROM "test_s1""#, &())
            .timeout(Duration::from_secs(3))
            .await
            .unwrap();
        assert!(result.len() >= 2);

        let result = client
            .execute(r#"SELECT * FROM "test_s1" WHERE "id" = ?"#, &(key2,))
            .timeout(Duration::from_secs(3))
            .await
            .unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(
            result.first().unwrap().decode::<(u64, String)>().unwrap(),
            (key2, "6002".into())
        );
    }

    #[crate::test(tarantool = "crate")]
    async fn execute() {
        let client = test_client().await;
        test_execute(client, 6001, 6002).await;
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_execute() {
        let client = test_tls_client().await;
        test_execute(client, 6003, 6004).await;
    }

    async fn test_call(client: Client) {
        let result = client
            .call("test_stored_proc", &(1, 2))
            .timeout(Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(result.decode::<(i32,)>().unwrap(), (3,));
    }

    #[crate::test(tarantool = "crate")]
    async fn call() {
        let client = test_client().await;
        test_call(client).await;
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_call() {
        let client = test_tls_client().await;
        test_call(client).await;
    }

    #[crate::test(tarantool = "crate")]
    async fn invalid_call() {
        let client = test_client().await;

        let err = client
            .call("unexistent_proc", &())
            .timeout(Duration::from_secs(3))
            .await
            .unwrap_err();

        let err = error::Error::from(err);
        let error::Error::Remote(err) = err else {
            panic!()
        };

        assert_eq!(err.error_code(), TarantoolErrorCode::NoSuchProc as u32);

        #[rustfmt::skip]
        assert_eq!(err.to_string(), "NoSuchProc: Procedure 'unexistent_proc' is not defined");
    }

    #[crate::test(tarantool = "crate")]
    async fn eval() {
        let client = test_client().await;

        // Ok result
        let result = client
            .eval("return ...", &(1, 2))
            .timeout(Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(result.decode::<(i32, i32)>().unwrap(), (1, 2));

        // Error result
        let err = client
            .eval("box.error(420)", &())
            .timeout(Duration::from_secs(3))
            .await
            .unwrap_err();

        let err = error::Error::from(err);
        let error::Error::Remote(err) = err else {
            panic!()
        };

        assert_eq!(err.error_code(), 420);
    }

    #[crate::test(tarantool = "crate")]
    async fn cancelled_request_leaves_no_response() {
        let client = test_client().await;
        // The response comes after the request is cancelled.
        let err = client
            .eval("require('fiber').sleep(0.1)", &())
            .timeout(Duration::from_millis(10))
            .await
            .unwrap_err();
        assert!(matches!(err, timeout::Error::Expired));
        // This one ends later, so its response comes after the first one.
        client
            .eval("require('fiber').sleep(0.2)", &())
            .timeout(Duration::from_secs(3))
            .await
            .unwrap();
        assert!(client.0.borrow().awaiting_response.is_empty());
    }

    #[crate::test(tarantool = "crate")]
    async fn request_dropped_after_its_response() {
        let client = test_client().await;
        let mut call = client.eval("return 1", &());
        assert!(futures::poll!(call.as_mut()).is_pending());
        // The receiver hands the response over to the request.
        let deadline = fiber::clock().saturating_add(Duration::from_secs(3));
        while !client.0.borrow().awaiting_response.is_empty() {
            assert!(fiber::clock() < deadline);
            fiber::sleep(Duration::from_millis(1));
        }
        drop(call);
        client.ping().timeout(Duration::from_secs(3)).await.unwrap();
    }

    /// A ping whose decoder returns an error, as if the response carried it.
    struct RemoteErrorPing;

    impl Request for RemoteErrorPing {
        const TYPE: protocol::codec::IProtoType = protocol::codec::IProtoType::Ping;
        type Response = ();

        fn encode_body(&self, out: &mut impl std::io::Write) -> Result<(), error::Error> {
            Ping.encode_body(out)
        }

        fn decode_response_body(
            _: &mut std::io::Cursor<Vec<u8>>,
        ) -> Result<Self::Response, error::Error> {
            let e = BoxError::new(TarantoolErrorCode::ProcC, "from the decoder");
            Err(error::Error::Remote(e))
        }
    }

    #[crate::test(tarantool = "crate")]
    async fn decoder_error_is_error_response() {
        let client = test_client().await;
        let err = client
            .send(&RemoteErrorPing)
            .timeout(Duration::from_secs(3))
            .await
            .unwrap_err();
        let timeout::Error::Failed(ClientError::ErrorResponse(e)) = err else {
            panic!("{err}");
        };
        assert_eq!(e.message(), "from the decoder");
    }

    /// Starts a server that answers the requests of one connection, without
    /// auth, with the bodies in turn. Returns its port.
    const FAKE_SERVER: &str = r#"
        local bit = require('bit')
        local msgpack = require('msgpack')
        local socket = require('socket')
        local bodies = {
            '\xde\x00\x01\x30\x01', -- {DATA: 1} with a map16 header
            '\x81\x30\x92\x01',      -- {DATA: [1, <missing>]}
            '\x81\x30\x91\x2a',      -- {DATA: [42]}
        }
        local function size(n)
            return string.char(0xce,
                bit.band(bit.rshift(n, 24), 0xff), bit.band(bit.rshift(n, 16), 0xff),
                bit.band(bit.rshift(n, 8), 0xff), bit.band(n, 0xff))
        end
        fake_iproto_server = socket.tcp_server('127.0.0.1', 0, function(s)
            local salt = string.rep('A', 44)
            s:write(string.rep(' ', 63) .. '\n' .. salt .. string.rep(' ', 19) .. '\n')
            for _, body in ipairs(bodies) do
                local len = s:read(5)
                if len == nil or #len < 5 then return end
                local header = msgpack.decode(s:read(msgpack.decode(len)))
                local map = setmetatable({[0] = 0, [1] = header[1], [5] = 1},
                    {__serialize = 'map'})
                local response = msgpack.encode(map) .. body
                s:write(size(#response) .. response)
            end
        end)
        return fake_iproto_server:name().port
    "#;

    #[crate::test(tarantool = "crate")]
    async fn malformed_response_fails_its_request_only() {
        let lua = crate::lua_state();
        let port: u16 = lua.eval(FAKE_SERVER).unwrap();
        let client = Client::connect("127.0.0.1", port).await.unwrap();
        for _ in 0..2 {
            let err = client
                .call("f", &())
                .timeout(Duration::from_secs(3))
                .await
                .unwrap_err();
            assert!(
                matches!(err, timeout::Error::Failed(ClientError::ResponseDecode(_))),
                "{err}"
            );
        }
        let tuple = client
            .call("f", &())
            .timeout(Duration::from_secs(3))
            .await
            .unwrap();
        assert_eq!(tuple.decode::<(u8,)>().unwrap(), (42,));
        lua.exec("fake_iproto_server:close()").unwrap();
    }

    #[crate::test(tarantool = "crate")]
    fn make_room_frees_large_buffer() {
        let large = || {
            let mut buf = vec![0; 2 * MAX_KEPT_BUFFER_CAPACITY];
            buf[100..105].copy_from_slice(b"tail!");
            buf
        };

        // The next message is small: the large buffer is freed, the
        // unprocessed bytes stay.
        let mut buf = large();
        let (mut start, mut end) = (100, 105);
        make_room(&mut buf, &mut start, &mut end, 5);
        assert_eq!((start, end), (0, 5));
        assert_eq!(&buf[..5], b"tail!");
        assert!(buf.len() >= 5 + 4096);
        assert!(buf.capacity() <= MAX_KEPT_BUFFER_CAPACITY);

        // The next message is large too: the buffer is kept.
        let mut buf = large();
        let ptr = buf.as_ptr();
        let (mut start, mut end) = (100, 105);
        make_room(&mut buf, &mut start, &mut end, MAX_KEPT_BUFFER_CAPACITY);
        assert_eq!((start, end), (0, 5));
        assert_eq!(&buf[..5], b"tail!");
        assert_eq!(buf.as_ptr(), ptr);
    }

    #[crate::test(tarantool = "crate")]
    async fn large_response_then_small() {
        let client = test_client().await;
        let len = 2 * MAX_KEPT_BUFFER_CAPACITY;
        let large = || async {
            let t = client
                .eval("return string.rep('x', ...)", &(len,))
                .timeout(Duration::from_secs(3))
                .await
                .unwrap();
            let (s,): (String,) = t.decode().unwrap();
            assert_eq!(s.len(), len);
        };

        large().await;
        // The receive buffer is cut back here.
        for _ in 0..3 {
            client.ping().timeout(Duration::from_secs(3)).await.unwrap();
        }
        large().await;
    }

    /// A regression test for https://git.picodata.io/picodata/picodata/tarantool-module/-/merge_requests/302
    #[crate::test(tarantool = "crate")]
    async fn client_count_regression() {
        let client = test_client().await;
        // Should close sender and receiver fibers
        client.0.borrow_mut().stream.shutdown().unwrap();
        // Receiver wakes and closes
        fiber::reschedule();

        let fiber_id = client.0.borrow().sender_fiber_id.unwrap();
        let fiber_exists = fiber::wakeup(fiber_id);
        debug_assert!(fiber_exists);

        // Sender wakes and closes
        fiber::reschedule();
        // Sender and receiver stopped and dropped their refs
        assert_eq!(Rc::strong_count(&client.0), 1);

        // Cloning a client produces 2 refs
        let client_clone = client.clone();
        assert_eq!(Rc::strong_count(&client.0), 2);
        // Here if client checked by Rc refs <= 3 it would assume it is the last and set state to ClosedManually
        drop(client_clone);
        assert_eq!(Rc::strong_count(&client.0), 1);

        // This would panic on unreachable if previous drop have set the state
        client.check_state().unwrap_err();
    }

    async fn test_concurrent_messages_one_fiber(client: Client) {
        let mut ping_futures = vec![];
        for _ in 0..10 {
            ping_futures.push(client.ping());
        }
        for res in futures::future::join_all(ping_futures).await {
            res.unwrap();
        }
    }

    #[crate::test(tarantool = "crate")]
    async fn concurrent_messages_one_fiber() {
        let client = test_client().await;
        test_concurrent_messages_one_fiber(client).await;
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_concurrent_messages_one_fiber() {
        let client = test_tls_client().await;
        test_concurrent_messages_one_fiber(client).await;
    }

    /// The receiver reads as much as its buffer holds, so it must split the
    /// bytes into responses wherever the reads end, and grow the buffer for a
    /// response longer than the buffer.
    #[crate::test(tarantool = "crate")]
    async fn responses_split_at_any_byte_or_merged() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        // Writes of a few bytes make a read end inside a size prefix or a body
        // and leave the start of the next response behind; the last round
        // writes all its responses at once.
        let chunk_sizes = [1, 2, 3, 7, usize::MAX];
        // Not periodic, so that a shift of its bytes shows.
        let payload: String = (0..1000).map(|i| format!("{i:04} ")).collect();
        let data = payload.clone();
        // A server answering a round of 3 pings per chunk size, the merged round
        // has a call instead of the second ping.
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_nodelay(true).unwrap();
            let mut greeting = [b' '; 128];
            greeting[64..108].fill(b'A'); // base64 salt
            stream.write_all(&greeting).unwrap();
            for chunk_size in chunk_sizes {
                let mut out = Vec::new();
                for i in 0..3 {
                    let mut size = [0; 5];
                    stream.read_exact(&mut size).unwrap();
                    let size = rmp::decode::read_u32(&mut &size[..]).unwrap();
                    let mut request = vec![0; size as usize];
                    stream.read_exact(&mut request).unwrap();
                    let mut header = &request[..];
                    let mut sync = None;
                    let mut request_type = None;
                    for _ in 0..rmp::decode::read_map_len(&mut header).unwrap() {
                        let key = rmp::decode::read_pfix(&mut header).unwrap();
                        let value: u64 = rmp::decode::read_int(&mut header).unwrap();
                        match key {
                            0x00 => request_type = Some(value),
                            0x01 => sync = Some(value),
                            _ => {}
                        }
                    }
                    // IPROTO_CALL
                    let is_call = request_type == Some(10);
                    assert_eq!(is_call, chunk_size == usize::MAX && i == 1);
                    let mut response = Vec::new();
                    rmp::encode::write_map_len(&mut response, 3).unwrap();
                    // IPROTO_REQUEST_TYPE (OK), IPROTO_SYNC, IPROTO_SCHEMA_VERSION
                    for (key, value) in [(0x00, 0), (0x01, sync.unwrap()), (0x05, 1)] {
                        rmp::encode::write_pfix(&mut response, key).unwrap();
                        rmp::encode::write_uint(&mut response, value).unwrap();
                    }
                    if chunk_size == usize::MAX && i == 1 {
                        // The body is longer than the buffer of the receiver
                        // (4 KB past the longest response so far) and comes after
                        // a response. Only the merged round has it: writing 5 KB
                        // in small chunks with a pause after each one takes too
                        // long.
                        rmp::encode::write_map_len(&mut response, 1).unwrap();
                        rmp::encode::write_pfix(&mut response, 0x30).unwrap(); // IPROTO_DATA
                        rmp::encode::write_array_len(&mut response, 1).unwrap();
                        rmp::encode::write_str(&mut response, &data).unwrap();
                    } else {
                        rmp::encode::write_map_len(&mut response, 0).unwrap();
                    }
                    rmp::encode::write_u32(&mut out, response.len() as u32).unwrap();
                    out.extend(response);
                }
                for chunk in out.chunks(chunk_size) {
                    stream.write_all(chunk).unwrap();
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        });

        let client = Client::connect("127.0.0.1", port).await.unwrap();
        let timeout = Duration::from_secs(3);
        for chunk_size in chunk_sizes {
            if chunk_size == usize::MAX {
                let (ping_1, call, ping_2) = futures::join!(
                    client.ping().timeout(timeout),
                    client.call("f", &()).timeout(timeout),
                    client.ping().timeout(timeout),
                );
                ping_1.unwrap();
                ping_2.unwrap();
                let (data,): (String,) = call.unwrap().decode().unwrap();
                assert_eq!(data, payload);
                continue;
            }
            let pings = (0..3).map(|_| client.ping().timeout(timeout));
            let pings = futures::future::join_all(pings).await;
            for res in pings {
                res.unwrap();
            }
        }
        server.join().unwrap();
    }

    #[crate::test(tarantool = "crate")]
    async fn data_always_present_in_response() {
        let client = test_client().await;

        // Even though we do a return without value,
        // error `ResponseDataNotFound` is never returned, the result is Ok(_) instead.
        client.eval("return", &()).await.unwrap();
        client.call("LUA", &("return",)).await.unwrap();
    }

    #[crate::test(tarantool = "crate")]
    async fn big_data() {
        // NOTE: random looking constants in this test are random.
        // I'm just increasing the entropy for good luck.
        use crate::tuple::RawByteBuf;

        #[crate::proc(tarantool = "crate")]
        fn proc_big_data<'a>(s: &'a serde_bytes::Bytes) -> usize {
            s.len() + 17
        }

        let proc = crate::define_stored_proc_for_tests!(proc_big_data);
        let client = test_client().await;

        // Note: tarantool on macos has a bug where it will try to read more
        // data than macos allows to be read at once.
        #[cfg(target_os = "macos")]
        const N: u32 = 0x1fff_ff69;

        #[cfg(not(target_os = "macos"))]
        const N: u32 = 0x6fff_ff69;

        // SAFETY: this is basically a generation of a random array
        #[allow(clippy::uninit_vec)]
        let s = unsafe {
            let buf_size = (N + 6) as usize;
            let mut data = Vec::<u8>::with_capacity(buf_size);
            data.set_len(buf_size);
            data[0] = b'\x91';
            data[1] = b'\xc6'; // BIN32
            data[2..6].copy_from_slice(&N.to_be_bytes());
            RawByteBuf::from(data)
        };

        let t0 = std::time::Instant::now();
        let t = client.call(&proc, &s).await.unwrap();
        dbg!(t0.elapsed());

        if let Ok((len,)) = t.decode::<(u32,)>() {
            assert_eq!(len, N + 17);
        } else {
            let ((len,),): ((u32,),) = t.decode().unwrap();
            assert_eq!(len, N + 17);
        }

        // The server releases the big input buffer after the connection is
        // closed. In debug builds this takes a long time, because the buffer
        // is filled with a poison value first. Wait until the server handles
        // requests again, so that the next tests don't time out.
        drop(client);
        let client = test_client().await;
        client.call("test_stored_proc", &(1, 2)).await.unwrap();
    }

    #[crate::test(tarantool = "crate")]
    async fn extended_error_info() {
        let client = test_client().await;

        let res = client
            .eval(
                "error1 = box.error.new(box.error.UNSUPPORTED, 'this', 'that')
                error2 = box.error.new('MyCode', 'my message')
                error3 = box.error.new('MyOtherCode', 'my other message')
                error2:set_prev(error3)
                error1:set_prev(error2)
                error1:raise()",
                &(),
            )
            .timeout(Duration::from_secs(3))
            .await;

        let error::Error::Remote(e) = error::Error::from(res.unwrap_err()) else {
            panic!();
        };

        assert_eq!(e.error_code(), TarantoolErrorCode::Unsupported as u32);
        assert_eq!(e.message(), "this does not support that");
        assert_eq!(e.error_type(), "ClientError");
        assert_eq!(e.file(), Some("eval"));
        assert_eq!(e.line(), Some(1));
        let fields_len = e.fields().len();
        // Starting from tarantool 2.11.5 it will contain `name` field
        assert!(fields_len == 1 || fields_len == 0);
        if fields_len == 1 {
            assert_eq!(e.fields()["name"], rmpv::Value::from("UNSUPPORTED"));
        }

        let e = e.cause().unwrap();

        assert_eq!(e.error_code(), 0);
        assert_eq!(e.message(), "my message");
        assert_eq!(e.error_type(), "CustomError");
        assert_eq!(e.file(), Some("eval"));
        assert_eq!(e.line(), Some(2));
        assert_eq!(e.fields().len(), 1);
        assert_eq!(e.fields()["custom_type"], rmpv::Value::from("MyCode"));

        let e = e.cause().unwrap();

        assert_eq!(e.error_code(), 0);
        assert_eq!(e.message(), "my other message");
        assert_eq!(e.error_type(), "CustomError");
        assert_eq!(e.file(), Some("eval"));
        assert_eq!(e.line(), Some(3));
        assert_eq!(e.fields().len(), 1);
        assert_eq!(e.fields()["custom_type"], rmpv::Value::from("MyOtherCode"));

        assert!(e.cause().is_none());
    }

    #[crate::test(tarantool = "crate")]
    async fn custom_error_code_from_proc() {
        #[crate::proc(tarantool = "crate")]
        fn proc_custom_error_code() -> Result<(), crate::error::Error> {
            Err(BoxError::new(666666_u32, "na ah").into())
        }
        let error_line = line!() - 2; // where `BoxError` is constructed

        let proc = crate::define_stored_proc_for_tests!(proc_custom_error_code);
        let client = test_client().await;

        let res = client
            .call(&proc, &())
            .timeout(Duration::from_secs(3))
            .await;

        let e = match error::Error::from(res.unwrap_err()) {
            error::Error::Remote(e) => e,
            other => {
                panic!("unexpected error: {}", other);
            }
        };

        assert_eq!(e.error_code(), 666666);
        assert_eq!(e.message(), "na ah");
        assert_eq!(e.error_type(), "ClientError");
        assert_eq!(e.file(), Some(file!()));
        assert_eq!(e.line(), Some(error_line));
    }

    #[crate::test(tarantool = "crate")]
    async fn check_error_location() {
        // The line number reported for the error will point to the #[proc]
        // macro attribute because tarantool::error::Error doesn't actually
        // store the error location and the location is captured when
        // IntoBoxError::set_last_error is called which happens in the code
        // generated by the proc macro. So if you want to have a more helpful
        // error location you should construct the BoxError explicitly.
        let error_line = line!() + 1;
        #[crate::proc(tarantool = "crate")]
        fn proc_check_error_location_implicit() -> Result<(), error::Error> {
            Err(error::Error::other("not good"))
        }

        let proc = crate::define_stored_proc_for_tests!(proc_check_error_location_implicit);
        let client = test_client().await;

        let res = client
            .call(&proc, &())
            .timeout(Duration::from_secs(3))
            .await;

        let e = match error::Error::from(res.unwrap_err()) {
            error::Error::Remote(e) => e,
            other => {
                panic!("unexpected error: {}", other);
            }
        };

        assert_eq!(e.file(), Some(file!()));
        assert_eq!(e.line(), Some(error_line));
    }
}
