use super::tls::TlsConnector;
use super::AsClient;
use crate::error::Error;
use crate::fiber::r#async::Mutex;
use crate::network::client::ClientError;
use crate::network::protocol;
use std::rc::Rc;
use std::sync::Arc;

use std::sync::atomic::{AtomicUsize, Ordering};

type ClientOrConnectionClosedError = Result<super::Client, Arc<Error>>;

/// A reconnecting version of [`super::Client`].
///
/// Reconnects automatically only if the connection has been closed with an
/// error. Otherwise provides a method [`Client::reconnect`] for explicit
/// reconnection, when the user finds it necessary.
/// Can be cloned to utilize the same connection from multiple fibers.
///
/// See [`AsClient`] for the full API.
#[derive(Debug, Clone)]
pub struct Client {
    client: Rc<Mutex<Option<ClientOrConnectionClosedError>>>,
    url: String,
    port: u16,
    protocol_config: protocol::Config,
    tls_connector: Option<TlsConnector>,

    /// Connection attempts made, see [`Client::reconnect_count`].
    reconnect_count: Rc<AtomicUsize>,

    // Testing related code
    #[cfg(feature = "internal_test")]
    inject_error: Rc<std::cell::RefCell<Option<ClientError>>>,
}

impl Client {
    /// Provides an access to the underlying client behind mutex.
    /// If it is `None` - reconnects implicitly and returns a new client.
    ///
    /// Also reconnects if the connection has been closed with an error, e.g.
    /// by the peer restarting: a request on it would fail without being sent.
    async fn client(&self) -> Result<super::Client, ClientError> {
        let mut client = self.client.lock().await;
        match &*client {
            Some(Ok(client)) if client.check_state().is_ok() => {
                return Ok(client.clone());
            }
            Some(Ok(_)) => {}
            Some(Err(e)) => {
                return Err(ClientError::ConnectionClosed(e.clone()));
            }
            None => {}
        }

        self.reconnect_count.fetch_add(1, Ordering::Relaxed);

        // Boxed: else every future that awaits this one reserves room for a
        // connection attempt, which a live connection does not make.
        let res = Box::pin(super::Client::connect_with_config_and_tls(
            &self.url,
            self.port,
            self.protocol_config.clone(),
            self.tls_connector.clone(),
        ))
        .await;
        match res {
            Ok(new_client) => {
                *client = Some(Ok(new_client.clone()));
                return Ok(new_client);
            }
            Err(ClientError::ConnectionClosed(e)) => {
                *client = Some(Err(e.clone()));
                return Err(ClientError::ConnectionClosed(e));
            }
            Err(_) => unreachable!(
                "Client::connect_with_config should only return `ConnectionClosed` errors"
            ),
        }
    }

    /// Request client to reconnect before executing next operation.
    ///
    /// If one of the cloned clients (used in other fibers/places) has already reconnected,
    /// this client will use this new connection instead of trying to establish a new one.
    ///
    /// When reconnection happens ongoing requests (processing in other fibers) will
    /// continue on the old connection, but any new request will use the new connection.
    pub fn reconnect(&self) {
        if let Some(mut client) = self.client.try_lock() {
            *client = None;
        } else {
            // if the lock is already captured, then the client is already in the process of reconnecting
        }
    }

    /// Forgets a failed connection attempt, so that the next request connects
    /// anew instead of failing with its error. Unlike [`Client::reconnect`],
    /// keeps an established connection.
    pub fn forget_failed_attempt(&self) {
        if let Some(mut client) = self.client.try_lock() {
            if matches!(*client, Some(Err(_))) {
                *client = None;
            }
        }
    }

    /// Force reconnection.
    ///
    /// If one of the cloned clients (used in other fibers/places) has already reconnected,
    /// this client will use this new connection instead of trying to establish a new one.
    ///
    /// When reconnection happens ongoing requests (processing in other fibers) will
    /// continue on the old connection, but any new request will use the new connection.
    ///
    /// # Errors
    /// Error is returned if reconnection fails.
    /// See [`Error`].
    pub async fn reconnect_now(&self) -> Result<(), Error> {
        self.reconnect();
        self.client().await?;
        Ok(())
    }

    /// Establishes the connection unless it is established already, without
    /// sending a request, and returns it.
    ///
    /// The connection has passed the handshake (see [`super::Client::connect`]),
    /// so a request sent through it goes into its send buffer at once, without
    /// a fiber yield. A check that the caller makes right before such a send,
    /// e.g. whether the request is still wanted, still holds when the request
    /// is written. A request sent through this client instead may reconnect
    /// first, and yield.
    ///
    /// As with the requests, a failed attempt is cached: until
    /// [`Client::reconnect`] is called, the same error is returned without
    /// another attempt.
    ///
    /// # Errors
    /// Only [`ClientError::ConnectionClosed`], if the connection cannot be
    /// established.
    pub async fn ensure_connected(&self) -> Result<super::Client, ClientError> {
        self.client().await
    }

    /// Creates a new client but does not yet try to establish connection
    /// to `url:port`. This will happen at the first call through [`AsClient`] methods.
    pub fn new(url: String, port: u16) -> Self {
        Self::with_config(url, port, Default::default())
    }

    /// Creates a new client but does not yet try to establish connection
    /// to `url:port`. This will happen at the first call through [`AsClient`] methods.
    ///
    /// Takes explicit `config` in comparison to [`Self::new`]
    /// where default values are used.
    pub fn with_config(url: String, port: u16, config: protocol::Config) -> Self {
        Self {
            client: Default::default(),
            url,
            port,
            protocol_config: config,
            tls_connector: None,
            reconnect_count: Default::default(),

            #[cfg(feature = "internal_test")]
            inject_error: Default::default(),
        }
    }

    pub fn with_config_and_tls(
        url: String,
        port: u16,
        config: protocol::Config,
        tls_connector: Option<TlsConnector>,
    ) -> Self {
        Self {
            client: Default::default(),
            url,
            port,
            protocol_config: config,
            tls_connector,
            reconnect_count: Default::default(),

            #[cfg(feature = "internal_test")]
            inject_error: Default::default(),
        }
    }

    /// The number of connection attempts after the first one, failed ones
    /// included, by this client and its clones. An attempt is made by a
    /// request or [`Client::ensure_connected`] when there is no connection: at
    /// first, after [`Client::reconnect`], or after the connection has been
    /// closed, e.g. by the peer.
    pub fn reconnect_count(&self) -> usize {
        // Don't count initial connection
        self.reconnect_count
            .load(Ordering::Relaxed)
            .saturating_sub(1)
    }
}

#[async_trait::async_trait(?Send)]
impl AsClient for Client {
    async fn send<R: protocol::api::Request>(
        &self,
        request: &R,
    ) -> Result<R::Response, ClientError> {
        let client = self.client().await?;

        #[cfg(not(feature = "internal_test"))]
        {
            client.send(request).await
        }
        // Allow error injection in tests
        #[cfg(feature = "internal_test")]
        {
            let inject_error = self.inject_error.borrow_mut().take();
            if let Some(error) = inject_error {
                Err(error)
            } else {
                client.send(request).await
            }
        }
    }
}

#[cfg(feature = "internal_test")]
mod tests {
    use super::*;
    use crate::fiber;
    use crate::fiber::r#async::timeout::IntoTimeout as _;
    use crate::test::util::listen_port;
    #[cfg(feature = "picodata")]
    use crate::test::util::{get_tls_connector, tls_listen_port};
    use std::time::Duration;

    const _3_SEC: Duration = Duration::from_secs(3);

    fn test_client() -> Client {
        Client::with_config(
            "127.0.0.1".into(),
            listen_port(),
            protocol::Config {
                creds: Some(("test_user".into(), "password".into())),
                auth_method: crate::auth::AuthMethod::ChapSha1,
                ..Default::default()
            },
        )
    }

    #[cfg(feature = "picodata")]
    fn test_tls_client() -> Client {
        Client::with_config_and_tls(
            "127.0.0.1".into(),
            tls_listen_port(),
            protocol::Config {
                creds: Some(("test_user".into(), "password".into())),
                auth_method: crate::auth::AuthMethod::ChapSha1,
                ..Default::default()
            },
            Some(get_tls_connector()),
        )
    }

    #[crate::test(tarantool = "crate")]
    async fn connect_failure() {
        // Can be any other unused port
        let client = Client::new("localhost".into(), 0);
        let err = client.ping().await.unwrap_err();
        let correct_err = [
            "failed to connect to address 'localhost:0': Connection refused (os error 111)",
            "failed to connect to address 'localhost:0': Cannot assign requested address (os error 99)",
            "failed to connect to address 'localhost:0': Can't assign requested address (os error 49)",
        ].contains(dbg!(&&*err.to_string()));
        assert!(correct_err);
    }

    async fn test_ping_after_reconnect(client: Client) {
        for _ in 0..2 {
            client.ping().timeout(_3_SEC).await.unwrap();
        }
        assert_eq!(client.reconnect_count(), 0);
        client.reconnect();
        for _ in 0..2 {
            client.ping().timeout(_3_SEC).await.unwrap();
        }
        assert_eq!(client.reconnect_count(), 1);
    }

    #[crate::test(tarantool = "crate")]
    async fn ping_after_reconnect() {
        let client = test_client();
        test_ping_after_reconnect(client).await;
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_ping_after_reconnect() {
        let client = test_tls_client();
        test_ping_after_reconnect(client).await;
    }

    #[crate::test(tarantool = "crate")]
    async fn reconnect_now_vs_later() {
        let client = test_client();
        // Client initializes at initial request
        client.ping().timeout(_3_SEC).await.unwrap();
        assert_eq!(client.reconnect_count(), 0);

        // Reconnect happens at the first send
        client.reconnect();
        assert_eq!(client.reconnect_count(), 0);
        client.ping().timeout(_3_SEC).await.unwrap();
        assert_eq!(client.reconnect_count(), 1);

        // Reconnect happens right away
        client.reconnect_now().await.unwrap();
        assert_eq!(client.reconnect_count(), 2);
    }

    #[crate::test(tarantool = "crate")]
    async fn ensure_connected() {
        let client = test_client();
        client.ensure_connected().timeout(_3_SEC).await.unwrap();
        // The established connection is reused, by requests too.
        client.ensure_connected().timeout(_3_SEC).await.unwrap();
        client.ping().timeout(_3_SEC).await.unwrap();
        assert_eq!(client.reconnect_count(), 0);

        // A failed attempt is cached until `reconnect`.
        let client = Client::new("localhost".into(), 0);
        let first = client.ensure_connected().await.unwrap_err();
        let second = client.ensure_connected().await.unwrap_err();
        let (ClientError::ConnectionClosed(first), ClientError::ConnectionClosed(second)) =
            (first, second)
        else {
            panic!("unexpected errors");
        };
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(client.reconnect_count(), 0);

        client.reconnect();
        client.ensure_connected().await.unwrap_err();
        assert_eq!(client.reconnect_count(), 1);
    }

    // More of an example of how this client can be used than a test
    fn test_reconnect_on_network_error(client: Client) {
        use std::io::{Error as IOError, ErrorKind};
        use std::sync::Arc;
        fiber::block_on(async {
            let err = ClientError::ConnectionClosed(Arc::new(
                IOError::from(ErrorKind::ConnectionAborted).into(),
            ));
            *client.inject_error.borrow_mut() = Some(err);
            client.ping().timeout(_3_SEC).await.unwrap_err();
            client.reconnect_now().await.unwrap();
            assert_eq!(client.reconnect_count(), 1);

            let err = ClientError::ConnectionClosed(Arc::new(
                IOError::from(ErrorKind::ConnectionAborted).into(),
            ));
            *client.inject_error.borrow_mut() = Some(err);
            client.ping().timeout(_3_SEC).await.unwrap_err();
            client.reconnect_now().await.unwrap();
            assert_eq!(client.reconnect_count(), 2);
        });
    }

    #[crate::test(tarantool = "crate")]
    fn reconnect_on_network_error() {
        let client = test_client();
        test_reconnect_on_network_error(client);
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn tls_reconnect_on_network_error() {
        let client = test_tls_client();
        test_reconnect_on_network_error(client);
    }

    #[crate::test(tarantool = "crate")]
    fn old_connection_remains_for_old_request() {
        let lua = crate::global_lua();
        lua.exec(
            "fiber = require('fiber')
            _G.reconnect_test_chan = fiber.channel()",
        )
        .unwrap();
        let client = test_client();
        fiber::block_on(client.ping()).unwrap();
        assert_eq!(client.reconnect_count(), 0);
        let client_clone = client.clone();
        let jh = fiber::defer_async(async move {
            client_clone.reconnect_now().await.unwrap();
            assert_eq!(client_clone.reconnect_count(), 1);
            lua.exec("_G.reconnect_test_chan:put(42)").unwrap();
        });
        fiber::block_on(async move {
            // reconnect will happen during this request
            let result = client
                .eval("return _G.reconnect_test_chan:get()", &())
                .await
                .unwrap()
                .decode::<(i32,)>()
                .unwrap();
            // value received on an old connection, though there was a reconnect request
            assert_eq!(result, (42,));
            // Globally the client has 1 reconnection
            assert_eq!(client.reconnect_count(), 1);
        });
        jh.join();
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
        let client = test_client();
        test_concurrent_messages_one_fiber(client).await;
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    async fn tls_concurrent_messages_one_fiber() {
        let client = test_tls_client();
        test_concurrent_messages_one_fiber(client).await;
    }

    #[crate::test(tarantool = "crate")]
    async fn try_reconnect_only_once() {
        let client = Client::new("localhost".into(), 0);
        client.ping().await.unwrap_err();
        assert_eq!(client.reconnect_count(), 0);

        // If reconnect was requested once - try to reconnect only once
        // even if reconnection fails
        client.reconnect();
        for _ in 0..10 {
            client.ping().await.unwrap_err();
        }
        assert_eq!(client.reconnect_count(), 1);
    }
}
