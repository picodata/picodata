//! Tarantool Binary Protocol implementation without actual transport layer.
//!
//! According to Sans-I/O pattern this implementation processes requests and responses
//! by outputing the corresponding bytes into incoming and outgoing buffers.
//! And it provides an API for the upper client layer to get data from these buffers.
//!
//! See [`super::client`] if you need a fully functional Tarantool client.

pub mod api;
pub use api::*;
pub mod codec;
pub use codec::*;

use crate::auth::AuthMethod;
use crate::error;
use crate::error::TarantoolError;
use crate::uuid::Uuid;
use std::collections::HashMap;
use std::io::{Cursor, Read, Seek};
use std::time::Duration;

#[deprecated = "use `ProtocolError` instead"]
pub type Error = ProtocolError;

/// IProto protocol violation.
#[non_exhaustive]
#[derive(thiserror::Error, Debug)]
pub enum ProtocolError {
    #[error("message size hint is 0")]
    ZeroSizeHint,

    #[error("{key} not found in iproto response body, {context}")]
    ResponseFieldNotFound {
        key: &'static str,
        context: &'static str,
    },

    #[error("{0} is not implemented yet")]
    Unimplemented(String),

    #[error("{0} bytes past the value of DATA in iproto response body")]
    TrailingData(usize),

    #[error("invalid greeting: {0}")]
    InvalidGreeting(String),

    #[error("the peer is instance {peer}, not {expected}")]
    UnexpectedInstance { expected: Uuid, peer: Uuid },
}

/// Unique identifier of the sent message on this connection.
/// It is used to retrieve response for the corresponding request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SyncIndex(pub(crate) u64);

impl SyncIndex {
    /// Increments current sync value.
    pub fn next_index(&mut self) -> Self {
        let sync = self.0;
        self.0 += 1;
        Self(sync)
    }

    /// Returns current sync value.
    #[inline(always)]
    pub fn get(&self) -> u64 {
        self.0
    }
}

#[deprecated = "use `TarantoolError` instead"]
pub type ResponseError = TarantoolError;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum State {
    /// Awaits greeting
    Init,
    /// Awaits ID response
    Id,
    /// Awaits auth
    Auth,
    /// Ready to accept new messages
    Ready,
}

/// Configuration of [`Protocol`].
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct Config {
    /// (user, password)
    pub creds: Option<(String, String)>,
    /// Authentication method. Only useful in picodata.
    pub auth_method: AuthMethod,
    /// Connection establishment timeout. For `network::client::Client` it
    /// covers the TCP connection, the TLS handshake and the iproto handshake:
    /// the greeting, IPROTO_ID and authentication.
    pub connect_timeout: Option<Duration>,
    /// Optional cluster uuid to pass via IPROTO_ID after auth.
    pub cluster_uuid: Option<String>,
    /// The uuid of the instance expected at the address. A peer whose
    /// greeting names another instance fails the handshake with
    /// [`ProtocolError::UnexpectedInstance`]. A greeting without a uuid, or
    /// with the nil one, is accepted.
    pub instance_uuid: Option<Uuid>,
    // TODO: add buffer limits here
}

/// A sans-io connection handler.
///
/// Buffers incoming and outgoing bytes and provides an API for
/// a client implementation to:
/// - Input requests
/// - Get processed responses
/// - Retrieve outgoing bytes
/// - Input incoming bytes
#[derive(Debug)]
pub struct Protocol {
    state: State,
    msg_size_hint: Option<usize>,
    /// Bytes ready to be sent. Before the protocol [`Self::is_ready`] only the
    /// handshake requests go here, after that all requests are encoded here.
    outgoing: Vec<u8>,
    /// Requests sent before the protocol [`Self::is_ready`]. They are moved
    /// into `outgoing` once the handshake is done, and this buffer is not used
    /// after that.
    pending_outgoing: Vec<u8>,
    sync: SyncIndex,
    // TODO: limit incoming size
    incoming: HashMap<SyncIndex, Result<Vec<u8>, TarantoolError>>,
    /// (user, password)
    creds: Option<(String, String)>,
    auth_method: AuthMethod,
    // Cluster uuid to send via IPROTO_ID when connection becomes ready.
    cluster_uuid: Option<String>,
    /// Greeting salt captured from server greeting to be used for Auth after ID.
    greeting_salt: Option<Vec<u8>>,
    /// See [`Config::instance_uuid`].
    instance_uuid: Option<Uuid>,
}

impl Default for Protocol {
    fn default() -> Self {
        Self::new()
    }
}

impl Protocol {
    /// Construct [`Protocol`] with default values for [`Config`].
    pub fn new() -> Self {
        Self {
            state: State::Init,
            sync: SyncIndex(0),
            pending_outgoing: Vec::new(),
            creds: None,
            auth_method: AuthMethod::default(),
            outgoing: Vec::new(),
            incoming: HashMap::new(),
            // Greeting is exactly 128 bytes
            msg_size_hint: Some(128),
            cluster_uuid: None,
            greeting_salt: None,
            instance_uuid: None,
        }
    }

    /// Construct [`Protocol`] with custom values for [`Config`].
    pub fn with_config(config: Config) -> Self {
        let mut protocol = Self::new();
        protocol.creds = config.creds;
        protocol.auth_method = config.auth_method;
        protocol.cluster_uuid = config.cluster_uuid;
        protocol.instance_uuid = config.instance_uuid;
        protocol
    }

    /// Returns `true` if the [`Protocol`] has passed initialization and authorization
    /// stages.
    ///
    /// Data can be sent independently of whether the protocol [`Self::is_ready`].
    /// If the protocol is not ready data will be queued and eventually processed
    /// after auth is done.
    pub fn is_ready(&self) -> bool {
        matches!(self.state, State::Ready)
    }

    /// Processes incoming request and buffers generated outgoing bytes.
    /// Outgoing bytes can be retrieved with [`Protocol::swap_outgoing_data`]
    /// or [`Protocol::take_outgoing_data`].
    ///
    /// Data can be sent independently of whether the protocol [`Self::is_ready`].
    /// If the protocol is not ready data will be queued and eventually processed
    /// after auth is done.
    ///
    /// If encoding fails, nothing is buffered for this request.
    pub fn send_request(&mut self, request: &impl Request) -> Result<SyncIndex, error::Error> {
        // Until the handshake is done the requests wait in `pending_outgoing`,
        // because the handshake requests must be sent before them.
        let buf = if self.is_ready() {
            debug_assert!(self.pending_outgoing.is_empty());
            &mut self.outgoing
        } else {
            &mut self.pending_outgoing
        };
        // TODO: limit the outgoing vec size
        let start = buf.len();
        let mut cursor = Cursor::new(&mut *buf);
        cursor.set_position(start as u64);
        if let Err(e) = write_to_buffer(&mut cursor, self.sync, request) {
            // The buffer may hold other requests, so a partly encoded one must
            // not stay there.
            buf.truncate(start);
            return Err(e);
        }
        Ok(self.sync.next_index())
    }

    /// Take existing response by [`SyncIndex`].
    pub fn take_response<R: Request>(
        &mut self,
        sync: SyncIndex,
    ) -> Option<Result<R::Response, error::Error>> {
        let response = match self.incoming.remove(&sync)? {
            Ok(response) => response,
            Err(err) => return Some(Err(error::Error::Remote(err))),
        };
        Some(R::decode_response_body(&mut Cursor::new(response)))
    }

    /// Drop response by [`SyncIndex`] if it exists. If not - does nothing.
    pub fn drop_response(&mut self, sync: SyncIndex) {
        self.incoming.remove(&sync);
    }

    /// Returns the number of received responses that are not taken yet.
    #[cfg(feature = "internal_test")]
    pub(crate) fn responses_len(&self) -> usize {
        self.incoming.len()
    }

    /// See [`Protocol::process_incoming`].
    pub fn read_size_hint(&self) -> usize {
        if let Some(hint) = self.msg_size_hint {
            hint
        } else {
            // Reading the U32 message size hint
            // Read 5 bytes, 1st is a marker
            5
        }
    }

    /// Processes incoming bytes received over transport layer.
    ///
    /// Should be used together with [`Protocol::read_size_hint`] e.g:
    /// 1. Call `read_size_hint` and get its value.
    ///    It is the number of bytes the next call of `process_incoming` takes.
    /// 2. Read at least this number of bytes from transport.
    /// 3. Call [`Protocol::process_incoming`] with exactly that many of them,
    ///    keeping the rest for the following calls.
    ///
    /// Returns a [`SyncIndex`] if non-technical message was received.
    /// This message can be retreived by this index with [`Protocol::take_response`].
    pub fn process_incoming<R: Read + Seek>(
        &mut self,
        chunk: &mut R,
    ) -> Result<Option<SyncIndex>, error::Error> {
        if self.msg_size_hint.is_some() {
            // Message size hint was already read at previous call - now processing message
            self.msg_size_hint = None;
            self.process_message(chunk)
        } else {
            // Message was read at previous call - now reading size hint
            let hint = rmp::decode::read_u32(chunk)?;
            if hint > 0 {
                self.msg_size_hint = Some(hint as usize);
                Ok(None)
            } else {
                Err(ProtocolError::ZeroSizeHint.into())
            }
        }
    }

    /// Like [`Protocol::process_incoming`], but does not keep a response for
    /// [`Protocol::take_response`]. Returns its [`SyncIndex`] and its body,
    /// which is the rest of `chunk` after the header, or the error it carries.
    /// As with `process_incoming`, `chunk` must be exactly
    /// [`Protocol::read_size_hint`] bytes long, or the body takes in the bytes
    /// of the next messages.
    #[allow(clippy::type_complexity)]
    pub fn process_incoming_slice<'a>(
        &mut self,
        chunk: &'a [u8],
    ) -> Result<Option<(SyncIndex, Result<&'a [u8], TarantoolError>)>, error::Error> {
        if self.msg_size_hint.is_none() || !self.is_ready() {
            // The size hint or the handshake.
            let sync = self.process_incoming(&mut Cursor::new(chunk))?;
            debug_assert!(sync.is_none());
            return Ok(None);
        }
        self.msg_size_hint = None;
        let mut message = Cursor::new(chunk);
        let header = codec::Header::decode(&mut message)?;
        let body = if header.iproto_type == IProtoType::Error as u32 {
            Err(codec::decode_error(&mut message, &header)?)
        } else {
            Ok(&chunk[message.position() as usize..])
        };
        Ok(Some((header.sync, body)))
    }

    /// Handle error response and return appropriate error
    fn handle_error_response<R: Read + Seek>(
        &self,
        message: &mut R,
        header: &codec::Header,
    ) -> Result<(), error::Error> {
        if header.iproto_type == IProtoType::Error as u32 {
            let error = codec::decode_error(message, header)?;
            return Err(error::Error::Remote(error));
        }
        Ok(())
    }

    /// Send auth request to the server
    fn send_auth_request(
        &mut self,
        user: &str,
        pass: &str,
        salt: &[u8],
    ) -> Result<(), error::Error> {
        debug_assert!(self.outgoing.is_empty());
        let mut buf = Cursor::new(&mut self.outgoing);
        let sync = self.sync.next_index();
        write_to_buffer(
            &mut buf,
            sync,
            &api::Auth {
                user,
                pass,
                salt,
                method: self.auth_method,
            },
        )
    }

    /// Send ID request to the server
    fn send_id_request(&mut self) -> Result<(), error::Error> {
        debug_assert!(self.outgoing.is_empty());
        let mut buf = Cursor::new(&mut self.outgoing);
        let sync = self.sync.next_index();
        write_to_buffer(
            &mut buf,
            sync,
            &api::Id {
                cluster_uuid: self.cluster_uuid.as_deref(),
            },
        )
    }

    fn process_message<R: Read + Seek>(
        &mut self,
        message: &mut R,
    ) -> Result<Option<SyncIndex>, error::Error> {
        let sync = match self.state {
            State::Init => {
                let (salt, peer) = codec::decode_greeting_with_uuid(message)?;
                if let (Some(expected), Some(peer)) = (self.instance_uuid, peer) {
                    // An instance that has not got its uuid yet greets with the nil one.
                    if peer != expected && !peer.is_nil() {
                        return Err(ProtocolError::UnexpectedInstance { expected, peer }.into());
                    }
                }
                self.greeting_salt = Some(salt.clone());
                if self.cluster_uuid.is_some() {
                    self.state = State::Id;
                    self.send_id_request()?;
                } else if let Some((user, pass)) = self.creds.clone() {
                    // Auth
                    self.state = State::Auth;
                    self.send_auth_request(&user, &pass, &salt)?;
                } else {
                    // No auth
                    self.state = State::Ready;
                }
                None
            }
            State::Id => {
                // Decode ID response. If it's an error, ignore only ER_INVALID_MSGPACK.
                // In vanilla Tarantool the ID body is type-checked against iproto_key_type;
                // if a key (e.g. CLUSTER_UUID) is missing there, the expected type resolves to 0
                // and mismatches the actual MP_STR, which triggers ER_INVALID_MSGPACK. Propagate
                // any other error.
                let header = codec::Header::decode(message)?;
                if header.iproto_type == IProtoType::Error as u32 {
                    let err = codec::decode_error(message, &header)?;
                    // 20 == ER_INVALID_MSGPACK
                    if err.code != 20 {
                        return Err(error::Error::Remote(err));
                    }
                    crate::say_warn!(
                        "IPROTO_ID: ignoring ER_INVALID_MSGPACK (code 20); vanilla Tarantool likely lacks iproto_key_type entry for CLUSTER_UUID"
                    );
                }

                if let Some((user, pass)) = self.creds.clone() {
                    self.state = State::Auth;
                    let salt = self.greeting_salt.clone().unwrap_or_default();
                    self.send_auth_request(&user, &pass, &salt)?;
                } else {
                    self.state = State::Ready;
                }
                None
            }
            State::Auth => {
                let header = codec::Header::decode(message)?;
                self.handle_error_response(message, &header)?;
                self.state = State::Ready;
                None
            }
            State::Ready => {
                let header = codec::Header::decode(message)?;
                let response = if header.iproto_type == IProtoType::Error as u32 {
                    Err(codec::decode_error(message, &header)?)
                } else {
                    // FIXME: we know the exact size of the body at this point
                    let mut buf = Vec::new();
                    message.read_to_end(&mut buf)?;
                    Ok(buf)
                };
                self.incoming.insert(header.sync, response);
                Some(header.sync)
            }
        };
        self.process_pending_data();
        Ok(sync)
    }

    /// Returns a number of outgoing data bytes.
    pub fn ready_outgoing_len(&self) -> usize {
        self.outgoing.len()
    }

    /// Returns buffered outgoing data leaving the buffer empty.
    ///
    /// The returned bytes can then be sent through a
    /// transport layer to a Tarantool server.
    ///
    /// The next request is encoded into a new allocation. Use
    /// [`Protocol::swap_outgoing_data`] to reuse the buffers instead.
    pub fn take_outgoing_data(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.outgoing)
    }

    /// Moves buffered outgoing data into `buf`, and keeps the allocation of
    /// `buf` for the next requests. Any data `buf` held before is discarded.
    ///
    /// The bytes in `buf` can then be sent through a transport layer to a
    /// Tarantool server. If the caller passes the same buffer every time, the
    /// protocol and the caller swap two buffers, and once they have grown to
    /// the size of the usual traffic no allocations are needed.
    pub fn swap_outgoing_data(&mut self, buf: &mut Vec<u8>) {
        buf.clear();
        std::mem::swap(&mut self.outgoing, buf);
    }

    /// Moves the requests sent before the handshake into `outgoing` once the
    /// protocol is ready.
    fn process_pending_data(&mut self) {
        // This is called for every incoming message, but after the first call
        // in the ready state `pending_outgoing` holds no memory, and there is
        // nothing to do. Going on would swap an empty `outgoing` with it and
        // free the buffer that the sender has handed over for reuse.
        if !self.is_ready() || self.pending_outgoing.capacity() == 0 {
            return;
        }
        if self.outgoing.is_empty() {
            std::mem::swap(&mut self.outgoing, &mut self.pending_outgoing);
        } else {
            self.outgoing.append(&mut self.pending_outgoing);
        }
        // `send_request` writes straight into `outgoing` from now on. The
        // buffer may hold memory even when empty: a request that failed to
        // encode is cut off, but its room stays.
        self.pending_outgoing = Vec::new();
    }
}

pub(crate) fn write_to_buffer(
    buffer: &mut Cursor<&mut Vec<u8>>,
    sync: SyncIndex,
    request: &impl Request,
) -> Result<(), error::Error> {
    // write MSG_SIZE placeholder
    let msg_start_offset = buffer.position();
    rmp::encode::write_u32(buffer, 0)?;

    // write message payload
    let payload_start_offset = buffer.position();
    request.encode(buffer, sync)?;
    let payload_end_offset = buffer.position();

    // calculate and write MSG_SIZE
    buffer.set_position(msg_start_offset);
    rmp::encode::write_u32(buffer, (payload_end_offset - payload_start_offset) as u32)?;
    buffer.set_position(payload_end_offset);

    Ok(())
}

// Tests have to be run in Tarantool environment due to `ToTupleBuffer` using `crate::Error` which contains `LuaError`
// and therefore lua symbols
#[cfg(feature = "internal_test")]
mod tests {
    use super::*;

    /// See [tarantool docs](https://www.tarantool.io/en/doc/latest/dev_guide/internals/iproto/authentication/#greeting-message).
    fn fake_greeting() -> Vec<u8> {
        let mut greeting = Vec::new();
        greeting.extend([0; 63].iter());
        greeting.push(b'\n');
        greeting.extend(b"QK2HoFZGXTXBq2vFj7soCsHqTo6PGTF575ssUBAJLAI=".iter());
        while greeting.len() < 127 {
            greeting.push(0);
        }
        greeting.push(b'\n');
        greeting
    }

    fn greeting_of(uuid: &str, salt: &[u8]) -> Vec<u8> {
        let mut greeting = format!("Tarantool 2.11.8 (Binary) {uuid}").into_bytes();
        greeting.resize(63, b' ');
        greeting.push(b'\n');
        greeting.extend(salt);
        greeting.resize(127, b' ');
        greeting.push(b'\n');
        greeting
    }

    #[crate::test(tarantool = "crate")]
    fn greeting_names_expected_instance() {
        let expected = "8b9a5b31-2c79-4c0b-9b6b-f0d4b7f7e0a1";
        let other = "1d9f3b4c-5e6a-4b7c-8d9e-0f1a2b3c4d5e";
        let nil = "00000000-0000-0000-0000-000000000000";
        let salt = b"QK2HoFZGXTXBq2vFj7soCsHqTo6PGTF575ssUBAJLAI=";
        let greet = |greeting: Vec<u8>| {
            let mut conn = Protocol::with_config(Config {
                instance_uuid: Some(crate::uuid::Uuid::parse_str(expected).unwrap()),
                ..Default::default()
            });
            conn.process_incoming(&mut Cursor::new(greeting))
                .map(|_| conn.is_ready())
        };

        assert!(greet(greeting_of(expected, salt)).unwrap());
        // An instance that has not got its uuid yet, and a greeting without one.
        assert!(greet(greeting_of(nil, salt)).unwrap());
        assert!(greet(fake_greeting()).unwrap());
        let err = greet(greeting_of(other, salt)).unwrap_err().to_string();
        assert_eq!(err, format!("the peer is instance {other}, not {expected}"));
        // Not a panic.
        let err = greet(greeting_of(expected, &[b'!'; 44]))
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid greeting"), "{err}");
    }

    #[crate::test(tarantool = "crate")]
    fn connection_established() {
        let mut conn = Protocol::new();
        assert!(!conn.is_ready());
        assert_eq!(conn.msg_size_hint, Some(128));
        assert_eq!(conn.read_size_hint(), 128);
        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        assert_eq!(conn.msg_size_hint, None);
        assert_eq!(conn.read_size_hint(), 5);
        assert!(conn.is_ready())
    }

    #[crate::test(tarantool = "crate")]
    fn send_bytes_generated() {
        let mut conn = Protocol::new();
        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        conn.send_request(&api::Ping).unwrap();
        assert!(conn.ready_outgoing_len() > 0);
    }

    /// Writes a frame with a ping for each sync.
    fn pings(syncs: &[u64]) -> Vec<u8> {
        let mut buf = Vec::new();
        for &sync in syncs {
            let end = buf.len() as u64;
            let mut cursor = Cursor::new(&mut buf);
            cursor.set_position(end);
            write_to_buffer(&mut cursor, SyncIndex(sync), &api::Ping).unwrap();
        }
        buf
    }

    /// Writes a part of its body, then fails.
    struct FailingRequest;

    impl Request for FailingRequest {
        const TYPE: IProtoType = IProtoType::Call;
        type Response = ();

        fn encode_body(&self, out: &mut impl std::io::Write) -> Result<(), error::Error> {
            out.write_all(b"\x82\xa7partial")?;
            Err(error::Error::other("encoding failed"))
        }

        fn decode_response_body(_in: &mut Cursor<Vec<u8>>) -> Result<(), error::Error> {
            Ok(())
        }
    }

    #[crate::test(tarantool = "crate")]
    fn requests_before_handshake_are_sent_after_it() {
        let mut conn = Protocol::new();
        assert_eq!(conn.send_request(&api::Ping).unwrap(), SyncIndex(0));
        assert_eq!(conn.ready_outgoing_len(), 0);

        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        assert!(conn.is_ready());
        assert_eq!(conn.outgoing, pings(&[0]));
        assert_eq!(conn.pending_outgoing.capacity(), 0);

        assert_eq!(conn.send_request(&api::Ping).unwrap(), SyncIndex(1));
        assert_eq!(conn.outgoing, pings(&[0, 1]));
        assert_eq!(conn.pending_outgoing.capacity(), 0);
    }

    #[crate::test(tarantool = "crate")]
    fn swap_outgoing_data_reuses_buffer() {
        let mut conn = Protocol::new();
        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        conn.send_request(&api::Ping).unwrap();

        let mut buf = Vec::with_capacity(4096);
        buf.extend_from_slice(b"already sent");
        let spare = buf.as_ptr();
        conn.swap_outgoing_data(&mut buf);
        assert_eq!(buf, pings(&[0]));
        assert_eq!(conn.ready_outgoing_len(), 0);

        // The next request is encoded into the buffer the caller handed over.
        conn.send_request(&api::Ping).unwrap();
        assert_eq!(conn.outgoing, pings(&[1]));
        assert_eq!(conn.outgoing.as_ptr(), spare);

        conn.swap_outgoing_data(&mut buf);
        assert_eq!(buf, pings(&[1]));
        assert_eq!(buf.as_ptr(), spare);

        conn.swap_outgoing_data(&mut buf);
        assert!(buf.is_empty());
    }

    /// Feeds an empty OK response for `sync`, as the receiver of the client
    /// does: the size first, then the message.
    fn receive_ok(conn: &mut Protocol, sync: u64) {
        let mut message = Vec::new();
        rmp::encode::write_map_len(&mut message, 3).unwrap();
        rmp::encode::write_pfix(&mut message, iproto_key::REQUEST_TYPE).unwrap();
        rmp::encode::write_uint(&mut message, IProtoType::Ok as _).unwrap();
        rmp::encode::write_pfix(&mut message, iproto_key::SYNC).unwrap();
        rmp::encode::write_uint(&mut message, sync).unwrap();
        rmp::encode::write_pfix(&mut message, iproto_key::SCHEMA_VERSION).unwrap();
        rmp::encode::write_uint(&mut message, 1).unwrap();
        rmp::encode::write_map_len(&mut message, 0).unwrap();

        let mut size = Vec::new();
        rmp::encode::write_u32(&mut size, message.len() as u32).unwrap();
        let res = conn.process_incoming(&mut Cursor::new(size)).unwrap();
        assert_eq!(res, None);
        let res = conn.process_incoming(&mut Cursor::new(message)).unwrap();
        assert_eq!(res, Some(SyncIndex(sync)));
    }

    #[crate::test(tarantool = "crate")]
    fn response_keeps_outgoing_buffer() {
        let mut conn = Protocol::new();
        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        conn.send_request(&api::Ping).unwrap();

        // The sender takes the request and hands over the buffer it has
        // written.
        let mut buf = Vec::with_capacity(4096);
        let spare = buf.as_ptr();
        let capacity = buf.capacity();
        conn.swap_outgoing_data(&mut buf);

        // The response comes while there is nothing to send: the buffer stays.
        receive_ok(&mut conn, 0);
        conn.take_response::<api::Ping>(SyncIndex(0))
            .unwrap()
            .unwrap();
        assert_eq!(conn.outgoing.as_ptr(), spare);
        assert_eq!(conn.outgoing.capacity(), capacity);

        // The next request is encoded into it.
        conn.send_request(&api::Ping).unwrap();
        assert_eq!(conn.outgoing, pings(&[1]));
        assert_eq!(conn.outgoing.as_ptr(), spare);

        // A response that comes while a request waits to be sent leaves the
        // request alone.
        receive_ok(&mut conn, 1);
        assert_eq!(conn.outgoing, pings(&[1]));
        assert_eq!(conn.outgoing.as_ptr(), spare);
    }

    #[crate::test(tarantool = "crate")]
    fn failed_request_is_not_buffered() {
        // Before the handshake.
        let mut conn = Protocol::new();
        conn.send_request(&api::Ping).unwrap();
        conn.send_request(&FailingRequest).unwrap_err();
        assert_eq!(conn.pending_outgoing, pings(&[0]));

        // After the handshake.
        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        conn.send_request(&FailingRequest).unwrap_err();
        assert_eq!(conn.outgoing, pings(&[0]));

        // A failed request does not take a sync.
        assert_eq!(conn.send_request(&api::Ping).unwrap(), SyncIndex(1));
        assert_eq!(conn.outgoing, pings(&[0, 1]));
    }

    #[crate::test(tarantool = "crate")]
    fn failed_request_before_handshake_frees_buffer() {
        let mut conn = Protocol::new();
        conn.send_request(&FailingRequest).unwrap_err();
        assert!(conn.pending_outgoing.is_empty());
        assert!(conn.pending_outgoing.capacity() > 0);

        conn.process_incoming(&mut Cursor::new(fake_greeting()))
            .unwrap();
        assert!(conn.outgoing.is_empty());
        assert_eq!(conn.pending_outgoing.capacity(), 0);
    }

    /// A framed response: the size, the header and the `body`.
    fn response(sync: u8, iproto_type: u16, body: &[u8]) -> Vec<u8> {
        // {REQUEST_TYPE: iproto_type, SYNC: sync, SCHEMA_VERSION: 1}
        let mut message = vec![0x83, 0x00, 0xcd];
        message.extend_from_slice(&iproto_type.to_be_bytes());
        message.extend_from_slice(&[0x01, sync, 0x05, 0x01]);
        message.extend_from_slice(body);
        let mut framed = vec![0xce];
        framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
        framed.extend_from_slice(&message);
        framed
    }

    #[crate::test(tarantool = "crate")]
    fn process_incoming_slice_leaves_body() {
        let mut conn = Protocol::new();
        assert!(conn
            .process_incoming_slice(&fake_greeting())
            .unwrap()
            .is_none());
        assert!(conn.is_ready());

        // {DATA: [1]}
        let body = [0x81, 0x30, 0x91, 0x01];
        // {ERROR: 'boom'}, ER_PROC_LUA
        let error = [0x81, 0x31, 0xa4, b'b', b'o', b'o', b'm'];
        let mut input = response(7, 0, &body);
        input.extend(response(8, 0x8000 | 32, &error));
        let mut start = 0;
        let mut got = Vec::new();
        while start < input.len() {
            let size = conn.read_size_hint();
            let message = &input[start..start + size];
            start += size;
            if let Some((sync, body)) = conn.process_incoming_slice(message).unwrap() {
                got.push((
                    sync.get(),
                    body.map_err(|e| (e.error_code(), e.message().to_owned())),
                ));
            }
        }
        assert_eq!(got, [(7, Ok(&body[..])), (8, Err((32, "boom".to_owned())))]);
        assert_eq!(conn.responses_len(), 0);
    }

    #[crate::test(tarantool = "crate")]
    fn prepare_call_body() {
        use api::{Call, Request as _, ResponseBody};
        type C<'a> = Call<'a, 'a, ()>;

        // {DATA: [1, 'x']} becomes the tuple itself.
        let body = [0x81, 0x30, 0x92, 0x01, 0xa1, b'x'];
        let ResponseBody::Data(tuple) = C::prepare_response_body(&body).unwrap() else {
            panic!("DATA alone is taken as a tuple");
        };
        assert_eq!(tuple.decode::<(u8, String)>().unwrap(), (1, "x".into()));

        // A body with another key is copied and decoded as before.
        let body = [0x82, 0x30, 0x91, 0x01, 0x05, 0x01];
        let prepared = C::prepare_response_body(&body).unwrap();
        assert!(matches!(&prepared, ResponseBody::Raw(raw) if raw == &body));
        let tuple = C::decode_prepared_response(prepared).unwrap();
        assert_eq!(tuple.decode::<(u8,)>().unwrap(), (1,));

        // DATA that is not one whole array is rejected.
        for data in [
            &[0x92, 0x01][..],                     // an element missing
            &[0x91, 0xdb, 0x00, 0x00, 0x01, 0x00], // a string past the end
            &[0x91, 0x01, 0x01],                   // a byte past the array
            &[0x01],                               // not an array
        ] {
            let mut body = vec![0x81, 0x30];
            body.extend_from_slice(data);
            assert!(C::prepare_response_body(&body).is_err(), "{data:x?}");
        }

        // So it is in a body of another form, which is copied first.
        for body in [
            &[0xde, 0x00, 0x01, 0x30, 0x01][..], // {DATA: 1} with a map16 header
            &[0x82, 0x30, 0x92, 0x01],           // an element missing
        ] {
            let prepared = C::prepare_response_body(body).unwrap();
            assert!(C::decode_prepared_response(prepared).is_err(), "{body:x?}");
        }
    }

    #[crate::test(tarantool = "crate")]
    fn process_incoming_slice_handshake() {
        let mut conn = Protocol::with_config(Config {
            creds: Some(("user".into(), "password".into())),
            cluster_uuid: Some("cluster".into()),
            ..Default::default()
        });
        // The greeting, then the responses to ID and to auth, {} each.
        let mut input = fake_greeting();
        input.extend(response(0, 0, &[0x80]));
        input.extend(response(1, 0, &[0x80]));
        let mut start = 0;
        while start < input.len() {
            let size = conn.read_size_hint();
            let message = &input[start..start + size];
            start += size;
            assert!(conn.process_incoming_slice(message).unwrap().is_none());
            if size > 5 && !conn.is_ready() {
                // The next request of the handshake is sent.
                assert!(!conn.take_outgoing_data().is_empty());
            }
        }
        assert!(conn.is_ready());

        let message = response(2, 0, &[0x80]);
        assert!(conn
            .process_incoming_slice(&message[..5])
            .unwrap()
            .is_none());
        let (sync, body) = conn.process_incoming_slice(&message[5..]).unwrap().unwrap();
        assert_eq!((sync.get(), body.unwrap()), (2, &[0x80][..]));
    }

    #[crate::test(tarantool = "crate")]
    fn decode_prepared_data_by_default() {
        use api::{Request as _, ResponseBody, Select};
        type S<'a> = Select<'a, ()>;

        // The rows of a select, [[1], [2]], as DATA alone.
        let data = crate::tuple::Tuple::try_from_slice(&[0x92, 0x91, 0x01, 0x91, 0x02]).unwrap();
        let rows = S::decode_prepared_response(ResponseBody::Data(data)).unwrap();
        let rows: Vec<(u8,)> = rows.iter().map(|row| row.decode().unwrap()).collect();
        assert_eq!(rows, [(1,), (2,)]);
    }
}
