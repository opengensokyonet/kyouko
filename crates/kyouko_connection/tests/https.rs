//! HTTP/1.1 over TLS 1.3 using the public connection and record APIs.
#![forbid(unsafe_code)]
mod loopback;
mod support;

use bytes::Bytes;
use kasen_handshake::{
    alert::AlertDescription,
    cipher_suite::CipherSuite,
    client::{
        ServerTarget,
        handshake::{ClientHandshakeConfiguration, TicketReception},
        offering::PreferenceOffering,
        ticket::TakeOnceTicketMap,
    },
    client_auth::{ClientIdentity, ServerClientAuth},
    clock::SystemClock,
    extension::{
        alpn::{ProtocolName, ProtocolNameList},
        early_data::MaxEarlyDataSize,
    },
    message::new_session_ticket::TicketLifetime,
    server::{
        choice::{GroupPreference, PreferenceTable},
        handshake::ServerHandshakeConfiguration,
        identity::CertifiedKey,
        layers::PassThroughLayers,
        targets::SniTargets,
        ticket::ZeroRttOnceTicketTable,
    },
    verify::{
        AnchorStore, NoRevocationCheck, NoTransparencyCheck, SpkiDistrustList, SubjectPublicKey,
        WebPkiVerifier,
    },
};
use kasen_record::{
    AlertLevel, ClientRecordOptions, ServerRecordOptions, TlsError, TlsStream, accept,
    accept_with_client_auth, connect, connect_with_client_identity, connect_with_early_data,
};
use kyouko_connection::{
    ClientConnection, ServerConnection, UpgradedIo, body::BodyEvent, client::PreparedHead,
};
use kyouko_wire::{
    Limits,
    fields::{Fields, parse_field},
    framing::Body,
    line::{HttpVersion, RequestLine},
};
use nitori_crypto::NamedGroup;
use nitori_crypto_aws_lc::{AwsLcBackend, Ed25519SigningKey};
use nitori_io::prelude::*;
use nitori_sync::MutexSynchronization;
use std::{
    cell::RefCell,
    collections::VecDeque,
    hash::RandomState,
    io,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};
use support::{Stream, fields, ready, response};

const H1: &[u8] = b"http/1.1";
const HOST: &[u8] = b"host: localhost";
const CLIENT: &[u8] = include_bytes!("https/client.der");
const SERVER: &[u8] = include_bytes!("https/server.der");
const SUITE: CipherSuite = CipherSuite::TLS_AES_128_GCM_SHA256;

type Tickets = Arc<TakeOnceTicketMap<SystemClock, MutexSynchronization, RandomState>>;
type Issuer = ZeroRttOnceTicketTable<
    &'static str,
    AwsLcBackend,
    SystemClock,
    MutexSynchronization,
    RandomState,
>;
type Verifier = WebPkiVerifier<
    AwsLcBackend,
    AnchorStore<MutexSynchronization>,
    SpkiDistrustList<MutexSynchronization>,
    NoRevocationCheck,
    NoTransparencyCheck,
    SystemClock,
>;
type ClientConfig = ClientHandshakeConfiguration<
    AwsLcBackend,
    PreferenceOffering<MutexSynchronization, RandomState>,
    Tickets,
    Verifier,
    SystemClock,
    (),
    (),
>;
type ServerConfig = ServerHandshakeConfiguration<
    AwsLcBackend,
    PreferenceTable,
    Issuer,
    PassThroughLayers,
    SniTargets<&'static str>,
    CertifiedKey<Ed25519SigningKey>,
    SystemClock,
    (),
    (),
    (),
>;
type ClientTls =
    TlsStream<Stream<Memory>, AwsLcBackend, TicketReception<AwsLcBackend, Tickets, SystemClock>>;
type ServerTls = TlsStream<Stream<Memory>, AwsLcBackend>;

struct Endpoints {
    tickets: Tickets,
    issuer: Issuer,
}

// The test leaves use repeated-byte Ed25519 seeds in a PKCS#8 v1 document.
// Only the CA's public certificate is needed for verification.
fn identity(leaf: &'static [u8], seed: u8) -> CertifiedKey<Ed25519SigningKey> {
    let mut key = vec![
        0x30, 0x2e, 2, 1, 0, 0x30, 5, 6, 3, 0x2b, 0x65, 0x70, 4, 0x22, 4, 0x20,
    ];
    key.extend([seed; 32]);
    CertifiedKey::new(
        vec![Bytes::from_static(leaf)],
        Ed25519SigningKey::from_pkcs8(&key).unwrap(),
    )
    .unwrap()
}

fn protocol() -> ProtocolName<Bytes> {
    ProtocolName::new(Bytes::from_static(H1)).unwrap()
}

impl Endpoints {
    fn new() -> Self {
        Self {
            tickets: Arc::new(TakeOnceTicketMap::new(
                SystemClock,
                Duration::from_secs(3600),
                4,
            )),
            issuer: Issuer::new(
                AwsLcBackend,
                SystemClock,
                1,
                TicketLifetime::new(3600).unwrap(),
                true,
                8,
            ),
        }
    }

    fn client(&self) -> ClientConfig {
        ClientConfig {
            backend: AwsLcBackend,
            offering: PreferenceOffering::new(
                vec![SUITE],
                vec![NamedGroup::X25519],
                vec![NamedGroup::X25519],
            )
            .unwrap(),
            tickets: self.tickets.clone(),
            verifier: Verifier::new(
                AwsLcBackend,
                AnchorStore::from_pem(include_bytes!("https/ca.pem")).unwrap(),
                SpkiDistrustList::default(),
                NoRevocationCheck,
                NoTransparencyCheck,
                SystemClock,
            ),
            clock: SystemClock,
            key_log: (),
            protocol_configuration: (),
            target: ServerTarget::from_host_name("localhost").unwrap(),
            application_protocols: Some(ProtocolNameList::new(vec![protocol()]).unwrap()),
            settings: Default::default(),
        }
    }

    fn server(&self) -> ServerConfig {
        let mut targets = SniTargets::new();
        targets.insert("localhost", "web", vec![protocol()]);
        ServerConfig {
            backend: AwsLcBackend,
            choice: PreferenceTable::new(
                vec![SUITE],
                vec![NamedGroup::X25519],
                GroupPreference::TableOrder,
            ),
            tickets: self.issuer.clone(),
            layers: PassThroughLayers,
            targets,
            identity: identity(SERVER, 1),
            clock: SystemClock,
            key_log: (),
            ticket_issue_failures: (),
            protocol_configuration: (),
            settings: Default::default(),
        }
    }

    fn open(&self, step: usize, options: ServerRecordOptions) -> (ClientTls, ServerTls) {
        let (a, b) = pair(step);
        let (c, s) = handshake(
            connect(a, self.client(), ClientRecordOptions::new()),
            accept(b, self.server(), options),
        );
        let (c, s) = (c.unwrap(), s.unwrap());
        assert_protocol(&c, &s);
        assert!(!c.early_data_accepted() && !s.early_data_accepted());
        (c, s)
    }
}

fn assert_protocol(c: &ClientTls, s: &ServerTls) {
    assert_eq!(c.alpn(), Some(H1));
    assert_eq!(s.alpn(), Some(H1));
    assert_eq!(c.cipher_suite(), SUITE);
    assert_eq!(s.cipher_suite(), SUITE);
}

type Queue = Rc<RefCell<VecDeque<u8>>>;
struct Memory {
    input: Queue,
    output: Queue,
}
impl io::Read for Memory {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let mut input = self.input.borrow_mut();
        if input.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        io::Read::read(&mut *input, out)
    }
}
impl io::Write for Memory {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.output.borrow_mut().extend(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn pair(step: usize) -> (Stream<Memory>, Stream<Memory>) {
    let (a, b) = (Queue::default(), Queue::default());
    (
        Stream::new(
            Memory {
                input: a.clone(),
                output: b.clone(),
            },
            step,
        ),
        Stream::new(
            Memory {
                input: b,
                output: a,
            },
            step,
        ),
    )
}

#[derive(Default)]
struct Wakes(AtomicUsize);
impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

// Stream signals a retry on WouldBlock. Poll both peers before retrying.
// After negotiation every HTTP operation is ordered and must finish in one poll.
fn handshake<A: Future, B: Future>(client: A, server: B) -> (A::Output, B::Output) {
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    let mut cx = Context::from_waker(&waker);
    let (mut a, mut b) = (Box::pin(client), Box::pin(server));
    let (mut c, mut s) = (None, None);
    for _ in 0..32 {
        let before = wakes.0.load(Ordering::Relaxed);
        if c.is_none()
            && let Poll::Ready(v) = a.as_mut().poll(&mut cx)
        {
            c = Some(v);
        }
        if s.is_none()
            && let Poll::Ready(v) = b.as_mut().poll(&mut cx)
        {
            s = Some(v);
        }
        let count = wakes.0.load(Ordering::Relaxed);
        (c, s) = match (c, s) {
            (Some(client), Some(server)) => {
                return (client, server);
            }
            unfinished => unfinished,
        };
        assert!(count > before, "handshake stalled");
    }
    panic!("handshake failed to complete")
}

fn line(bytes: &[u8]) -> RequestLine {
    RequestLine::parse(bytes).unwrap()
}

fn get(client: &mut ClientConnection<ClientTls>, server: &mut ServerConnection<ServerTls>) {
    ready(client.send_head(&line(b"GET / HTTP/1.1"), &fields(&[HOST]))).unwrap();
    answer(client, server, b"GET / HTTP/1.1", false);
}

fn answer(
    client: &mut ClientConnection<ClientTls>,
    server: &mut ServerConnection<ServerTls>,
    expected: &[u8],
    early: bool,
) {
    let request = ready(server.read_request()).unwrap().unwrap();
    assert_eq!(request.from_initial_input(), early);
    assert_eq!(request.head.line(), &line(expected));
    assert_eq!(request.body, Body::None);
    ready(server.send_response(response(200, &[b"content-length: 2"]))).unwrap();
    ready(server.write_body(b"ok")).unwrap();
    ready(server.finish_body(&Fields::new())).unwrap();
    assert_eq!(
        ready(client.read_response())
            .unwrap()
            .head
            .line
            .status
            .get(),
        200
    );
    assert_eq!(
        ready(client.read_body()).unwrap(),
        BodyEvent::Data(Bytes::from_static(b"ok"))
    );
    assert_eq!(ready(client.read_body()).unwrap(), BodyEvent::End);
    assert!(client.is_reusable() && server.is_reusable());
}

fn chunked(mut next: impl FnMut() -> BodyEvent, expected: &[u8], trailer: &[u8]) {
    let mut rest = expected;
    while !rest.is_empty() {
        let BodyEvent::Data(data) = next() else {
            panic!("expected payload")
        };
        assert!((1..=8192).contains(&data.len()));
        rest = rest.strip_prefix(data.as_ref()).unwrap();
    }
    assert_eq!(next(), BodyEvent::Trailer(parse_field(trailer).unwrap()));
    assert_eq!(next(), BodyEvent::End);
}

#[test]
fn persistent_continue_chunked_trailers_and_half_close() {
    for step in [8192, 1] {
        let (client, server) = Endpoints::new().open(step, ServerRecordOptions::new());
        assert!(!client.resumed() && !server.resumed());
        assert_eq!(client.peer_certificates(), [Bytes::from_static(SERVER)]);
        let mut c = ClientConnection::new(client);
        let mut s = ServerConnection::new(server);
        let post = line(b"POST /upload HTTP/1.1");
        let headers = fields(&[
            HOST,
            b"expect: 100-continue",
            b"transfer-encoding: chunked",
            b"trailer: x-upload",
        ]);
        assert_eq!(ready(c.send_head(&post, &headers)).unwrap(), Body::Chunked);
        let req = ready(s.read_request()).unwrap().unwrap();
        assert_eq!(req.head.line(), &post);
        assert!(req.expect_continue);
        assert_eq!(req.body, Body::Chunked);
        assert!(ready(c.write_body(b"too soon")).is_err());
        ready(s.send_continue()).unwrap();
        let interim = ready(c.read_response()).unwrap();
        assert!(interim.is_interim());
        assert_eq!(interim.head.line.status.get(), 100);
        // Cross both the HTTP read window and a full TLS application record.
        let mut payload = vec![0x5a; 16385];
        ready(c.write_body(&payload)).unwrap();
        ready(c.write_body(b"end")).unwrap();
        ready(c.finish_body(&fields(&[b"x-upload: done"]))).unwrap();
        payload.extend_from_slice(b"end");
        chunked(
            || ready(s.read_body()).unwrap(),
            &payload,
            b"x-upload: done",
        );
        ready(s.send_response(response(
            200,
            &[b"transfer-encoding: chunked", b"trailer: x-download"],
        )))
        .unwrap();
        ready(s.write_body(b"down")).unwrap();
        ready(s.write_body(b"load")).unwrap();
        ready(s.finish_body(&fields(&[b"x-download: done"]))).unwrap();
        let head = ready(c.read_response()).unwrap();
        assert_eq!(head.head.line.status.get(), 200);
        assert_eq!(head.body, Body::Chunked);
        chunked(
            || ready(c.read_body()).unwrap(),
            b"download",
            b"x-download: done",
        );
        assert!(c.is_reusable() && s.is_reusable());
        get(&mut c, &mut s);

        ready(c.send_head(&line(b"GET /last HTTP/1.1"), &fields(&[HOST]))).unwrap();
        ready(s.read_request()).unwrap().unwrap();
        assert_eq!(
            ready(s.send_response(response(200, &[]))).unwrap(),
            Body::UntilClose
        );
        ready(s.write_body(b"last")).unwrap();
        ready(s.finish_body(&Fields::new())).unwrap();
        let mut tls = s.into_parts().io;
        ready(tls.shutdown()).unwrap();
        assert_eq!(ready(c.read_response()).unwrap().body, Body::UntilClose);
        assert_eq!(
            ready(c.read_body()).unwrap(),
            BodyEvent::Data(Bytes::from_static(b"last"))
        );
        assert_eq!(ready(c.read_body()).unwrap(), BodyEvent::End);
        assert!(!c.is_reusable());
        ready(c.into_parts().io.shutdown()).unwrap();
        assert!(
            ready(Pin::new(&mut tls).read(&mut Vec::new()))
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn psk_resumption_then_early_get_without_replay() {
    let endpoints = Endpoints::new();
    let options =
        || ServerRecordOptions::new().with_max_early_data_size(MaxEarlyDataSize::new(1024));
    // Reading each response processes the ticket for the next connection.
    for resumed in [false, true] {
        let (c, s) = endpoints.open(1, options());
        assert_eq!(c.resumed(), resumed);
        assert_eq!(s.resumed(), resumed);
        get(&mut ClientConnection::new(c), &mut ServerConnection::new(s));
    }
    // Only an accepted offer creates an outstanding request. After rejection,
    // the next ordinary GET must be the first request seen by the server.
    for accepted in [true, false] {
        let early = b"GET /early HTTP/1.1";
        let next = b"GET /second HTTP/1.1";
        let prepare = |raw: &[u8]| {
            PreparedHead::new(&line(raw), &fields(&[HOST]), Limits::default()).unwrap()
        };
        let first = prepare(early);
        let second = prepare(next);
        assert_eq!(first.body(), Body::None);
        let offer = Bytes::from([first.bytes().as_ref(), second.bytes().as_ref()].concat());
        let (a, b) = pair(1);
        let mut config = endpoints.client();
        config.settings.early_data = true;
        let (c, s) = handshake(
            connect_with_early_data(
                a,
                config,
                ClientRecordOptions::new().with_early_data(true),
                offer.clone(),
            ),
            accept(b, endpoints.server(), options().with_early_data(accepted)),
        );
        let (c, mut s) = (c.unwrap(), s.unwrap());
        assert_protocol(&c, &s);
        assert!(c.resumed() && s.resumed());
        assert_eq!(c.early_data_accepted(), accepted);
        assert_eq!(s.early_data_accepted(), accepted);
        let input = s.take_early_data();
        assert!(s.early_data().is_empty());
        let (mut client, mut server) = if accepted {
            assert_eq!(input, offer);
            let mut server = ServerConnection::with_input(s, Default::default(), input.into());
            let mut client = first.into_connection(c);
            answer(&mut client, &mut server, early, true);
            assert_eq!(server.initial_input_remaining(), second.bytes().len());
            // Attach the second response decoder before the server replies again.
            let parts = client.into_parts();
            assert!(parts.unread.is_empty());
            let mut client = second.into_connection(parts.io);
            answer(&mut client, &mut server, next, true);
            assert_eq!(server.initial_input_remaining(), 0);
            (client, server)
        } else {
            assert!(input.is_empty());
            (ClientConnection::new(c), ServerConnection::new(s))
        };
        get(&mut client, &mut server);
        ready(client.into_parts().io.shutdown()).unwrap();
        assert!(ready(server.read_request()).unwrap().is_none());
    }
}

fn verify_client(chain: &[Bytes]) -> Result<SubjectPublicKey, AlertDescription> {
    if chain != [Bytes::from_static(CLIENT)] {
        return Err(AlertDescription::BAD_CERTIFICATE);
    }
    Ok(SubjectPublicKey::from_spki(include_bytes!("https/client-spki.der")).unwrap())
}

#[test]
fn required_and_optional_client_certificates() {
    let endpoints = Endpoints::new();
    for required in [true, false] {
        // The server certificate has a valid key but is not the pinned client.
        for (credential, expected_alert) in [
            (Some(identity(CLIENT, 2)), None),
            (
                None,
                required.then_some(AlertDescription::CERTIFICATE_REQUIRED),
            ),
            (
                Some(identity(SERVER, 1)),
                Some(AlertDescription::BAD_CERTIFICATE),
            ),
        ] {
            let present = credential.is_some();
            let policy = if required {
                ServerClientAuth::required(verify_client)
            } else {
                ServerClientAuth::optional(verify_client)
            };
            let (a, b) = pair(1);
            let (c, s) = handshake(
                async {
                    let options = ClientRecordOptions::new();
                    if let Some(key) = credential {
                        let id = ClientIdentity::new(key);
                        connect_with_client_identity(
                            a,
                            endpoints.client(),
                            options.with_client_identity(id),
                        )
                        .await
                        .unwrap()
                    } else {
                        connect(a, endpoints.client(), options).await.unwrap()
                    }
                },
                accept_with_client_auth(
                    b,
                    endpoints.server(),
                    ServerRecordOptions::new().with_client_auth(policy),
                ),
            );
            if let Some(expected) = expected_alert {
                let Err(error) = s else {
                    panic!("accepted invalid client authentication")
                };
                assert_eq!(
                    error.alert().or_else(|| error.transport()?.alert()),
                    Some(expected)
                );
                let mut c = c;
                let mut plaintext = Vec::new();
                let alert = ready(Pin::new(&mut c).read(&mut plaintext)).unwrap_err();
                assert!(
                    matches!(
                        alert,
                        TlsError::PeerAlert {
                            level: AlertLevel::Fatal,
                            description,
                        } if description == expected
                    ),
                    "{alert:?}"
                );
                assert!(plaintext.is_empty());
                continue;
            }
            let s = s.unwrap();
            assert_protocol(&c, &s);
            assert!(!c.resumed() && !s.resumed());
            if present {
                assert_eq!(s.peer_certificates(), [Bytes::from_static(CLIENT)]);
            } else {
                assert!(s.peer_certificates().is_empty());
            }
            get(&mut ClientConnection::new(c), &mut ServerConnection::new(s));
        }
    }
}

#[test]
fn connect_and_switch_preserve_decrypted_prefixes() {
    for (request, headers, status, reply, framing) in [
        (
            line(b"CONNECT localhost:443 HTTP/1.1"),
            fields(&[b"host: localhost:443"]),
            200,
            b"HTTP/1.1 200 OK\r\n\r\n".as_slice(),
            Body::Tunnel,
        ),
        (
            line(b"GET /chat HTTP/1.1"),
            fields(&[HOST, b"connection: upgrade", b"upgrade: chat"]),
            101,
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: chat\r\n\r\n",
            Body::Upgrade,
        ),
    ] {
        // One TLS write places the head and first tunnel bytes in the same record.
        let (mut c, s) = Endpoints::new().open(1, ServerRecordOptions::new());
        let head = PreparedHead::new(&request, &headers, Limits::default()).unwrap();
        let bytes = [head.bytes().as_ref(), b"pre"].concat();
        ready(Pin::new(&mut c).write_all(bytes.as_slice(), ())).unwrap();
        ready(Pin::new(&mut c).flush()).unwrap();
        let mut client = head.into_connection(c);
        let mut server = ServerConnection::new(s);
        assert_eq!(
            ready(server.read_request()).unwrap().unwrap().head.line(),
            &request
        );
        let response = if status == 101 {
            response(status, &[b"connection: upgrade", b"upgrade: chat"])
        } else {
            response(status, &[])
        };
        assert_eq!(ready(server.send_response(response)).unwrap(), framing);
        let mut server: UpgradedIo<ServerTls> = server.into_upgraded().unwrap();
        assert_eq!(server.unread.as_ref(), b"pre");
        assert_eq!(ready(client.read_response()).unwrap().body, framing);
        let mut client: UpgradedIo<ClientTls> = client.into_upgraded().unwrap();
        ready(Pin::new(&mut client).write_all(b"fix".as_slice(), ())).unwrap();
        ready(Pin::new(&mut client).flush()).unwrap();
        let mut data = Vec::new();
        ready(Pin::new(&mut server).read_exact(&mut data, 6)).unwrap();
        assert_eq!(data, b"prefix");
        assert!(server.unread.is_empty());
        ready(client.io.shutdown()).unwrap();
        assert!(
            ready(Pin::new(&mut server).read(&mut Vec::new()))
                .unwrap()
                .is_none()
        );
        ready(Pin::new(&mut server).write_all(b"pong".as_slice(), ())).unwrap();
        ready(Pin::new(&mut server).flush()).unwrap();
        data.clear();
        ready(Pin::new(&mut client).read_exact(&mut data, 4)).unwrap();
        assert_eq!(data, b"pong");
        ready(server.io.shutdown()).unwrap();
        assert!(
            ready(Pin::new(&mut client).read(&mut Vec::new()))
                .unwrap()
                .is_none()
        );

        // In the reverse direction use a peer that coalesces its response
        // with application data. ServerConnection flushes each head separately.
        let (c, mut s) = Endpoints::new().open(1, ServerRecordOptions::new());
        let mut client = ClientConnection::new(c);
        ready(client.send_head(&request, &headers)).unwrap();
        let mut server = ServerConnection::new(&mut s);
        assert_eq!(
            ready(server.read_request()).unwrap().unwrap().head.line(),
            &request
        );
        let s = server.into_parts().io;
        let bytes = [reply, b"pre"].concat();
        ready(Pin::new(&mut *s).write_all(bytes.as_slice(), ())).unwrap();
        ready(Pin::new(&mut *s).write_all(b"fix".as_slice(), ())).unwrap();
        ready(Pin::new(s).flush()).unwrap();
        assert_eq!(ready(client.read_response()).unwrap().body, framing);
        let mut client = client.into_upgraded().unwrap();
        assert_eq!(client.unread.as_ref(), b"pre");
        data.clear();
        ready(Pin::new(&mut client).read_exact(&mut data, 6)).unwrap();
        assert_eq!(data, b"prefix");
        assert!(client.unread.is_empty());
    }
}

#[test]
fn curl_tls13_http11_loopback() {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("HTTPS loopback listener");
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut command = loopback::curl();
    command.args([
        "--ipv4",
        "--tlsv1.3",
        "--http1.1",
        "--fail",
        "--cacert",
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/https/ca.pem"),
        "--resolve",
        &format!("localhost:{port}:127.0.0.1"),
        "--write-out",
        "/%{http_version}/%{response_code}/%{ssl_verify_result}",
        &format!("https://localhost:{port}/secure"),
    ]);
    let stdout = loopback::run(&listener, command, |socket| {
        let tls = ready(accept(
            Stream::new(socket, 8192),
            Endpoints::new().server(),
            ServerRecordOptions::new(),
        ))
        .unwrap();
        assert_eq!(tls.alpn(), Some(H1));
        assert_eq!(tls.cipher_suite(), SUITE);
        let mut server = ServerConnection::new(tls);
        let request = ready(server.read_request()).unwrap().unwrap();
        assert_eq!(request.head.line().version, HttpVersion::Http11);
        assert_eq!(request.head.line(), &line(b"GET /secure HTTP/1.1"));
        ready(server.send_response(response(200, &[b"connection: close"]))).unwrap();
        ready(server.write_body(b"secure")).unwrap();
        ready(server.finish_body(&Fields::new())).unwrap();
        ready(server.into_parts().io.shutdown()).unwrap();
    });
    assert_eq!(stdout, b"secure/1.1/200/0");
}
