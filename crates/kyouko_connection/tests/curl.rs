//! HTTP interoperability with curl over a loopback connection.

mod loopback;
mod support;

use kyouko_connection::{ServerConfig, ServerConnection, body::BodyEvent};
use kyouko_wire::{fields::Fields, framing::Body, line::HttpVersion};
use std::{io, net::TcpListener, process::Command};
use support::{Stream, ready, response};

#[test]
fn curl_loopback() {
    if let Err(error) = Command::new("curl").args(["-q", "--version"]).output() {
        if error.kind() == io::ErrorKind::NotFound {
            eprintln!("skipping loopback because curl is unavailable");
            return;
        }
        panic!("curl failed to start: {error}")
    }
    let listener = match TcpListener::bind(("127.0.0.1", 0)) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            eprintln!("skipping curl because loopback is denied: {e}");
            return;
        }
        result => result.unwrap(),
    };
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    for legacy in [false, true] {
        let mut command = loopback::curl();
        if legacy {
            command.args(["--http1.0", &url]);
        } else {
            command.args([
                "--http1.1",
                "-H",
                "Transfer-Encoding: chunked",
                "-H",
                "Expect: 100-continue",
                "--data-binary",
                "upload",
                &url,
                &url,
            ]);
        }
        let stdout = loopback::run(&listener, command, |socket| {
            let mut server = ServerConnection::with_config(
                Stream::new(socket, 8192),
                ServerConfig {
                    allow_http10: legacy,
                    ..Default::default()
                },
            );
            if legacy {
                let head = ready(server.read_request()).unwrap().unwrap();
                assert_eq!(head.head.line().version, HttpVersion::Http10);
                ready(server.send_response(response(200, &[b"content-length: 2"]))).unwrap();
                ready(server.write_body(b"ok")).unwrap();
                ready(server.finish_body(&Fields::new())).unwrap();
                assert!(!server.is_reusable());
            } else {
                for _ in 0..2 {
                    let request = ready(server.read_request()).unwrap().unwrap();
                    assert_eq!(request.head.line().version, HttpVersion::Http11);
                    assert_eq!(request.body, Body::Chunked);
                    assert!(request.expect_continue);
                    ready(server.send_continue()).unwrap();
                    let mut upload = Vec::new();
                    loop {
                        match ready(server.read_body()).unwrap() {
                            BodyEvent::Data(bytes) => upload.extend_from_slice(&bytes),
                            BodyEvent::End => break,
                            BodyEvent::Trailer(_) => panic!("unexpected upload trailer"),
                        }
                    }
                    assert_eq!(upload, b"upload");
                    ready(server.send_response(response(200, &[b"transfer-encoding: chunked"])))
                        .unwrap();
                    ready(server.write_body(b"down")).unwrap();
                    ready(server.write_body(b"load")).unwrap();
                    ready(server.finish_body(&Fields::new())).unwrap();
                    assert!(server.is_reusable());
                }
            }
        });
        assert_eq!(
            stdout,
            if legacy {
                b"ok".as_slice()
            } else {
                b"downloaddownload"
            }
        );
    }
}
