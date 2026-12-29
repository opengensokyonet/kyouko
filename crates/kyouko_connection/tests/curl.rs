#![forbid(unsafe_code)]
mod support;

use kyouko_connection::{ServerConnection, body::BodyEvent};
use kyouko_wire::{fields::Fields, framing::Body, line::HttpVersion};
use std::{
    io,
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};
use support::{Stream, ready, response};

struct Curl(Option<Child>);
impl Drop for Curl {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
fn accept(listener: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                socket
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                return socket;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(e) => panic!("curl failed to connect: {e}"),
        }
    }
}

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
        let mut command = Command::new("curl");
        command.args([
            "-q",
            "--silent",
            "--show-error",
            "--noproxy",
            "*",
            "--max-time",
            "10",
        ]);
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
        let mut curl = Curl(Some(
            command
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        ));
        let mut server = ServerConnection::new(Stream::new(accept(&listener), 8192));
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
        drop(server);
        let output = curl.0.take().unwrap().wait_with_output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            output.stdout,
            if legacy {
                b"ok".as_slice()
            } else {
                b"downloaddownload"
            }
        );
    }
}
