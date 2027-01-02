//! Helpers for serving a single loopback connection from curl.

use std::{
    io,
    net::{TcpListener, TcpStream},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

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

/// Configures curl to bypass proxies and time out after ten seconds.
pub fn curl() -> Command {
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
    command
}

/// Serves one connection and returns curl's stdout after a successful exit.
pub fn run(listener: &TcpListener, mut command: Command, serve: impl FnOnce(TcpStream)) -> Vec<u8> {
    let mut curl = Curl(Some(
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ));
    serve(accept(listener));
    let output = curl.0.take().unwrap().wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    output.stdout
}
