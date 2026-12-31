//! `leani serve` shuts down promptly while clients hold streams open.
#![cfg(unix)]

use std::{
    collections::BTreeSet,
    fs,
    io::{Read as _, Write as _},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};

/// Kills the node when a test ends before it exited.
struct Node {
    child: Child,
    log: PathBuf,
}

impl Node {
    fn log(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn wait_for_exit(&mut self, within: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().expect("node status") {
                return Some(status);
            }
            thread::sleep(Duration::from_millis(20));
        }
        None
    }

    fn interrupt(&self) {
        let status = Command::new("kill")
            .args(["-INT", &self.child.id().to_string()])
            .status()
            .expect("send SIGINT");
        assert!(status.success(), "kill -INT failed");
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A free port no other test here was given: a probed port is free again
/// until its node binds it, and a test that probes meanwhile may get the same
/// one and talk to the other's node.
fn free_port() -> u16 {
    static GIVEN: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
    loop {
        let port = TcpListener::bind("127.0.0.1:0")
            .expect("port probe")
            .local_addr()
            .expect("probed address")
            .port();
        if GIVEN.lock().expect("given ports").insert(port) {
            return port;
        }
    }
}

/// A node serving one block-summary processor from its own store: no live
/// source, no finality, and no RPC history, so it never leaves the machine.
fn write_config(
    directory: &Path,
    api: u16,
    rpc: u16,
    websocket: u16,
    api_settings: &str,
) -> PathBuf {
    let path = directory.join("leani.toml");
    fs::write(
        &path,
        format!(
            r#"config_version = 1
data_dir = "{data_dir}"

[chain]
name = "ethereum-mainnet"
chain_id = 1

[budgets]
memory_bytes = 67108864
temporary_disk_bytes = 67108864
pending_delta_bytes = 16777216
recent_raw_soft_bytes = 16777216
recent_raw_hard_bytes = 33554432
source_concurrency = 2
mapper_concurrency = 2

[[sources.history]]
id = "xatu"
kind = "xatu"
priority = 10
trust = "trusted_dataset"

[sources.live]
kind = "disabled"
minimum_peers = 0

[finality]
kind = "disabled"
checkpoint = ""

[[processors]]
id = "block-summary"
instance = "shutdown-blocks"
version = "1.3.0"
history_mode = "on_demand"
start_block = 0

[processors.state]
mode = "checkpointed"

[processors.output]
mode = "full"

[processors.delivery]
mode = "window"

[processors.checkpoint]
mode = "automatic"
keep = 3

[processors.undo]
mode = "unfinalized"
safety_blocks = 256

[rpc]
http_bind = "127.0.0.1:{rpc}"
ws_bind = "127.0.0.1:{websocket}"
historical_mode = "disabled"
transaction_locator = false
minimum_recent_blocks = 128

[api]
bind = "127.0.0.1:{api}"
{api_settings}
"#,
            data_dir = directory.join("data").display(),
        ),
    )
    .expect("write configuration");
    path
}

fn start_node(directory: &Path, api_settings: &str) -> (Node, u16, u16) {
    let (api, rpc, websocket) = (free_port(), free_port(), free_port());
    let config = write_config(directory, api, rpc, websocket, api_settings);
    let log = directory.join("node.log");
    let output = fs::File::create(&log).expect("node log");
    let child = Command::new(env!("CARGO_BIN_EXE_leani"))
        .arg("--config")
        .arg(&config)
        .arg("serve")
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect("node log"))
        .stderr(output)
        .spawn()
        .expect("start leani serve");
    let mut node = Node { child, log };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = node.child.try_wait().expect("node status") {
            panic!("leani serve exited with {status}:\n{}", node.log());
        }
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", api)) {
            let request = format!(
                "GET /health/live HTTP/1.1\r\nHost: 127.0.0.1:{api}\r\nConnection: close\r\n\r\n"
            );
            let mut response = String::new();
            if stream.write_all(request.as_bytes()).is_ok()
                && stream.read_to_string(&mut response).is_ok()
                && response.starts_with("HTTP/1.1 200")
            {
                return (node, api, websocket);
            }
        }
        assert!(
            Instant::now() < deadline,
            "leani serve never became live:\n{}",
            node.log()
        );
        thread::sleep(Duration::from_millis(50));
    }
}

/// Read from `stream` until what it sent contains `marker`.
fn read_until(stream: &mut TcpStream, marker: &str) -> String {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("read timeout");
    let mut received = Vec::new();
    let mut buffer = [0_u8; 4_096];
    while !String::from_utf8_lossy(&received).contains(marker) {
        let read = stream.read(&mut buffer).expect("read from the node");
        assert_ne!(read, 0, "the node closed the connection before {marker:?}");
        received.extend_from_slice(&buffer[..read]);
    }
    String::from_utf8_lossy(&received).into_owned()
}

#[test]
fn a_shutdown_signal_ends_open_streams_and_the_node_exits_promptly() {
    // Audit M-N2: an open change stream held the graceful shutdown forever,
    // because its body ignored the node's cancellation.
    let directory = tempfile::tempdir().expect("temporary directory");
    let (mut node, api, websocket) = start_node(directory.path(), "");

    let mut changes = TcpStream::connect(("127.0.0.1", api)).expect("connect to the API");
    write!(
        changes,
        "GET /v1/processors/shutdown-blocks/stream HTTP/1.1\r\nHost: 127.0.0.1:{api}\r\nAccept: text/event-stream\r\n\r\n"
    )
    .expect("open the change stream");
    read_until(&mut changes, "event: hello");

    let mut rpc = TcpStream::connect(("127.0.0.1", websocket)).expect("connect to RPC");
    write!(
        rpc,
        "GET / HTTP/1.1\r\nHost: 127.0.0.1:{websocket}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    )
    .expect("open a WebSocket");
    let upgrade = read_until(&mut rpc, "\r\n\r\n");
    assert!(upgrade.starts_with("HTTP/1.1 101"), "{upgrade}");

    node.interrupt();

    // The change stream ends: its response completes and the connection
    // closes.
    changes
        .set_read_timeout(Some(Duration::from_secs(8)))
        .expect("read timeout");
    let mut rest = Vec::new();
    let ended = changes.read_to_end(&mut rest);
    assert!(
        ended.is_ok(),
        "the change stream stayed open after the shutdown signal: {ended:?}\n{}",
        node.log()
    );

    // The WebSocket connection gets a going-away close frame.
    rpc.set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    let mut frame = [0_u8; 4];
    rpc.read_exact(&mut frame)
        .unwrap_or_else(|error| panic!("no WebSocket close frame: {error}\n{}", node.log()));
    assert_eq!(frame[0], 0x88, "not a final close frame: {frame:?}");
    assert_eq!(u16::from_be_bytes([frame[2], frame[3]]), 1001, "{frame:?}");

    // The node exits successfully, well within its shutdown deadline.
    let status = node
        .wait_for_exit(Duration::from_secs(5))
        .unwrap_or_else(|| panic!("leani serve did not exit:\n{}", node.log()));
    assert!(status.success(), "{status}\n{}", node.log());
}

#[test]
fn sigterm_ends_a_node_that_starts_with_it_ignored() {
    // A process that runs as PID 1 in a container, or whose parent ignores
    // SIGTERM, has no default action for it: nothing but leani ends the node
    // before `serve` listens for the signal.
    let directory = tempfile::tempdir().expect("temporary directory");
    let archive = TcpListener::bind("127.0.0.1:0").expect("archive listener");
    let remote = format!(
        "http://127.0.0.1:{}/",
        archive.local_addr().expect("archive address").port()
    );
    let log = directory.path().join("node.log");
    let output = fs::File::create(&log).expect("node log");
    let child = Command::new("sh")
        .args(["-c", r#"trap "" TERM; exec "$0" "$@""#])
        .arg(env!("CARGO_BIN_EXE_leani"))
        .args(["archive", "serve", "--network", "sepolia", "--no-live"])
        .args(["--no-index", "--remote", &remote])
        .args(["--signer", "0x0000000000000000000000000000000000000001"])
        .arg("--data-dir")
        .arg(directory.path().join("data"))
        .stdin(Stdio::null())
        .stdout(output.try_clone().expect("node log"))
        .stderr(output)
        .spawn()
        .expect("start leani archive serve");
    let mut node = Node { child, log };

    // The node asks the archive for its release before it serves, and waits
    // for an answer that never comes.
    archive
        .set_nonblocking(true)
        .expect("non-blocking listener");
    let deadline = Instant::now() + Duration::from_secs(30);
    let _unanswered = loop {
        if let Ok((request, _)) = archive.accept() {
            break request;
        }
        assert!(
            Instant::now() < deadline && node.child.try_wait().expect("node status").is_none(),
            "leani never asked for the archive's release:\n{}",
            node.log()
        );
        thread::sleep(Duration::from_millis(20));
    };

    let status = Command::new("kill")
        .args(["-TERM", &node.child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(status.success(), "kill -TERM failed");
    let status = node
        .wait_for_exit(Duration::from_secs(5))
        .unwrap_or_else(|| panic!("SIGTERM did not end the node:\n{}", node.log()));
    assert_eq!(status.code(), Some(143), "{status}\n{}", node.log());
}

#[test]
fn a_node_whose_data_directory_is_gone_says_so_and_exits() {
    // The store's files stay open when the disk under them is detached, so
    // the node would answer as ready until a bus error ends it.
    let directory = tempfile::tempdir().expect("temporary directory");
    let (mut node, _, _) = start_node(directory.path(), "");

    fs::rename(
        directory.path().join("data"),
        directory.path().join("detached"),
    )
    .expect("move the data directory away");

    let status = node
        .wait_for_exit(Duration::from_secs(20))
        .unwrap_or_else(|| panic!("the node kept running:\n{}", node.log()));
    assert!(!status.success(), "{status}\n{}", node.log());
    assert!(
        node.log().contains("the data directory is gone"),
        "{}",
        node.log()
    );
}

/// One request to the node's API: its status and body.
fn request(api: u16, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", api)).expect("connect to the node");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{api}\r\nContent-Type: application/json\r\nx-leani-request: 1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("send the request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("read the response");
    let status = response[9..12].parse().expect("status code");
    let body = response
        .split_once("\r\n\r\n")
        .map_or("", |(_, body)| body)
        .to_owned();
    (status, body)
}

fn instances(api: u16) -> Vec<String> {
    let (status, body) = request(api, "GET", "/v1/processors", "");
    assert_eq!(status, 200, "{body}");
    let listed: serde_json::Value = serde_json::from_str(&body).expect("processors");
    listed["data"]
        .as_array()
        .expect("processors")
        .iter()
        .map(|processor| processor["instance"].as_str().expect("instance").to_owned())
        .collect()
}

fn restart(mut node: Node, directory: &Path, api_settings: &str) -> (Node, u16) {
    node.interrupt();
    node.wait_for_exit(Duration::from_secs(30))
        .unwrap_or_else(|| panic!("the node did not exit:\n{}", node.log()));
    let (node, api, _) = start_node(directory, api_settings);
    (node, api)
}

#[test]
fn processors_added_through_the_api_stay_until_removed() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let switch = "allow_processor_changes = true";
    let (node, api, _) = start_node(directory.path(), switch);
    let (status, body) = request(
        api,
        "POST",
        "/admin/v1/processors",
        r#"{"processor":{"instance":"gas","start_block":0},"template":"block-gas"}"#,
    );
    assert_eq!(status, 201, "{body}\n{}", node.log());
    assert!(instances(api).contains(&"gas".to_owned()));
    let kept = fs::read_to_string(directory.path().join("data/processors.toml")).expect("kept");
    assert!(kept.contains("instance = \"gas\""), "{kept}");

    let (node, api) = restart(node, directory.path(), switch);
    assert!(instances(api).contains(&"gas".to_owned()), "{}", node.log());
    let (status, body) = request(api, "DELETE", "/admin/v1/processors/gas", "");
    assert_eq!(status, 200, "{body}");
    assert!(!instances(api).contains(&"gas".to_owned()));

    let (node, api) = restart(node, directory.path(), switch);
    assert_eq!(instances(api), ["shutdown-blocks"], "{}", node.log());
}
