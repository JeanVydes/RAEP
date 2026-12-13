//! Exercise independent executables; no test runtime replaces a public port.
#![cfg(test)]
use std::{
    io::{BufRead, BufReader, Read},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

// Reap either child if startup, a check, or a deadline fails.
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn run(binding: &str) {
    let token = raep_types::SubjectId::generate();
    let mut server = Process(
        Command::new(env!("CARGO_BIN_EXE_agent"))
            .env("RAEP_DEMO_TOKEN", token.as_str())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let ready = server.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut url = String::new();
        let value = BufReader::new(ready.take(256))
            .read_line(&mut url)
            .map(|_| url);
        let _ = tx.send(value);
    });
    let url = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("listener startup deadline")
        .unwrap();
    reader.join().unwrap();
    assert!(url.starts_with("http://127.0.0.1:"));
    let mut client = Process(
        Command::new(env!("CARGO_BIN_EXE_client"))
            .args([url.trim(), binding])
            .env("RAEP_DEMO_TOKEN", token.as_str())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let output = client.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut text = String::new();
        let value = output.take(16384).read_to_string(&mut text).map(|_| text);
        let _ = tx.send(value);
    });
    let text = rx
        .recv_timeout(Duration::from_secs(65))
        .expect("walkthrough deadline")
        .unwrap();
    reader.join().unwrap();
    assert!(
        text.ends_with("Walkthrough complete.\n"),
        "{binding}: {text}"
    );
    assert!(client.0.wait().unwrap().success(), "{binding}: {text}");
    assert!(server.0.try_wait().unwrap().is_none());
}
#[test]
fn independent_websocket_client() {
    run("ws");
}

#[test]
fn independent_http_sse_client() {
    run("sse");
}
