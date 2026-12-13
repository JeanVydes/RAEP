//! Exercise independent executables; no test runtime replaces a public port.
#![cfg(test)]
use std::{
    io::{BufRead, BufReader, Read, Write},
    process::{Child, ChildStdin, Command, Stdio},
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

enum Decisions {
    Scripted,
    Prompted,
}

// Do not pre-fill stdin: the two decisions must follow their own prompts.
fn transcript(output: impl Read, mut input: Option<ChildStdin>) -> std::io::Result<String> {
    let mut choices = ["approve", "cancel"].into_iter();
    let mut text = String::new();
    for line in BufReader::new(output.take(16_384)).lines() {
        let line = line?;
        if line.starts_with("Convert café to uppercase?") {
            let choice = choices.next().expect("unexpected extra decision");
            assert!(line.ends_with(&format!("Type {choice} for this walkthrough.")));
            writeln!(input.as_mut().expect("interactive stdin"), "{choice}")?;
        }
        text.push_str(&line);
        text.push('\n');
    }
    if input.is_some() {
        assert_eq!(choices.next(), None, "missing decision prompt");
    }
    Ok(text)
}

fn run(binding: &str, decisions: Decisions) {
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
    let mut command = Command::new(env!("CARGO_BIN_EXE_client"));
    command
        .args([url.trim(), binding])
        .env("RAEP_DEMO_TOKEN", token.as_str())
        .stdout(Stdio::piped());
    match decisions {
        Decisions::Scripted => command
            .env_remove("RAEP_DEMO_INTERACTIVE")
            .stdin(Stdio::null()),
        Decisions::Prompted => command
            .env("RAEP_DEMO_INTERACTIVE", "1")
            .stdin(Stdio::piped()),
    };
    let mut client = Process(command.spawn().unwrap());
    let output = client.0.stdout.take().unwrap();
    let input = client.0.stdin.take();
    let (tx, rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        let _ = tx.send(transcript(output, input));
    });
    let text = rx
        .recv_timeout(Duration::from_secs(65))
        .expect("walkthrough deadline")
        .unwrap();
    reader.join().unwrap();
    for expected in [
        "Validated a semantic action and invoked typed and dynamic operations.",
        "Approved edit: → CAFÉ",
        "Reconnected, replayed the cancellation and acknowledged it.",
    ] {
        assert_eq!(
            text.lines().filter(|line| *line == expected).count(),
            1,
            "{binding}: {text}"
        );
    }
    assert!(
        text.ends_with("Walkthrough complete.\n"),
        "{binding}: {text}"
    );
    assert!(client.0.wait().unwrap().success(), "{binding}: {text}");
    assert!(server.0.try_wait().unwrap().is_none());
}
#[test]
fn independent_websocket_client() {
    run("ws", Decisions::Scripted);
}

#[test]
fn independent_http_sse_client() {
    run("sse", Decisions::Scripted);
}

#[test]
fn interactive_websocket_client() {
    run("ws", Decisions::Prompted);
}

#[test]
fn interactive_http_sse_client() {
    run("sse", Decisions::Prompted);
}
