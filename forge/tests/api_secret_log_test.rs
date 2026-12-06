//! The secret is returned once and never again: not in any body, error or
//! log line. In its own test binary because it installs a thread-local
//! tracing subscriber: with other tests running in parallel threads of the
//! same process, `tracing`'s per-callsite interest cache can race with that
//! subscriber and drop some events, making the log assertions flaky.

mod api_support;
mod common;
mod webhook_support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use api_support::*;
use axum::http::{Method, StatusCode};
use forge::DeliveryStatus;
use serde_json::json;
use webhook_support::{Receiver, Reply as Hook, eventually};

const SECRET: &str = "whsec-api-test-0123456789";
const OTHER_SECRET: &str = "whsec-rotated-9876543210";
const HOOK_URL: &str = "https://hooks.example.com/forge";

/// Log output written into memory.

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn the_secret_is_returned_once_and_never_again_in_any_body_error_or_log() {
    // Single-threaded: every handler and the dispatcher log through this.
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let api = Api::new();
    // The receiver quotes the secret back, so it would reach `last_error`.
    let receiver = Receiver::start(|_| Hook::WithBody(500, format!("bad signature for {SECRET}"))).await;

    let created = api.post("/alerts", &alert_body("whales", &receiver.url("/hook?token=abc"), Some(SECRET))).await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.json()["secret"], json!(SECRET), "returned exactly once, here");
    let id = created.json()["id"].as_str().unwrap().to_owned();
    let failed = api.enqueue(&id, 1, false);
    eventually("the send to fail", || api.delivery(&failed).status == DeliveryStatus::Failed).await;

    let mut replies = Vec::new();
    for uri in ["/alerts".to_owned(), format!("/alerts/{id}"), format!("/alerts/{id}/deliveries"), "/health".to_owned()] {
        replies.push(api.get(&uri).await);
    }
    replies.push(api.post_empty(&format!("/deliveries/{failed}/replay")).await);
    replies.push(api.patch(&format!("/alerts/{id}"), &json!({ "name": "renamed" })).await);
    replies.push(api.patch(&format!("/alerts/{id}"), &json!({ "secret": OTHER_SECRET })).await);
    for reply in &replies {
        assert!(reply.status.is_success(), "{}", reply.text());
    }

    // Errors that see a submitted secret must not quote it, whatever its type.
    let numeric = "12345678901234567890";
    let bad_bodies = [
        format!(r#"{{"name":"n","sql":"{ALERT_SQL}","webhook_url":"{HOOK_URL}","secret":{numeric}}}"#),
        format!(r#"{{"name":"n","sql":"{ALERT_SQL}","webhook_url":"{HOOK_URL}","secret":["{SECRET}"]}}"#),
        format!(r#"{{"name":"n","sql":"{ALERT_SQL}","webhook_url":"{HOOK_URL}","secret":"{SECRET}","typo":1}}"#),
        format!(r#"{{"name":"n","sql":"{ALERT_SQL}","webhook_url":"ftp://x","secret":"{SECRET}"}}"#),
        format!(r#"{{"name":"n","sql":"{ALERT_SQL}","webhook_url":"{HOOK_URL}","secret":"{SECRET}\n"}}"#),
        format!(r#"{{"name":"n","sql":"{ALERT_SQL}","webhook_url":"{HOOK_URL}","secret":" {SECRET}"}}"#),
    ];
    for body in &bad_bodies {
        let reply = api.raw(Method::POST, "/alerts", Some("application/json"), body.clone()).await;
        reply.error();
        replies.push(reply);
    }
    for body in [format!(r#"{{"secret":{numeric}}}"#), format!(r#"{{"secret":"{SECRET}","wat":true}}"#), r#"{"secret":"tiny-secret"}"#.to_owned()] {
        let reply = api.raw(Method::PATCH, &format!("/alerts/{id}"), Some("application/json"), body).await;
        reply.error();
        replies.push(reply);
    }

    for reply in &replies {
        let text = reply.text();
        for secret in [SECRET, OTHER_SECRET, numeric, "tiny-secret"] {
            assert!(!text.contains(secret), "{secret} leaked ({}): {text}", reply.status);
        }
    }
    let history = api.get(&format!("/alerts/{id}/deliveries")).await.json();
    assert!(history["deliveries"][0]["last_error"].as_str().unwrap().contains("<redacted>"), "{history}");

    drop(_guard);
    let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("alert created"), "the capture works: {logs}");
    for secret in [SECRET, OTHER_SECRET, numeric, "tiny-secret"] {
        assert!(!logs.contains(secret), "{secret} reached the logs");
    }
}
