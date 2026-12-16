//! Log-only notifier (L1) — mirror of `go/internal/notify/log.go`.
//!
//! Records every publish and optionally echoes it to stdout (scenario
//! runs). Production swaps this for the real merchant webhook client; the
//! engine only ever sees `port::Notifier`, and publish failures are never
//! fatal — the outbox relay retries them next round (R11).

use std::sync::Mutex;

use async_trait::async_trait;

use crate::port::{Notifier, NotifierError};

pub struct LogNotifier {
    /// true → print each publish (scenario runs); false → record silently
    /// (tests). Go's `NewLogNotifier(nil)` maps to the silent variant.
    echo: bool,
    sent: Mutex<Vec<String>>,
}

impl LogNotifier {
    /// New notifier that prints publishes to stdout.
    pub fn new() -> Self {
        Self {
            echo: true,
            sent: Mutex::new(Vec::new()),
        }
    }

    /// New notifier that records without printing (tests).
    pub fn quiet() -> Self {
        Self {
            echo: false,
            sent: Mutex::new(Vec::new()),
        }
    }

    /// Order codes published so far (copy).
    pub fn sent(&self) -> Vec<String> {
        self.sent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[async_trait]
impl Notifier for LogNotifier {
    /// Record and (optionally) echo one notification. Go returns the
    /// `Fprintf` error; `println!` cannot fail here, so this is always Ok.
    async fn publish(&self, order_code: &str, payload: &[u8]) -> Result<(), NotifierError> {
        self.sent
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(order_code.to_string());
        if self.echo {
            println!(
                "[notify] order={order_code} payload={}",
                String::from_utf8_lossy(payload)
            );
        }
        Ok(())
    }
}