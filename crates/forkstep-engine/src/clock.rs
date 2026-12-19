use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use futures::future::BoxFuture;

/// WASM-portable clock abstraction enabling deterministic tests and serverless execution.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> i64;
    fn sleep_ms(&self, ms: u64) -> BoxFuture<'_, ()>;
}

/// Real wall clock for native targets.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Default, Clone)]
pub struct SystemClock;

#[cfg(not(target_arch = "wasm32"))]
impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }

    fn sleep_ms(&self, ms: u64) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
            }
        })
    }
}

/// Lightweight clock for wasm32 builds (uses a monotonically incremented seed or injected time).
#[cfg(target_arch = "wasm32")]
#[derive(Debug, Default, Clone)]
pub struct SystemClock {
    base_ms: Arc<AtomicI64>,
}

#[cfg(target_arch = "wasm32")]
impl SystemClock {
    pub fn with_time_ms(now_ms: i64) -> Self {
        Self {
            base_ms: Arc::new(AtomicI64::new(now_ms)),
        }
    }
}

#[cfg(target_arch = "wasm32")]
impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        let v = self.base_ms.load(Ordering::Relaxed);
        if v == 0 {
            1_766_130_000_000
        } else {
            v
        }
    }

    fn sleep_ms(&self, _ms: u64) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Deterministic mock clock for engine unit tests and crash-injection tests.
#[derive(Debug, Clone)]
pub struct MockClock {
    now: Arc<AtomicI64>,
}

impl MockClock {
    pub fn new(initial_ms: i64) -> Self {
        Self {
            now: Arc::new(AtomicI64::new(initial_ms)),
        }
    }

    pub fn advance(&self, delta_ms: i64) {
        self.now.fetch_add(delta_ms, Ordering::SeqCst);
    }

    pub fn set(&self, ms: i64) {
        self.now.store(ms, Ordering::SeqCst);
    }
}

impl Clock for MockClock {
    fn now_ms(&self) -> i64 {
        self.now.load(Ordering::SeqCst)
    }

    fn sleep_ms(&self, ms: u64) -> BoxFuture<'_, ()> {
        self.now.fetch_add(ms as i64, Ordering::SeqCst);
        Box::pin(async {})
    }
}

static ID_COUNTER: AtomicU64 = AtomicU64::new(1);

pub(crate) fn generate_id_suffix() -> String {
    let n = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    #[cfg(not(target_arch = "wasm32"))]
    {
        let u = uuid::Uuid::now_v7();
        format!("{}-{n}", &u.simple().to_string()[..8])
    }
    #[cfg(target_arch = "wasm32")]
    {
        format!("wasm-{n}")
    }
}

/// Generate a UUIDv7-formatted string deterministically seeded by timestamp and sequence.
pub fn generate_uuidv7(timestamp_ms: i64, seed_seq: u64) -> String {
    let ts = (timestamp_ms.max(0) as u64) & ((1u64 << 48) - 1);
    let mut b = [0u8; 16];
    b[0] = (ts >> 40) as u8;
    b[1] = (ts >> 32) as u8;
    b[2] = (ts >> 24) as u8;
    b[3] = (ts >> 16) as u8;
    b[4] = (ts >> 8) as u8;
    b[5] = ts as u8;

    let mix = seed_seq.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (timestamp_ms as u64);
    let tail = mix.to_be_bytes();
    b[6] = 0x70 | (tail[0] & 0x0F); // version 7
    b[7] = tail[1];
    b[8] = 0x80 | (tail[2] & 0x3F); // RFC 4122 variant
    b[9] = tail[3];
    b[10] = tail[4];
    b[11] = tail[5];
    b[12] = tail[6];
    b[13] = tail[7];
    let c = ID_COUNTER.fetch_add(1, Ordering::Relaxed).to_be_bytes();
    b[14] = c[6];
    b[15] = c[7];

    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]
    )
}
