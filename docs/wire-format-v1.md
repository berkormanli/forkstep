# Forkstep Wire Format Specification (v1)

**Status:** Draft v1.0  
**Scope:** Canonical storage layout for execution tapes, step event records, large payload blobs, fork ancestry DAGs, and atomic run locks across local SQLite and S3/R2.

---

## 1. Core Invariants

1. **Append-Only Step History:** Completed step events are immutable. Re-running or forking never mutates historical step outputs.
2. **Copy-on-Write Forking:** Forking `run-B` from `run-A` at sequence `seq = 5` does **not** copy steps `0..=5`. `run-B`'s header simply points to `parent_run_id: "run-A", fork_seq: 5`, forming a lightweight Git-like DAG.
3. **Large Payload Offloading:** Step inputs/outputs larger than `inline_threshold` (default **16 KiB**, e.g., huge LLM contexts or PDFs) are automatically stored as content-addressed BLAKE3 blobs (`blobs/<h[0..2]>/<h>.blob`), keeping the event tape tiny and fast to load.
4. **Single Active Executor Fencing:** Each `run_id` holds a lease (`If-Match` ETag on S3/R2 or row lock in SQLite) so two workers cannot execute the same `run_id` simultaneously.

---

## 2. S3 / R2 Bucket Key Layout

```text
<prefix>
├── format.json                                  # Spec version & compression settings
├── blobs/
│   └── <h[0..2]>/<blake3_64>.blob               # Zstd-compressed large step payloads
└── runs/
    └── <run_id>/
        ├── head.json                            # CAS-guarded run metadata, status, lease & fork pointer
        └── tape/
            └── <seq_8hex>.evt                   # Immutable step event chunk (1 or batched events)
```

### `runs/<run_id>/head.json`

```json
{
  "spec_version": 1,
  "run_id": "research-agent-42-v2",
  "status": "running",
  "parent": {
    "run_id": "research-agent-42",
    "fork_seq": 2
  },
  "latest_seq": 4,
  "lease": {
    "owner_id": "worker-us-east-9f2a",
    "expires_at_ms": 1766130060000
  },
  "created_at_ms": 1766130000000,
  "updated_at_ms": 1766130012400
}
```

---

## 3. Step Event Record Schema (`.evt`)

Binary envelope: Magic `"FSK1"` (4B) + Flags (1B, `bit0 = zstd`) + RawLen (4B LE) + CRC-32C (4B LE) + CBOR payload.

### CBOR / JSON-Equivalent Event Schema

```json
{
  "seq": 3,
  "step_key": "summarize#0",
  "kind": "step_completed",
  "attempt": 1,
  "started_at_ms": 1766130005100,
  "finished_at_ms": 1766130008900,
  "input_hash": "a94f...c812",
  "payload": {
    "encoding": "inline_cbor",
    "bytes": "<raw bytes>"
  },
  "metrics": {
    "duration_ms": 3800,
    "custom": { "tokens_in": 1420, "tokens_out": 310 }
  }
}
```

#### Event Kinds (`kind`)
| Kind | Meaning |
| :--- | :--- |
| `step_started` | Optional marker written before side-effect execution (for at-most-once / idempotency tracking). |
| `step_completed` | Step succeeded; `payload` contains serialized return value (inline or `blob_ref`). |
| `step_failed` | Step threw a retryable or terminal error (`error_code`, `message`, `retryable`). |
| `sleep_scheduled` | Durable timer (`wake_at_ms`); replay skips immediately if `now >= wake_at_ms`. |
| `signal_received` | External human-in-the-loop approval or webhook payload injected into the run. |
| `rng_seed` / `clock_read` | Recorded deterministic random seed or timestamp from `ctx.now()` / `ctx.uuid()`. |
| `run_completed` / `run_failed` | Terminal workflow outcome. |

---

## 4. Local SQLite Storage Schema (Embedded Mode)

When running locally (without S3/R2), Forkstep uses the exact same logical model in a single SQLite file (and can optionally sync/export any run to S3/R2):

```sql
CREATE TABLE _fs_runs (
  run_id        TEXT PRIMARY KEY,
  parent_run_id TEXT,
  fork_seq      INTEGER,
  status        TEXT NOT NULL,
  latest_seq    INTEGER NOT NULL DEFAULT 0,
  lease_owner   TEXT,
  lease_expires INTEGER,
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL
);

CREATE TABLE _fs_events (
  run_id        TEXT NOT NULL,
  seq           INTEGER NOT NULL,
  step_key      TEXT NOT NULL,
  kind          TEXT NOT NULL,
  payload_ref   TEXT,          -- NULL if inline, else BLAKE3 blob hash
  payload_raw   BLOB,          -- inline CBOR if <= 16 KiB
  meta_json     TEXT,
  created_at    INTEGER NOT NULL,
  PRIMARY KEY (run_id, seq)
);

CREATE TABLE _fs_blobs (
  hash          TEXT PRIMARY KEY,
  raw_len       INTEGER NOT NULL,
  data_zstd     BLOB NOT NULL
);
```
