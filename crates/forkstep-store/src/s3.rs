use std::sync::Arc;

use forkstep_core::{
    blob_key, event_key, head_key, FormatMetadata, ForkstepError, Result, RunHead,
};
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{Error as ObjError, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use url::Url;

use crate::TapeStore;

/// Object-store backed `TapeStore` for S3 and Cloudflare R2 using `If-Match` CAS leasing.
#[derive(Clone)]
pub struct S3Store {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl S3Store {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: impl Into<String>) -> Self {
        let raw = prefix.into();
        let trimmed = raw.trim_matches('/').to_string();
        Self {
            store,
            prefix: trimmed,
        }
    }

    /// Construct an S3/R2 store from an `s3://bucket/prefix` URI using standard AWS env credentials.
    pub fn from_uri(uri: &str) -> Result<Self> {
        let parsed = Url::parse(uri)
            .map_err(|e| ForkstepError::InvalidArgument(format!("invalid s3 uri `{uri}`: {e}")))?;
        if parsed.scheme() != "s3" {
            return Err(ForkstepError::InvalidArgument(format!(
                "expected s3:// scheme in `{uri}`"
            )));
        }
        let bucket = parsed
            .host_str()
            .ok_or_else(|| ForkstepError::InvalidArgument(format!("missing bucket in `{uri}`")))?;
        let builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
        let store = builder
            .build()
            .map_err(|e| ForkstepError::Storage(format!("s3 builder error: {e}")))?;
        Ok(Self::new(Arc::new(store), parsed.path()))
    }

    fn key(&self, rel: &str) -> ObjPath {
        if self.prefix.is_empty() {
            ObjPath::from(rel)
        } else {
            ObjPath::from(format!("{}/{rel}", self.prefix))
        }
    }

    /// Write `format.json` metadata if not yet present.
    pub async fn ensure_format_metadata(&self) -> Result<()> {
        let path = self.key("format.json");
        let meta = serde_json::to_vec_pretty(&FormatMetadata::default())
            .map_err(|e| ForkstepError::Storage(e.to_string()))?;
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(meta),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) | Err(ObjError::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(ForkstepError::Storage(format!("s3 format.json error: {e}"))),
        }
    }
}

#[async_trait::async_trait]
impl TapeStore for S3Store {
    async fn get_head(&self, run_id: &str) -> Result<Option<(RunHead, String)>> {
        let path = self.key(&head_key(run_id));
        match self.store.get(&path).await {
            Ok(result) => {
                let etag = result
                    .meta
                    .e_tag
                    .clone()
                    .unwrap_or_else(|| result.meta.last_modified.timestamp_nanos_opt().unwrap_or(0).to_string());
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|e| ForkstepError::Storage(format!("s3 read head error: {e}")))?;
                let head: RunHead = serde_json::from_slice(&bytes).map_err(|e| {
                    ForkstepError::CorruptTape(format!("invalid head.json for `{run_id}`: {e}"))
                })?;
                Ok(Some((head, etag)))
            }
            Err(ObjError::NotFound { .. }) => Ok(None),
            Err(e) => Err(ForkstepError::Storage(format!("s3 get_head error: {e}"))),
        }
    }

    async fn put_head_cas(&self, head: &RunHead, expected_etag: Option<&str>) -> Result<String> {
        let path = self.key(&head_key(&head.run_id));
        let json = serde_json::to_vec_pretty(head)
            .map_err(|e| ForkstepError::InvalidArgument(e.to_string()))?;
        let mode = match expected_etag {
            None => PutMode::Create,
            Some(etag) => PutMode::Update(UpdateVersion {
                e_tag: Some(etag.to_string()),
                version: None,
            }),
        };
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(json),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(res) => Ok(res.e_tag.unwrap_or_else(|| head.updated_at_ms.to_string())),
            Err(ObjError::AlreadyExists { .. }) | Err(ObjError::Precondition { .. }) => {
                Err(ForkstepError::LeaseHeld {
                    run_id: head.run_id.clone(),
                    owner: "cas-conflict".into(),
                })
            }
            Err(e) => Err(ForkstepError::Storage(format!("s3 put_head_cas error: {e}"))),
        }
    }

    async fn append_event(&self, run_id: &str, seq: u64, raw_evt_bytes: Vec<u8>) -> Result<()> {
        let path = self.key(&event_key(run_id, seq));
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(raw_evt_bytes.clone()),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(ObjError::AlreadyExists { .. }) => {
                let existing = self
                    .store
                    .get(&path)
                    .await
                    .map_err(|e| ForkstepError::Storage(e.to_string()))?
                    .bytes()
                    .await
                    .map_err(|e| ForkstepError::Storage(e.to_string()))?;
                if existing.as_ref() == raw_evt_bytes.as_slice() {
                    Ok(())
                } else {
                    Err(ForkstepError::CorruptTape(format!(
                        "immutable event conflict for run `{run_id}` seq {seq}"
                    )))
                }
            }
            Err(e) => Err(ForkstepError::Storage(format!("s3 append_event error: {e}"))),
        }
    }

    async fn load_events(&self, run_id: &str, max_seq: Option<u64>) -> Result<Vec<Vec<u8>>> {
        let prefix = self.key(&format!("runs/{run_id}/tape"));
        let metas = self
            .store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| ForkstepError::Storage(format!("s3 list events error: {e}")))?;

        let mut indexed: Vec<(u64, ObjPath)> = Vec::new();
        for meta in metas {
            let loc = meta.location.clone();
            if let Some(filename) = loc.filename() {
                if let Some(hex_seq) = filename.strip_suffix(".evt") {
                    if let Ok(seq) = u64::from_str_radix(hex_seq, 16) {
                        if max_seq.map(|m| seq <= m).unwrap_or(true) {
                            indexed.push((seq, loc));
                        }
                    }
                }
            }
        }
        indexed.sort_by_key(|(seq, _)| *seq);

        let mut out = Vec::with_capacity(indexed.len());
        for (_, path) in indexed {
            let bytes = self
                .store
                .get(&path)
                .await
                .map_err(|e| ForkstepError::Storage(format!("s3 read event error: {e}")))?
                .bytes()
                .await
                .map_err(|e| ForkstepError::Storage(format!("s3 read event bytes error: {e}")))?;
            out.push(bytes.to_vec());
        }
        Ok(out)
    }

    async fn put_blob(&self, hash: &str, _raw_len: u64, data_zstd: Vec<u8>) -> Result<()> {
        let path = self.key(&blob_key(hash));
        match self
            .store
            .put_opts(
                &path,
                PutPayload::from(data_zstd),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) | Err(ObjError::AlreadyExists { .. }) => Ok(()),
            Err(e) => Err(ForkstepError::Storage(format!("s3 put_blob error: {e}"))),
        }
    }

    async fn get_blob(&self, hash: &str) -> Result<Option<Vec<u8>>> {
        let path = self.key(&blob_key(hash));
        match self.store.get(&path).await {
            Ok(res) => {
                let bytes = res
                    .bytes()
                    .await
                    .map_err(|e| ForkstepError::Storage(format!("s3 read blob error: {e}")))?;
                Ok(Some(bytes.to_vec()))
            }
            Err(ObjError::NotFound { .. }) => Ok(None),
            Err(e) => Err(ForkstepError::Storage(format!("s3 get_blob error: {e}"))),
        }
    }

    async fn list_runs(&self) -> Result<Vec<String>> {
        let prefix = self.key("runs");
        let metas = self
            .store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| ForkstepError::Storage(format!("s3 list_runs error: {e}")))?;

        let mut runs = std::collections::BTreeSet::new();
        for meta in metas {
            let s = meta.location.as_ref();
            let rel = if self.prefix.is_empty() {
                s
            } else {
                s.strip_prefix(&format!("{}/", self.prefix)).unwrap_or(s)
            };
            if let Some(rest) = rel.strip_prefix("runs/") {
                if let Some((run_id, tail)) = rest.split_once('/') {
                    if tail == "head.json" {
                        runs.insert(run_id.to_string());
                    }
                }
            }
        }
        Ok(runs.into_iter().collect())
    }

    async fn put_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let ts = wake_at_ms.max(0) as u64;
        let path = self.key(&format!("wakes/{ts:016x}/{run_id}"));
        self.store
            .put(&path, PutPayload::from(Vec::new()))
            .await
            .map_err(|e| ForkstepError::Storage(format!("s3 put_wake_entry error: {e}")))?;
        Ok(())
    }

    async fn delete_wake_entry(&self, wake_at_ms: i64, run_id: &str) -> Result<()> {
        let ts = wake_at_ms.max(0) as u64;
        let path = self.key(&format!("wakes/{ts:016x}/{run_id}"));
        match self.store.delete(&path).await {
            Ok(()) | Err(ObjError::NotFound { .. }) => Ok(()),
            Err(e) => Err(ForkstepError::Storage(format!("s3 delete_wake_entry error: {e}"))),
        }
    }

    async fn list_due_runs(&self, now_ms: i64, limit: usize) -> Result<Vec<String>> {
        let prefix = self.key("wakes");
        let metas = self
            .store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| ForkstepError::Storage(format!("s3 list_due_runs error: {e}")))?;

        let mut entries: Vec<(i64, String)> = Vec::new();
        for meta in metas {
            let s = meta.location.as_ref();
            let rel = if self.prefix.is_empty() {
                s
            } else {
                s.strip_prefix(&format!("{}/", self.prefix)).unwrap_or(s)
            };
            if let Some(rest) = rel.strip_prefix("wakes/") {
                if let Some((hex_ts, run_id)) = rest.split_once('/') {
                    if let Ok(ts) = u64::from_str_radix(hex_ts, 16) {
                        let ts_i = ts as i64;
                        if ts_i <= now_ms {
                            entries.push((ts_i, run_id.to_string()));
                        }
                    }
                }
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for (_, rid) in entries {
            if out.len() >= limit {
                break;
            }
            if seen.insert(rid.clone()) {
                out.push(rid);
            }
        }
        Ok(out)
    }

    async fn delete_run(&self, run_id: &str) -> Result<()> {
        // Delete head + tape objects under runs/<run_id>/
        let run_prefix = self.key(&format!("runs/{run_id}"));
        let metas = self
            .store
            .list(Some(&run_prefix))
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| ForkstepError::Storage(format!("s3 delete_run list error: {e}")))?;
        for meta in metas {
            let _ = self.store.delete(&meta.location).await;
        }
        // Delete any wake entries referencing this run_id
        let wake_prefix = self.key("wakes");
        if let Ok(wmetas) = self.store.list(Some(&wake_prefix)).try_collect::<Vec<_>>().await {
            for meta in wmetas {
                if meta.location.filename() == Some(run_id) {
                    let _ = self.store.delete(&meta.location).await;
                }
            }
        }
        Ok(())
    }

    async fn list_blobs(&self) -> Result<Vec<String>> {
        let mut out: Vec<String> = self
            .list_blobs_with_timestamps()
            .await?
            .into_iter()
            .map(|(h, _)| h)
            .collect();
        out.sort();
        Ok(out)
    }

    async fn list_blobs_with_timestamps(&self) -> Result<Vec<(String, Option<i64>)>> {
        let prefix = self.key("blobs");
        let metas = self
            .store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| ForkstepError::Storage(format!("s3 list_blobs error: {e}")))?;
        let mut out = Vec::new();
        for meta in metas {
            if let Some(fname) = meta.location.filename() {
                if let Some(hash) = fname.strip_suffix(".blob") {
                    out.push((
                        hash.to_string(),
                        Some(meta.last_modified.timestamp_millis()),
                    ));
                }
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    async fn delete_blob(&self, hash: &str) -> Result<()> {
        let path = self.key(&blob_key(hash));
        match self.store.delete(&path).await {
            Ok(()) | Err(ObjError::NotFound { .. }) => Ok(()),
            Err(e) => Err(ForkstepError::Storage(format!("s3 delete_blob error: {e}"))),
        }
    }
}
