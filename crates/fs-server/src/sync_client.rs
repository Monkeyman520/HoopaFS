use bytes::Bytes;
use fs_core::{
    BlobId, BranchId, CommitId, CommitTreeExport, FsError, FsResult, InodeId,
};
use fs_sync::{
    ApplyFastCdcDeltaRequest, ApplyRsyncDeltaRequest, FastCdcChunk, FastCdcConfig,
    PublishSyncRequest, RsyncBlockSignature, RsyncDeltaConfig, StageBlobRequest,
    StageCommitRequest, SyncNegotiationRequest, SyncNegotiationResponse, SyncPublishResponse,
    SyncTransport,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// HTTP/1.1 client implementing [`fs_sync::SyncTransport`] against a remote `fs-server`
/// daemon (`/v1/sync/*`) using `CapabilityToken` or Admin Bearer auth (`SYN-003`–`SYN-008`).
#[derive(Debug, Clone)]
pub struct HttpSyncTransport {
    base_url: String,
    bearer_token: String,
    timeout: Duration,
}

impl HttpSyncTransport {
    pub fn new(base_url: impl Into<String>, bearer_token: impl Into<String>) -> FsResult<Self> {
        let base = base_url.into().trim_end_matches('/').to_string();
        if !base.starts_with("http://") {
            return Err(FsError::InvalidArgument(format!(
                "HttpSyncTransport expects http://host:port URL, got {:?}",
                base
            )));
        }
        Ok(Self {
            base_url: base,
            bearer_token: bearer_token.into(),
            timeout: Duration::from_secs(30),
        })
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn host_port(&self) -> FsResult<&str> {
        self.base_url
            .strip_prefix("http://")
            .ok_or_else(|| FsError::InvalidArgument("missing http:// prefix".into()))
    }

    fn send_request(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        content_type: Option<&str>,
    ) -> FsResult<(u16, Vec<u8>)> {
        let hp = self.host_port()?;
        let mut stream = TcpStream::connect(hp)
            .map_err(|e| FsError::Io(format!("http sync connect {}: {}", hp, e)))?;
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));

        let payload = body.unwrap_or(&[]);
        let mut req_head = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nConnection: close\r\nContent-Length: {}\r\n",
            method, path, hp, self.bearer_token, payload.len()
        );
        if let Some(ct) = content_type {
            req_head.push_str(&format!("Content-Type: {}\r\n", ct));
        }
        req_head.push_str("\r\n");

        stream
            .write_all(req_head.as_bytes())
            .map_err(|e| FsError::Io(e.to_string()))?;
        if !payload.is_empty() {
            stream
                .write_all(payload)
                .map_err(|e| FsError::Io(e.to_string()))?;
        }
        stream.flush().map_err(|e| FsError::Io(e.to_string()))?;

        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .map_err(|e| FsError::Io(e.to_string()))?;

        let sep = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| FsError::Io("malformed HTTP response from sync server".into()))?;
        let head_str = String::from_utf8_lossy(&raw[..sep]);
        let mut lines = head_str.split("\r\n");
        let status_line = lines.next().unwrap_or("");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| FsError::Io(format!("invalid HTTP status line: {:?}", status_line)))?;

        let mut is_chunked = false;
        for h in lines {
            if let Some((k, v)) = h.split_once(':') {
                if k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
                {
                    is_chunked = true;
                }
            }
        }
        let body_slice = &raw[sep + 4..];
        let decoded = if is_chunked {
            decode_chunked_body(body_slice)?
        } else {
            body_slice.to_vec()
        };
        Ok((status, decoded))
    }

    fn post_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        path: &str,
        req: &Req,
    ) -> FsResult<Resp> {
        let bytes = serde_json::to_vec(req).map_err(|e| FsError::Io(e.to_string()))?;
        let (status, resp_bytes) =
            self.send_request("POST", path, Some(&bytes), Some("application/json"))?;
        Self::handle_json_resp(status, &resp_bytes)
    }

    fn get_json<Resp: DeserializeOwned>(&self, path: &str) -> FsResult<Resp> {
        let (status, resp_bytes) = self.send_request("GET", path, None, None)?;
        Self::handle_json_resp(status, &resp_bytes)
    }

    fn handle_json_resp<Resp: DeserializeOwned>(status: u16, resp_bytes: &[u8]) -> FsResult<Resp> {
        if (200..300).contains(&status) {
            return serde_json::from_slice(resp_bytes)
                .map_err(|e| FsError::Io(format!("decode sync HTTP response: {}", e)));
        }
        Err(map_http_error(status, resp_bytes))
    }
}

fn decode_chunked_body(mut src: &[u8]) -> FsResult<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let pos = src
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| FsError::Io("malformed chunked HTTP encoding".into()))?;
        let size_hex = String::from_utf8_lossy(&src[..pos]);
        let size_str = size_hex.split(';').next().unwrap_or("").trim();
        let len = usize::from_str_radix(size_str, 16)
            .map_err(|_| FsError::Io(format!("invalid HTTP chunk size {:?}", size_str)))?;
        src = &src[pos + 2..];
        if len == 0 {
            break;
        }
        if src.len() < len + 2 {
            return Err(FsError::Io("truncated chunked HTTP body".into()));
        }
        out.extend_from_slice(&src[..len]);
        src = &src[len + 2..];
    }
    Ok(out)
}

fn map_http_error(status: u16, body: &[u8]) -> FsError {
    let parsed: Option<Value> = serde_json::from_slice(body).ok();
    let code = parsed
        .as_ref()
        .and_then(|v| v.get("code"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let msg = parsed
        .as_ref()
        .and_then(|v| v.get("error"))
        .and_then(|v| v.as_str())
        .map(ToString::to_string)
        .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned());

    match (status, code) {
        (404, _) | (_, "ENOENT") => FsError::NotFound,
        (410, "ESTALE") => FsError::StaleEpoch,
        (410, "ERESYNC") => FsError::ResyncRequired,
        (409, "ECONFLICT") if msg.contains("diverged") => FsError::SyncDiverged(msg),
        (409, _) => FsError::Conflict(msg),
        (401, _) | (403, _) => FsError::PermissionDenied(msg),
        (501, _) => FsError::CapabilityUnsupported(msg),
        (507, _) => FsError::NoSpace,
        _ if msg.contains("mismatch") || msg.contains("corrupt") => {
            FsError::CorruptionDetected(msg)
        }
        _ => FsError::Io(format!("http status {}: {}", status, msg)),
    }
}

impl SyncTransport for HttpSyncTransport {
    fn target_negotiate(&self, req: SyncNegotiationRequest) -> FsResult<SyncNegotiationResponse> {
        self.post_json("/v1/sync/negotiate", &req)
    }

    fn target_check_blobs(&self, content_hashes: &[[u8; 32]]) -> FsResult<Vec<Option<BlobId>>> {
        #[derive(serde::Deserialize)]
        struct CheckResp {
            blobs: Vec<Option<BlobId>>,
        }
        let resp: CheckResp = self.post_json(
            "/v1/sync/blobs/check",
            &json!({ "content_hashes": content_hashes }),
        )?;
        Ok(resp.blobs)
    }

    fn target_stage_blob(&self, req: StageBlobRequest) -> FsResult<BlobId> {
        #[derive(serde::Deserialize)]
        struct BlobResp {
            blob_id: u64,
        }
        let resp: BlobResp = self.post_json("/v1/sync/blobs/stage", &req)?;
        Ok(BlobId(resp.blob_id))
    }

    fn target_fetch_commit_tree(&self, commit: CommitId) -> FsResult<CommitTreeExport> {
        self.get_json(&format!("/v1/sync/commits/{}", commit.0))
    }

    fn target_fastcdc_chunks(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &FastCdcConfig,
    ) -> FsResult<Vec<FastCdcChunk>> {
        self.post_json(
            "/v1/sync/delta/fastcdc/chunks",
            &json!({
                "commit_id": commit.0,
                "inode_id": inode_id.0,
                "config": config,
            }),
        )
    }

    fn target_apply_fastcdc_delta(&self, req: ApplyFastCdcDeltaRequest) -> FsResult<BlobId> {
        #[derive(serde::Deserialize)]
        struct BlobResp {
            blob_id: u64,
        }
        let resp: BlobResp = self.post_json("/v1/sync/delta/fastcdc/apply", &req)?;
        Ok(BlobId(resp.blob_id))
    }

    fn target_rsync_signatures(
        &self,
        commit: CommitId,
        inode_id: InodeId,
        config: &RsyncDeltaConfig,
    ) -> FsResult<Vec<RsyncBlockSignature>> {
        self.post_json(
            "/v1/sync/delta/rsync/signatures",
            &json!({
                "commit_id": commit.0,
                "inode_id": inode_id.0,
                "config": config,
            }),
        )
    }

    fn target_apply_rsync_delta(&self, req: ApplyRsyncDeltaRequest) -> FsResult<BlobId> {
        #[derive(serde::Deserialize)]
        struct BlobResp {
            blob_id: u64,
        }
        let resp: BlobResp = self.post_json("/v1/sync/delta/rsync/apply", &req)?;
        Ok(BlobId(resp.blob_id))
    }

    fn target_stage_commit(&self, req: StageCommitRequest) -> FsResult<CommitId> {
        #[derive(serde::Deserialize)]
        struct CommitResp {
            commit_id: u64,
        }
        let resp: CommitResp = self.post_json("/v1/sync/commits/stage", &req)?;
        Ok(CommitId(resp.commit_id))
    }

    fn target_publish(&self, req: PublishSyncRequest) -> FsResult<SyncPublishResponse> {
        self.post_json("/v1/sync/publish", &req)
    }

    fn target_retire_staged_blobs(&self, blob_ids: &[BlobId]) -> FsResult<()> {
        let _: Value = self.post_json("/v1/sync/blobs/retire", &json!({ "blob_ids": blob_ids }))?;
        Ok(())
    }

    fn fetch_branch_meta(&self, branch: BranchId) -> FsResult<fs_core::BranchMeta> {
        self.get_json(&format!("/v1/sync/branches/{}", branch.0))
    }

    fn fetch_blob(&self, blob_id: BlobId) -> FsResult<Bytes> {
        let (status, bytes) =
            self.send_request("GET", &format!("/v1/sync/blobs/{}", blob_id.0), None, None)?;
        if (200..300).contains(&status) {
            Ok(Bytes::from(bytes))
        } else {
            Err(map_http_error(status, &bytes))
        }
    }
}
