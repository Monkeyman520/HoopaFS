use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use fs_core::{FsError, FsResult};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

#[derive(Default)]
struct MockS3Inner {
    objects: BTreeMap<(String, String), Vec<u8>>,
}

#[derive(Clone)]
struct MockS3AppState {
    inner: Arc<Mutex<MockS3Inner>>,
    get_count: Arc<AtomicU64>,
    put_count: Arc<AtomicU64>,
    head_count: Arc<AtomicU64>,
    delete_count: Arc<AtomicU64>,
    bytes_downloaded: Arc<AtomicU64>,
    bytes_uploaded: Arc<AtomicU64>,
}

/// Offline in-process S3-compatible mock HTTP server (`ST-009`, `IMG-014`)
/// supporting `PUT`, `GET` (`Range: bytes=start-end` -> `206 Partial Content`), `HEAD`, `DELETE`,
/// and `ListObjectsV2`, plus request telemetry and byte-tamper helpers.
pub struct MockS3Server {
    addr: SocketAddr,
    state: MockS3AppState,
    shutdown_tx: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MockS3Server {
    pub fn start() -> FsResult<Self> {
        let state = MockS3AppState {
            inner: Arc::new(Mutex::new(MockS3Inner::default())),
            get_count: Arc::new(AtomicU64::new(0)),
            put_count: Arc::new(AtomicU64::new(0)),
            head_count: Arc::new(AtomicU64::new(0)),
            delete_count: Arc::new(AtomicU64::new(0)),
            bytes_downloaded: Arc::new(AtomicU64::new(0)),
            bytes_uploaded: Arc::new(AtomicU64::new(0)),
        };
        let app = Router::new()
            .route("/{bucket}", get(list_bucket))
            .route(
                "/{bucket}/{*key}",
                put(put_object)
                    .get(get_object)
                    .head(head_object)
                    .delete(delete_object),
            )
            .with_state(state.clone());

        let std_listener = std::net::TcpListener::bind("127.0.0.1:0")
            .map_err(|e| FsError::Io(format!("MockS3 bind failed: {}", e)))?;
        std_listener
            .set_nonblocking(true)
            .map_err(|e| FsError::Io(format!("MockS3 nonblocking failed: {}", e)))?;
        let addr = std_listener
            .local_addr()
            .map_err(|e| FsError::Io(format!("MockS3 local_addr failed: {}", e)))?;

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let thread = std::thread::Builder::new()
            .name("hoopafs-mock-s3".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("mock s3 tokio rt");
                rt.block_on(async move {
                    let listener = TcpListener::from_std(std_listener).expect("from_std");
                    let _ = axum::serve(listener, app)
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await;
                });
            })
            .map_err(|e| FsError::Io(format!("MockS3 thread spawn failed: {}", e)))?;

        Ok(Self {
            addr,
            state,
            shutdown_tx: Some(shutdown_tx),
            thread: Some(thread),
        })
    }

    pub fn endpoint_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn put_raw(&self, bucket: &str, key: &str, data: Vec<u8>) {
        self.state
            .inner
            .lock()
            .objects
            .insert((bucket.to_string(), key.trim_start_matches('/').to_string()), data);
    }

    pub fn get_raw(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        self.state
            .inner
            .lock()
            .objects
            .get(&(bucket.to_string(), key.trim_start_matches('/').to_string()))
            .cloned()
    }

    pub fn tamper_byte(&self, bucket: &str, key: &str, offset: usize) -> FsResult<()> {
        let mut g = self.state.inner.lock();
        let obj = g
            .objects
            .get_mut(&(bucket.to_string(), key.trim_start_matches('/').to_string()))
            .ok_or(FsError::NotFound)?;
        if offset >= obj.len() {
            return Err(FsError::InvalidArgument("tamper offset out of bounds".into()));
        }
        obj[offset] ^= 0x5A;
        Ok(())
    }

    pub fn get_count(&self) -> u64 {
        self.state.get_count.load(Ordering::Relaxed)
    }

    pub fn put_count(&self) -> u64 {
        self.state.put_count.load(Ordering::Relaxed)
    }

    pub fn bytes_downloaded(&self) -> u64 {
        self.state.bytes_downloaded.load(Ordering::Relaxed)
    }

    pub fn bytes_uploaded(&self) -> u64 {
        self.state.bytes_uploaded.load(Ordering::Relaxed)
    }

    pub fn reset_counters(&self) {
        self.state.get_count.store(0, Ordering::Relaxed);
        self.state.put_count.store(0, Ordering::Relaxed);
        self.state.head_count.store(0, Ordering::Relaxed);
        self.state.delete_count.store(0, Ordering::Relaxed);
        self.state.bytes_downloaded.store(0, Ordering::Relaxed);
        self.state.bytes_uploaded.store(0, Ordering::Relaxed);
    }
}

impl Drop for MockS3Server {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn etag_for(data: &[u8]) -> String {
    let h = blake3::hash(data);
    format!("\"{}\"", h.to_hex())
}

async fn put_object(
    State(state): State<MockS3AppState>,
    Path((bucket, key)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let etag = etag_for(&body);
    let len = body.len() as u64;
    state
        .inner
        .lock()
        .objects
        .insert((bucket, key.trim_start_matches('/').to_string()), body.to_vec());
    state.put_count.fetch_add(1, Ordering::Relaxed);
    state.bytes_uploaded.fetch_add(len, Ordering::Relaxed);
    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&etag) {
        headers.insert(header::ETAG, v);
    }
    (StatusCode::OK, headers).into_response()
}

async fn head_object(
    State(state): State<MockS3AppState>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    state.head_count.fetch_add(1, Ordering::Relaxed);
    let g = state.inner.lock();
    let Some(data) = g
        .objects
        .get(&(bucket, key.trim_start_matches('/').to_string()))
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(data.len() as u64));
    if let Ok(v) = HeaderValue::from_str(&etag_for(data)) {
        headers.insert(header::ETAG, v);
    }
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    (StatusCode::OK, headers).into_response()
}

fn parse_range(hdr: &str, total: usize) -> Option<(usize, usize)> {
    let spec = hdr.strip_prefix("bytes=")?;
    let (s, e) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    if s.is_empty() {
        let suffix: usize = e.parse().ok()?;
        let start = total.saturating_sub(suffix);
        return Some((start, total - 1));
    }
    let start: usize = s.parse().ok()?;
    let end = if e.is_empty() {
        total - 1
    } else {
        e.parse::<usize>().ok()?.min(total - 1)
    };
    if start > end || start >= total {
        None
    } else {
        Some((start, end))
    }
}

async fn get_object(
    State(state): State<MockS3AppState>,
    Path((bucket, key)): Path<(String, String)>,
    headers_in: HeaderMap,
) -> Response {
    state.get_count.fetch_add(1, Ordering::Relaxed);
    let data = {
        let g = state.inner.lock();
        g.objects
            .get(&(bucket, key.trim_start_matches('/').to_string()))
            .cloned()
    };
    let Some(data) = data else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let etag = etag_for(&data);
    if let Some(range_val) = headers_in.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        if let Some((start, end)) = parse_range(range_val, data.len()) {
            let slice = data[start..=end].to_vec();
            state
                .bytes_downloaded
                .fetch_add(slice.len() as u64, Ordering::Relaxed);
            let mut headers = HeaderMap::new();
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(slice.len() as u64));
            if let Ok(v) =
                HeaderValue::from_str(&format!("bytes {}-{}/{}", start, end, data.len()))
            {
                headers.insert(header::CONTENT_RANGE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&etag) {
                headers.insert(header::ETAG, v);
            }
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            return (StatusCode::PARTIAL_CONTENT, headers, slice).into_response();
        }
        return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
    }

    state
        .bytes_downloaded
        .fetch_add(data.len() as u64, Ordering::Relaxed);
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(data.len() as u64));
    if let Ok(v) = HeaderValue::from_str(&etag) {
        headers.insert(header::ETAG, v);
    }
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    (StatusCode::OK, headers, data).into_response()
}

async fn delete_object(
    State(state): State<MockS3AppState>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    state.delete_count.fetch_add(1, Ordering::Relaxed);
    state
        .inner
        .lock()
        .objects
        .remove(&(bucket, key.trim_start_matches('/').to_string()));
    StatusCode::NO_CONTENT.into_response()
}

async fn list_bucket(
    State(state): State<MockS3AppState>,
    Path(bucket): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let g = state.inner.lock();
    let mut xml = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    xml.push_str(&format!("<Name>{}</Name><Prefix>{}</Prefix><IsTruncated>false</IsTruncated>", bucket, prefix));
    for ((b, k), v) in &g.objects {
        if b == &bucket && k.starts_with(&prefix) {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag></Contents>",
                k,
                v.len(),
                etag_for(v)
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
    (StatusCode::OK, headers, xml).into_response()
}
