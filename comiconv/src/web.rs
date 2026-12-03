//! Web server for comiconv.
//!
//! Accepts `.zip`/`.cbz` uploads (up to 1 GiB) and returns a comic archive
//! with every image re-encoded as AVIF.
//!
//! Conversions run asynchronously. The flow is:
//!
//! 1. `POST /upload` (multipart) or `POST /convert` (raw body) validates the
//!    file and queues a conversion job, answering immediately with its id.
//! 2. The client polls `GET /status/{id}` every few seconds until the job is
//!    `done` (or `error`).
//! 3. `GET /download/{id}` streams the converted archive; the in-memory copy
//!    is deleted once the download has completed, or after 1 hour at the
//!    latest.
//!
//! The AVIF quality can be chosen per request (`20`, `33`, `50`, `60`) or left
//! on `auto` (the default), which picks it from the upload size: > 200 MiB
//! uses 33, > 50 MiB uses 50, anything smaller uses 60.
//!
//! Endpoints:
//! - `GET /`             simple upload page with a progress bar and quality picker
//! - `POST /convert`     raw binary body plus optional `?quality=auto|<0-100>`,
//!   e.g. `curl --data-binary @comic.zip http://localhost:8080/convert`
//! - `POST /upload`      multipart/form-data with a field named `file` and an
//!   optional `quality` field
//! - `GET /status/{id}`  job status: queued, converting, done or error
//! - `GET /download/{id}` the converted `.cbz`, once the job is done

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::multipart::MultipartRejection,
    extract::rejection::{BytesRejection, FailedToBufferBody},
    extract::{DefaultBodyLimit, Multipart, Path, State},
    http::{HeaderMap, StatusCode, Uri, header},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use comiconv::{Converter, Format};
use futures_util::Stream;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::json;
use std::{
    collections::HashMap,
    io,
    pin::Pin,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

/// Maximum size of an uploaded archive (1 GiB)
pub const MAX_FILE_SIZE: usize = 1024 * 1024 * 1024;
const MB: usize = 1024 * 1024;
/// How many archives may be converted at the same time
const MAX_CONCURRENT: usize = 4;
/// How long finished jobs (and their converted files) are kept in memory
const JOB_EXPIRY_SECS: u64 = 60 * 60;
/// Chunk size for streaming downloads
const DOWNLOAD_CHUNK: usize = 1024 * 1024;

#[derive(Clone)]
struct AppState {
    slots: Arc<Semaphore>,
    jobs: Arc<Mutex<HashMap<String, Job>>>,
}

impl AppState {
    fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(MAX_CONCURRENT)),
            jobs: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Drops finished jobs whose results have been sitting around for more than an hour.
    fn sweep_expired(&self) {
        self.sweep_expired_at(now_secs())
    }

    fn sweep_expired_at(&self, now: u64) {
        self.jobs
            .lock()
            .unwrap()
            .retain(|_, job| match &job.status {
                JobStatus::Done { .. } | JobStatus::Error(_) => job
                    .completed_at
                    .map(|done_at| now.saturating_sub(done_at) < JOB_EXPIRY_SECS)
                    .unwrap_or(true),
                // keep queued/converting jobs until they finish, but drop ones that
                // have been stuck for longer than an hour (e.g. a lost worker task)
                _ => now.saturating_sub(job.created_at) < JOB_EXPIRY_SECS,
            });
    }
}

/// Monotonic seconds since the web server started. Good enough for expiry bookkeeping.
fn now_secs() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_secs()
}

enum JobStatus {
    Queued,
    Converting { progress: f64 },
    Done { filename: String, size: usize },
    Error(String),
}

struct Job {
    status: JobStatus,
    /// The converted archive. Present while the job is `Done`; freed together
    /// with the job once it has been downloaded or expired.
    data: Option<Bytes>,
    created_at: u64,
    completed_at: Option<u64>,
}

static JOB_SEQ: AtomicU64 = AtomicU64::new(0);

/// Generates a unique (per process) job id.
fn new_job_id() -> String {
    static BASE: LazyLock<u64> = LazyLock::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
    });
    let seq = JOB_SEQ.fetch_add(1, Ordering::Relaxed) + 1;
    return format!("{:x}{:08x}", *BASE, seq);
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/convert", post(convert_raw))
        .route("/upload", post(convert_multipart))
        .route("/status/{id}", get(status))
        .route("/download/{id}", get(download))
        // multipart framing adds a little overhead on top of the file itself
        .layer(DefaultBodyLimit::max(MAX_FILE_SIZE + 1024 * 1024))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    let state = AppState::new();
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .unwrap_or_else(|e| panic!("failed to bind {addr}: {e}"));
    println!("comiconv-web listening on http://{addr}");
    // periodically drop finished jobs so abandoned results don't sit in memory forever
    let sweeper = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(60));
        loop {
            interval.tick().await;
            sweeper.sweep_expired();
        }
    });
    axum::serve(listener, router(state))
        .await
        .expect("server error");
}

async fn index() -> Html<&'static str> {
    Html(PAGE)
}

/// Raw binary upload (`application/octet-stream` or similar).
/// Accepts an optional `?quality=auto|<0-100>` query parameter.
/// Validates the file and queues a conversion job, answering with its id.
async fn convert_raw(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    body: Result<Bytes, BytesRejection>,
) -> Response {
    let data = match body {
        Ok(data) => data,
        Err(rejection) => return reject_body(rejection),
    };
    let quality = match uri.query().and_then(query_quality).map(parse_quality) {
        Some(Ok(quality)) => quality,
        Some(Err(e)) => return json_error(StatusCode::BAD_REQUEST, e),
        None => None,
    };
    let filename = filename_from_content_disposition(&headers);
    start_job(data, filename, state, quality).await
}

/// Multipart upload with a field named `file` (any other single field is
/// accepted too) and an optional `quality` field.
/// Validates the file and queues a conversion job, answering with its id.
async fn convert_multipart(
    State(state): State<AppState>,
    multipart: Result<Multipart, MultipartRejection>,
) -> Response {
    let Ok(mut multipart) = multipart else {
        return reject(multipart.unwrap_err());
    };
    let mut file: Option<(Option<String>, Bytes)> = None;
    let mut quality_field: Option<String> = None;
    while let Some(field) = multipart.next_field().await.ok().flatten() {
        if field.name().as_deref() == Some("quality") {
            match field.bytes().await {
                Ok(data) => quality_field = Some(String::from_utf8_lossy(&data).into_owned()),
                Err(e) => return json_error(StatusCode::BAD_REQUEST, e.to_string()),
            }
        } else if field.name().as_deref() == Some("file") || file.is_none() {
            let file_name = field.file_name().map(str::to_string);
            match field.bytes().await {
                Ok(data) => file = Some((file_name, data)),
                Err(e) => return json_error(StatusCode::BAD_REQUEST, e.to_string()),
            }
        }
    }
    let quality = match quality_field {
        Some(value) => match parse_quality(&value) {
            Ok(quality) => quality,
            Err(e) => return json_error(StatusCode::BAD_REQUEST, e),
        },
        None => None,
    };
    let Some((filename, data)) = file else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "expected a form field named 'file'",
        );
    };
    start_job(data, filename, state, quality).await
}

/// Validates the upload and queues a conversion job, answering immediately
/// with its id. A `quality` of `None` ("auto") is resolved from the upload size.
async fn start_job(
    data: Bytes,
    filename: Option<String>,
    state: AppState,
    quality: Option<u8>,
) -> Response {
    if data.len() > MAX_FILE_SIZE {
        return too_large();
    }
    if !is_zip(&data) {
        return json_error(StatusCode::BAD_REQUEST, "not a valid .zip/.cbz archive");
    }

    let id = new_job_id();
    state.sweep_expired();
    state.jobs.lock().unwrap().insert(
        id.clone(),
        Job {
            status: JobStatus::Queued,
            data: None,
            created_at: now_secs(),
            completed_at: None,
        },
    );

    let response = (StatusCode::ACCEPTED, Json(json!({ "id": id.clone() }))).into_response();

    tokio::spawn(async move {
        run_job(state, id, data, filename, quality).await;
    });

    response
}

/// Runs a conversion job to completion, updating its status as it goes.
async fn run_job(
    state: AppState,
    id: String,
    data: Bytes,
    filename: Option<String>,
    quality: Option<u8>,
) {
    // conversions are CPU bound (rayon), keep them off the async runtime and
    // limit how many run at once so 1 GiB uploads don't exhaust memory
    let slot = Arc::clone(&state.slots)
        .acquire_owned()
        .await
        .expect("semaphore closed");
    set_status(&state, &id, JobStatus::Converting { progress: 0.0 });

    let quality = quality.unwrap_or_else(|| auto_quality(data.len()));
    let converter = Converter {
        format: Format::Avif,
        quiet: true,
        speed: 9,
        quality,
        ..Default::default()
    };

    let task_state = state.clone();
    let task_id = id.clone();
    let converted = tokio::task::spawn_blocking(move || {
        converter.convert(
            &data,
            None,
            Some(Mutex::new(Box::new(move |progress| {
                set_status(&task_state, &task_id, JobStatus::Converting { progress });
            }))),
        )
    })
    .await;
    drop(slot);

    match converted {
        Ok(Ok(out)) => {
            let out = Bytes::from(out);
            if let Some(job) = state.jobs.lock().unwrap().get_mut(&id) {
                job.status = JobStatus::Done {
                    filename: output_name(filename.as_deref()),
                    size: out.len(),
                };
                job.data = Some(out);
                job.completed_at = Some(now_secs());
            }
        }
        Ok(Err(e)) => finish_error(&state, &id, format!("conversion failed: {e}")),
        Err(e) => finish_error(&state, &id, format!("conversion task failed: {e}")),
    }
}

fn set_status(state: &AppState, id: &str, status: JobStatus) {
    if let Some(job) = state.jobs.lock().unwrap().get_mut(id) {
        job.status = status;
    }
}

fn finish_error(state: &AppState, id: &str, message: String) {
    if let Some(job) = state.jobs.lock().unwrap().get_mut(id) {
        job.status = JobStatus::Error(message);
        job.completed_at = Some(now_secs());
    }
}

/// Reports the state of a conversion job.
async fn status(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    state.sweep_expired();
    let jobs = state.jobs.lock().unwrap();
    let Some(job) = jobs.get(&id) else {
        return json_error(StatusCode::NOT_FOUND, "unknown or expired job id");
    };
    let body = match &job.status {
        JobStatus::Queued => json!({ "status": "queued" }),
        JobStatus::Converting { progress } => {
            json!({ "status": "converting", "progress": progress })
        }
        JobStatus::Done { filename, size } => {
            json!({ "status": "done", "filename": filename, "size": size })
        }
        JobStatus::Error(message) => json!({ "status": "error", "message": message }),
    };
    (StatusCode::OK, Json(body)).into_response()
}

/// Streams the converted archive of a finished job. The in-memory copy is
/// deleted once the response has been sent in full; if the client aborts
/// early the file stays available (until it expires) so the download can be
/// retried.
async fn download(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    state.sweep_expired();
    let (data, filename) = {
        let jobs = state.jobs.lock().unwrap();
        let Some(job) = jobs.get(&id) else {
            return json_error(StatusCode::NOT_FOUND, "unknown or expired job id");
        };
        match &job.status {
            JobStatus::Done { filename, .. } => (job.data.clone(), filename.clone()),
            // the error message already carries a "conversion failed:" prefix
            JobStatus::Error(message) => return json_error(StatusCode::GONE, message.clone()),
            _ => return json_error(StatusCode::CONFLICT, "conversion not finished yet"),
        }
    };
    let Some(data) = data else {
        // a `Done` job without data can only exist in the tiny window between
        // a successful download and the job being removed
        return json_error(StatusCode::GONE, "file already downloaded");
    };
    let length = data.len();

    let mut res = Response::new(Body::from_stream(DownloadStream {
        jobs: Arc::clone(&state.jobs),
        id,
        data,
        offset: 0,
    }));
    res.headers_mut()
        .insert(header::CONTENT_TYPE, "application/x-cbz".parse().unwrap());
    res.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        content_disposition(&filename).parse().unwrap(),
    );
    res.headers_mut()
        .insert(header::CONTENT_LENGTH, length.into());
    // For compatibility, connections close once the file has been sent.
    res.headers_mut()
        .insert(header::CONNECTION, "close".parse().unwrap());
    res
}

/// Streams an in-memory file in chunks and deletes its job once the download
/// has completed. If the client aborts early the job is kept so the download
/// can be retried.
///
/// Note that hyper stops polling the body as soon as the declared
/// `Content-Length` bytes have been buffered (it never polls it to completion),
/// so the deletion happens in `Drop`: by then we know whether every byte was
/// sent (`offset >= data.len()`) or the connection went away early.
struct DownloadStream {
    jobs: Arc<Mutex<HashMap<String, Job>>>,
    id: String,
    data: Bytes,
    offset: usize,
}

impl Stream for DownloadStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.offset >= self.data.len() {
            return Poll::Ready(None);
        }
        let end = (self.offset + DOWNLOAD_CHUNK).min(self.data.len());
        let chunk = self.data.slice(self.offset..end);
        self.offset = end;
        Poll::Ready(Some(Ok(chunk)))
    }
}

impl Drop for DownloadStream {
    fn drop(&mut self) {
        if self.offset >= self.data.len() {
            // every byte was sent: free the in-memory copy
            if let Ok(mut jobs) = self.jobs.lock() {
                jobs.remove(&self.id);
            }
        }
    }
}

/// Maps raw-body rejections onto the appropriate status code.
fn reject_body(rejection: BytesRejection) -> Response {
    if matches!(
        rejection,
        BytesRejection::FailedToBufferBody(FailedToBufferBody::LengthLimitError(_))
    ) {
        too_large()
    } else {
        rejection.into_response()
    }
}

fn reject<R: IntoResponse>(rejection: R) -> Response {
    rejection.into_response()
}

fn too_large() -> Response {
    json_error(
        StatusCode::PAYLOAD_TOO_LARGE,
        format!("file too large (max {} bytes)", MAX_FILE_SIZE),
    )
}

/// JSON error response: `{"message": "..."}`.
fn json_error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "message": msg.into() }))).into_response()
}

/// Accepts the local file headers of a normal, empty or spanned zip.
fn is_zip(data: &[u8]) -> bool {
    data.len() >= 4 && data[..2] == *b"PK" && matches!(&data[2..4], [3, 4] | [5, 6] | [7, 8])
}

/// Best effort extraction of a filename from `Content-Disposition`.
fn filename_from_content_disposition(headers: &HeaderMap) -> Option<String> {
    let cd = headers.get(header::CONTENT_DISPOSITION)?.to_str().ok()?;
    cd.split(';')
        .skip(1)
        .find_map(|part| part.trim().strip_prefix("filename="))
        .map(|f| f.trim_matches('"').trim().to_string())
        .filter(|f| !f.is_empty())
}

/// Picks an AVIF quality automatically based on the size of the upload.
fn auto_quality(size: usize) -> u8 {
    if size > 200 * MB {
        33 // Low
    } else if size > 50 * MB {
        50 // High
    } else {
        60 // Very High
    }
}

/// Parses a user-supplied quality: `auto` (or empty) selects automatically,
/// anything else must be a number in 0-100.
fn parse_quality(value: &str) -> Result<Option<u8>, String> {
    let value = value.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("auto") {
        return Ok(None);
    }
    value
        .parse::<u8>()
        .ok()
        .filter(|q| *q <= 100)
        .map(Some)
        .ok_or_else(|| format!("invalid quality '{value}', expected 'auto' or a number 0-100"))
}

/// Finds the value of the `quality` query parameter, if present.
fn query_quality(query: &str) -> Option<&str> {
    query.split('&').find_map(|pair| {
        let (key, val) = pair.split_once('=')?;
        (key == "quality").then_some(val)
    })
}

fn output_name(filename: Option<&str>) -> String {
    let stem = filename
        .map(|f| f.rsplit(['/', '\\']).next().unwrap_or(f))
        .and_then(|base| base.rsplit_once('.').map(|(stem, _)| stem))
        .filter(|s| !s.is_empty())
        .unwrap_or("converted");

    let sanitized: String = stem
        .chars()
        .filter(|c| !c.is_control() && !matches!(*c, '/' | '\\' | '\0' | '"'))
        .collect();

    let sanitized = if sanitized.trim().is_empty() {
        "converted"
    } else {
        &sanitized
    };

    // No idea why but rust-analyzer specifically gets very mad without using `return format!(...); here`
    return format!("{}.cbz", sanitized.trim());
}

/// Characters that must be percent-encoded in a RFC 5987 `filename*` value:
/// everything except ALPHA / DIGIT and `attr-char`.
const RFC5987_ENCODE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'!')
    .remove(b'#')
    .remove(b'$')
    .remove(b'&')
    .remove(b'+')
    .remove(b'-')
    .remove(b'.')
    .remove(b'^')
    .remove(b'_')
    .remove(b'`')
    .remove(b'|')
    .remove(b'~');

/// Builds a RFC 6266 `Content-Disposition` header with the filename given
/// twice: as a plain ASCII fallback and as a percent-encoded UTF-8 value.
///
/// Old browsers (Mobile Safari in particular) do not decode percent-encoding
/// in the plain `filename` parameter and would save a mangled name, so the
/// fallback must be ASCII-only. Modern browsers prefer `filename*`.
fn content_disposition(filename: &str) -> String {
    let fallback: String = filename
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let fallback = if fallback.trim().is_empty() {
        "download.cbz".to_string()
    } else {
        fallback
    };
    return format!(
        "attachment; filename=\"{}\"; filename*=UTF-8''{}",
        fallback,
        utf8_percent_encode(filename, &RFC5987_ENCODE)
    );
}

const PAGE: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>comiconv</title>
<style>
    :root {
        --bg: #ffffff;
        --text: #222222;
        --primary: #2563eb;
        --primary-text: #ffffff;
        --disabled-bg: #9ca3af;
        --disabled-text: #ffffff;
        --input-bg: #ffffff;
        --input-border: #cccccc;
        --bar-bg: #e5e7eb;
    }

    @media (prefers-color-scheme: dark) {
        :root {
            --bg: #121212;
            --text: #e5e7eb;
            --primary: #3b82f6;
            --primary-text: #ffffff;
            --disabled-bg: #374151;
            --disabled-text: #9ca3af;
            --input-bg: #1f2937;
            --input-border: #374151;
            --bar-bg: #374151;
        }
    }

    body {
        font-family: system-ui, sans-serif;
        max-width: 40rem;
        margin: 3rem auto;
        padding: 0 1rem;
        background: var(--bg);
        color: var(--text);
    }

    h1 {
        font-size: 1.6rem;
    }

    .column {
        display: flex;
        flex-direction: column;
        align-items: left;
        gap: .5rem;
        margin: 1rem 0;
    }

    .row {
        display: flex;
        gap: 0.5rem;
        margin: 1rem 0;
    }

    button {
        padding: .4rem 1rem;
        font-size: 1rem;
        border: 0;
        border-radius: .3rem;
        background: var(--primary);
        color: var(--primary-text);
        cursor: pointer;
    }

    button:disabled {
        background: var(--disabled-bg);
        color: var(--disabled-text);
        cursor: default;
    }

    select {
        padding: .4rem .5rem;
        font-size: 1rem;
        border: 1px solid var(--input-border);
        border-radius: .3rem;
        background: var(--input-bg);
        color: var(--text);
    }

    #bar {
        height: .5rem;
        background: var(--bar-bg);
        border-radius: .25rem;
        overflow: hidden;
        margin-bottom: .5rem;
    }

    #fill {
        height: 100%;
        width: 0;
        background: var(--primary);
        transition: width .1s;
    }

    #quality {
        flex: 1;
    }

    #dl {
        background: var(--bar-bg);
        color: var(--text);
    }
</style>
</head>
<body>
<h1>comiconv</h1>
<p>Upload a <code>.zip</code>/<code>.cbz</code> (max 1&nbsp;GiB) and download the same comic with all images re-encoded as AVIF.</p>
<div class="column">
    <input type="file" id="file" accept=".zip,.cbz,application/zip,application/x-zip-compressed">
    <div class="row">
        <p>Quality:</p>
        <select id="quality" title="AVIF quality (Auto picks from the file size)">
            <option value="auto" selected>Auto</option>
            <option value="20">Very Low (20)</option>
            <option value="33">Low (33)</option>
            <option value="50">High (50)</option>
            <option value="60">Very High (60)</option>
        </select>
    </div>
    <div class="row">
        <button id="go" disabled>Convert</button>
        <button id="dl" style="display:none">Download</button>
    </div>
</div>
<div id="bar"><div id="fill"></div></div>
<p id="status">&nbsp;</p>
<script>
const file = document.getElementById('file');
const go = document.getElementById('go');
const dl = document.getElementById('dl');
const statusEl = document.getElementById('status');
const fill = document.getElementById('fill');
const percentFormatter = new Intl.NumberFormat('en-US', {
    style: 'percent',
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
});
let pollTimer = null;
let jobId = null;
let jobFilename = 'converted.cbz';

file.onchange = () => { go.disabled = !file.files.length; };

function setStatus(text) {
    statusEl.textContent = text;
}

function stopPolling() {
    if (pollTimer !== null) {
        clearTimeout(pollTimer);
        pollTimer = null;
    }
}

function triggerDownload() {
    if (!jobId) return;
    const a = document.createElement('a');
    a.href = '/download/' + jobId;
    a.download = jobFilename;
    document.body.appendChild(a);
    a.click();
    a.remove();
}

async function pollStatus() {
    let res;
    try {
        res = await fetch('/status/' + jobId);
    } catch (e) {
        // transient network hiccup, keep polling
        pollTimer = setTimeout(pollStatus, 2000);
        return;
    }
    if (res.status === 404) {
        stopPolling();
        setStatus('Error: the job expired or is unknown, please try again');
        go.disabled = false;
        dl.style.display = 'none';
        jobId = null;
        return;
    }
    let st;
    try {
        st = await res.json();
    } catch (e) {
        pollTimer = setTimeout(pollStatus, 2000);
        return;
    }
    if (st.status === 'queued') {
        setStatus('Queued\u2026');
    } else if (st.status === 'converting') {
        setStatus(`Converting (${percentFormatter.format(st.progress)})... please be patient.`);
        fill.style.width = Math.round(st.progress * 100) + '%';
    } else if (st.status === 'done') {
        stopPolling();
        jobFilename = st.filename || 'converted.cbz';
        dl.style.display = '';
        go.disabled = false;
        setStatus('Done! Download started. If it did not start, click "Download".');
        triggerDownload();
        return;
    } else if (st.status === 'error') {
        stopPolling();
        setStatus('Error: ' + (st.message || 'conversion failed'));
        go.disabled = false;
        dl.style.display = 'none';
        jobId = null;
        return;
    }
    pollTimer = setTimeout(pollStatus, 2000);
}

dl.onclick = () => { triggerDownload(); };

go.onclick = () => {
    if (!file.files.length) return;
    stopPolling();
    jobId = null;
    dl.style.display = 'none';
    const fd = new FormData();
    fd.append('file', file.files[0]);
    fd.append('quality', document.getElementById('quality').value);
    go.disabled = true;
    setStatus('Uploading\u2026');
    fill.style.width = '0%';
    const xhr = new XMLHttpRequest();
    xhr.open('POST', '/upload');
    xhr.responseType = 'json';
    xhr.upload.onprogress = (e) => {
        if (e.lengthComputable) {
            const pct = Math.round(e.loaded / e.total * 100);
            fill.style.width = pct + '%';
            setStatus('Uploading\u2026 ' + percentFormatter.format(e.loaded / e.total));
        }
    };
    xhr.onload = () => {
        let body = xhr.response;
        if (typeof body === 'string') {
            try { body = JSON.parse(body); } catch (e) { body = null; }
        }
        if (xhr.status === 202 && body && body.id) {
            jobId = body.id;
            fill.style.width = '100%';
            setStatus('Upload complete, waiting for the conversion\u2026');
            pollTimer = setTimeout(pollStatus, 500);
        } else {
            go.disabled = false;
            const msg = (body && body.message) ? body.message : (xhr.responseText || xhr.status);
            setStatus('Error: ' + msg);
        }
    };
    xhr.onerror = () => { go.disabled = false; setStatus('Upload failed'); };
    xhr.send(fd);
};
</script>
</body>
</html>"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zip_magic() {
        assert!(is_zip(b"PK\x03\x04rest"));
        assert!(is_zip(b"PK\x05\x06rest"));
        assert!(!is_zip(b"PK\x01\x02rest"));
        assert!(!is_zip(b"hello world"));
        assert!(!is_zip(b"PK"));
    }

    #[test]
    fn auto_quality_thresholds() {
        assert_eq!(auto_quality(0), 60);
        // exactly 50 MiB is not "greater than 50 MiB"
        assert_eq!(auto_quality(50 * MB), 60);
        assert_eq!(auto_quality(50 * MB + 1), 50);
        assert_eq!(auto_quality(200 * MB), 50);
        assert_eq!(auto_quality(200 * MB + 1), 33);
    }

    #[test]
    fn parse_quality_values() {
        assert_eq!(parse_quality("auto"), Ok(None));
        assert_eq!(parse_quality("AUTO"), Ok(None));
        assert_eq!(parse_quality(""), Ok(None));
        assert_eq!(parse_quality(" 20 "), Ok(Some(20)));
        assert_eq!(parse_quality("100"), Ok(Some(100)));
        assert!(parse_quality("101").is_err());
        assert!(parse_quality("abc").is_err());
    }

    #[test]
    fn query_quality_lookup() {
        assert_eq!(query_quality("quality=auto"), Some("auto"));
        assert_eq!(query_quality("x=1&quality=33&y=2"), Some("33"));
        assert_eq!(query_quality("x=1"), None);
        assert_eq!(query_quality(""), None);
    }

    #[test]
    fn names() {
        assert_eq!(output_name(None), "converted.cbz");
        assert_eq!(output_name(Some("comic.zip")), "comic.cbz");
        assert_eq!(
            output_name(Some("/tmp/my comic (1).cbz")),
            "my comic (1).cbz"
        );
        assert_eq!(output_name(Some("a/b/c.tar.zip")), "c.tar.cbz");
        assert_eq!(output_name(Some("weird<name>.zip")), "weird<name>.cbz");
        assert_eq!(output_name(Some("weird<name>.zip")), "weird<name>.cbz");
        assert_eq!(
            output_name(Some("[This] {Is A Test}! ♡日本語.cbz")),
            "[This] {Is A Test}! ♡日本語.cbz"
        );
    }

    #[test]
    fn content_disposition_filename() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_DISPOSITION,
            "form-data; name=\"file\"; filename=\"comic.zip\""
                .parse()
                .unwrap(),
        );
        assert_eq!(
            filename_from_content_disposition(&headers).as_deref(),
            Some("comic.zip")
        );
        let empty = HeaderMap::new();
        assert_eq!(filename_from_content_disposition(&empty), None);
    }

    #[test]
    fn content_disposition_generation() {
        // ASCII names stay unencoded in the plain parameter, which old
        // Safari saves verbatim
        assert_eq!(
            content_disposition("test.cbz"),
            "attachment; filename=\"test.cbz\"; filename*=UTF-8''test.cbz"
        );
        // non-ASCII/punctuation gets an ASCII fallback plus an encoded value
        assert_eq!(
            content_disposition("møøse & sons; cbz.cbz"),
            "attachment; filename=\"m__se___sons__cbz.cbz\"; \
             filename*=UTF-8''m%C3%B8%C3%B8se%20&%20sons%3B%20cbz.cbz"
        );
        // an all-symbol name falls back to a safe default
        assert_eq!(
            content_disposition("????.cbz"),
            "attachment; filename=\"____.cbz\"; filename*=UTF-8''%3F%3F%3F%3F.cbz"
        );
    }

    #[test]
    fn job_ids_are_unique() {
        let ids: Vec<String> = (0..100).map(|_| new_job_id()).collect();
        assert_eq!(
            ids.len(),
            ids.into_iter()
                .collect::<std::collections::HashSet<_>>()
                .len()
        );
    }

    #[test]
    fn sweep_removes_only_expired_finished_jobs() {
        let state = AppState::new();
        // pretend the server has been up for 2 hours
        let now = JOB_EXPIRY_SECS * 2;
        let done = |completed_at: Option<u64>| Job {
            status: JobStatus::Done {
                filename: "x.cbz".into(),
                size: 1,
            },
            data: Some(Bytes::from_static(b"")),
            created_at: now,
            completed_at,
        };
        state.jobs.lock().unwrap().extend([
            (
                "expired".to_string(),
                done(Some(now.saturating_sub(JOB_EXPIRY_SECS + 1))),
            ),
            ("fresh".to_string(), done(Some(now.saturating_sub(60)))),
            // a conversion can take up to ~15 minutes, so one in flight for an
            // hour is still legitimate
            (
                "in-progress".to_string(),
                Job {
                    status: JobStatus::Converting { progress: 0.0 },
                    data: None,
                    created_at: now.saturating_sub(JOB_EXPIRY_SECS - 60),
                    completed_at: None,
                },
            ),
            // but a job stuck in converting for over an hour is dropped
            (
                "stuck".to_string(),
                Job {
                    status: JobStatus::Converting { progress: 0.0 },
                    data: None,
                    created_at: now.saturating_sub(JOB_EXPIRY_SECS + 1),
                    completed_at: None,
                },
            ),
        ]);
        state.sweep_expired_at(now);
        let jobs = state.jobs.lock().unwrap();
        assert!(!jobs.contains_key("expired"));
        assert!(jobs.contains_key("fresh"));
        assert!(jobs.contains_key("in-progress"));
        assert!(!jobs.contains_key("stuck"));
    }

    /// The in-memory file must be freed only after every byte was sent: an
    /// aborted download (stream dropped early) keeps the job so it can be
    /// retried, while a completed one frees it.
    #[test]
    fn download_stream_deletes_job_only_after_full_send() {
        use std::pin::Pin;
        use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

        fn noop_waker() -> Waker {
            fn no_op(_: *const ()) {}
            fn clone(_: *const ()) -> RawWaker {
                RawWaker::new(std::ptr::null(), &VTABLE)
            }
            static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, no_op, no_op, no_op);
            // SAFETY: the vtable above is valid and every entry ignores the data pointer.
            unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
        }

        let state = AppState::new();
        let len = 2 * 1024 * 1024 + 512 * 1024; // three 1 MiB chunks (last partial)
        let insert_done = |state: &AppState, id: &str, byte: u8| {
            state.jobs.lock().unwrap().insert(
                id.to_string(),
                Job {
                    status: JobStatus::Done {
                        filename: "t.cbz".into(),
                        size: len,
                    },
                    data: Some(Bytes::from(vec![byte; len])),
                    created_at: now_secs(),
                    completed_at: Some(now_secs()),
                },
            );
        };

        // Aborted download: only the first chunk was sent before the stream is
        // dropped -> the job must survive so the download can be retried.
        insert_done(&state, "aborted", 7);
        let mut stream = DownloadStream {
            jobs: Arc::clone(&state.jobs),
            id: "aborted".to_string(),
            data: vec![7u8; len].into(),
            offset: 0,
        };
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        drop(stream);
        assert!(state.jobs.lock().unwrap().contains_key("aborted"));

        // Completed download: polled to exhaustion, then dropped -> job is freed.
        insert_done(&state, "done", 9);
        let mut stream = DownloadStream {
            jobs: Arc::clone(&state.jobs),
            id: "done".to_string(),
            data: vec![9u8; len].into(),
            offset: 0,
        };
        loop {
            match Pin::new(&mut stream).poll_next(&mut cx) {
                Poll::Ready(Some(Ok(_))) => {}
                Poll::Ready(None) => break,
                other => panic!("unexpected poll result: {other:?}"),
            }
        }
        drop(stream);
        assert!(!state.jobs.lock().unwrap().contains_key("done"));
    }
}
