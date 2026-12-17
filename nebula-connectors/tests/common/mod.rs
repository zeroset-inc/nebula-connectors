//! A stand-in Nebula service for provider adapter tests.
// Each test crate compiles this module and uses part of it.
#![allow(dead_code)]

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Request, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{Next, from_fn_with_state},
    response::IntoResponse,
    routing::{get, post},
};
use nebula_connector_sdk::{Client, Connector, Run, ValidatedBatch, runner};
use serde_json::{Value, json};
use tokio::sync::Mutex;

pub struct StateData {
    provider: String,
    authority: String,
    config: Value,
    recurring: bool,
    live: bool,
    inventory: Option<bool>,
    started: bool,
    replies: VecDeque<Value>,
    requests: Vec<Value>,
    eligibility: HashMap<String, Value>,
    eligibility_requests: Vec<Value>,
    transfers: HashMap<String, Value>,
    transfer_requests: Vec<Value>,
    batches: Vec<Value>,
    run: Run,
    scope: Value,
}

/// A stand-in Nebula service. Each provider request takes the next reply; a
/// reply with `provider_status` becomes the broker's provider failure, with
/// the reply's `retryable` and `retry_after_seconds`. A transfer is answered
/// by filename, and stores a 1 KiB original unless told otherwise.
pub struct Server {
    address: std::net::SocketAddr,
    bearer: String,
    pub state: Arc<Mutex<StateData>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    pub async fn start(connector: &str, replies: Vec<Value>, scope: Value) -> Self {
        Self::start_as(connector, "1077", replies, scope).await
    }

    /// Starts the service for a connection signed in as `authority`.
    pub async fn start_as(
        connector: &str,
        authority: &str,
        replies: Vec<Value>,
        scope: Value,
    ) -> Self {
        let state = Arc::new(Mutex::new(StateData {
            provider: connector.into(),
            authority: authority.into(),
            config: json!({}),
            recurring: true,
            live: false,
            inventory: None,
            started: false,
            replies: replies.into(),
            requests: vec![],
            eligibility: HashMap::new(),
            eligibility_requests: vec![],
            transfers: HashMap::new(),
            transfer_requests: vec![],
            batches: vec![],
            run: Run {
                limits: nebula_connector_sdk::client::ProtocolLimits::V1,
                id: "run".into(),
                scan_id: "scan".into(),
                fence: 1,
                scope_revision: 1,
                credential_revision: 1,
                authorization_revision: 1,
                lease_until: "2099-01-01T00:00:00Z".into(),
                lease_remaining_ms: 120000,
                next_sequence: 0,
                cursor: json!({}),
                state: "running".into(),
            },
            scope,
        }));
        let base = "/v1/workspaces/workspace/collections/collection/connections/connection";
        let bearer = uuid::Uuid::new_v4().to_string();
        let auth = from_fn_with_state(format!("Bearer {bearer}"), authorize);
        let router = Router::new()
            .route(base, get(connection))
            .route(&format!("{base}/runs"), post(begin))
            .route(&format!("{base}/runs/run/renew"), post(renew))
            .route(&format!("{base}/runs/run/requests"), post(provider))
            .route(
                &format!("{base}/runs/run/source-eligibility"),
                post(eligibility),
            )
            .route(&format!("{base}/runs/run/transfers"), post(transfer))
            .route(&format!("{base}/runs/run/batches"), post(accept))
            .route(&format!("{base}/runs/run/complete"), post(complete))
            .layer(auth)
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            address,
            bearer,
            state,
            task,
        }
    }

    pub async fn configure(&self, config: Value, recurring: bool, live: bool) {
        let mut state = self.state.lock().await;
        state.config = config;
        state.recurring = recurring;
        state.live = live;
    }

    pub async fn launch_config(&self, inventory: bool) -> Value {
        self.state.lock().await.inventory = Some(inventory);
        json!({
            "endpoint":format!("http://{}", self.address),
            "workspace_id":"workspace", "collection_id":"collection", "connection_id":"connection",
            "run_id":"run", "scan_id":"scan", "complete_inventory":inventory, "bearer":self.bearer
        })
    }

    pub async fn finished(&self) -> Result<Run, String> {
        let state = self.state.lock().await;
        if state.run.state != "sealed" || state.batches.is_empty() {
            return Err("connector exited without sealing a checkpointed run".into());
        }
        Ok(state.run.clone())
    }

    pub fn client(&self) -> Client {
        Client::new(
            &format!("http://{}", self.address),
            "workspace",
            "collection",
            "connection",
            &self.bearer,
        )
        .unwrap()
    }

    /// Makes the run resume its scan from a stored checkpoint.
    pub async fn resume_from(&self, cursor: Value) {
        self.state.lock().await.run.cursor = cursor;
    }

    pub async fn run(&self, connector: &dyn Connector) -> Result<Run, runner::Error> {
        tokio::time::timeout(
            Duration::from_secs(5),
            runner::run(connector, self.client(), "run", "scan", true),
        )
        .await
        .unwrap()
    }

    /// Runs an incremental scan that continues from the adapter's `cursor`.
    pub async fn run_incremental(
        &self,
        connector: &dyn Connector,
        cursor: Value,
    ) -> Result<Run, runner::Error> {
        let version = connector.specification().cursor_version;
        self.run_incremental_from(connector, json!({"version":version,"value":cursor}))
            .await
    }

    /// Runs an incremental scan that continues from a stored checkpoint,
    /// which names the cursor version that wrote it.
    pub async fn run_incremental_from(
        &self,
        connector: &dyn Connector,
        checkpoint: Value,
    ) -> Result<Run, runner::Error> {
        self.state.lock().await.run.cursor = checkpoint;
        tokio::time::timeout(
            Duration::from_secs(5),
            runner::run(connector, self.client(), "run", "scan", false),
        )
        .await
        .unwrap()
    }

    pub async fn events(&self) -> Vec<Value> {
        let state = self.state.lock().await;
        state
            .batches
            .iter()
            .flat_map(|b| b["events"].as_array().unwrap().clone())
            .collect()
    }

    pub async fn eligibility_for(&self, filename: &str, decision: Value) {
        self.state
            .lock()
            .await
            .eligibility
            .insert(filename.into(), decision);
    }

    pub async fn eligibility_requests(&self) -> Vec<Value> {
        self.state.lock().await.eligibility_requests.clone()
    }

    /// Answers the transfer of `filename` with `reply`: a `status` is the
    /// service's refusal, with its `retry_after` seconds if given, a
    /// `provider_status` the broker's provider failure, an `unverified`
    /// upload the engine has not verified, and a `byte_length` the size of
    /// the stored original. A list answers one request each, the last one
    /// every request after it.
    pub async fn transfer_for(&self, filename: &str, reply: Value) {
        self.state
            .lock()
            .await
            .transfers
            .insert(filename.into(), reply);
    }

    pub async fn transfer_requests(&self) -> Vec<Value> {
        self.state.lock().await.transfer_requests.clone()
    }

    pub async fn provider_requests(&self) -> Vec<Value> {
        self.state.lock().await.requests.clone()
    }

    pub async fn operations(&self) -> Vec<(String, Value)> {
        let state = self.state.lock().await;
        state
            .requests
            .iter()
            .map(|r| {
                (
                    r["operation"].as_str().unwrap().to_owned(),
                    r["arguments"].clone(),
                )
            })
            .collect()
    }
}

async fn authorize(
    State(expected): State<String>,
    request: Request,
    next: Next,
) -> axum::response::Response {
    let header = request.headers().get(AUTHORIZATION);
    if header.map(|value| value.as_bytes()) != Some(expected.as_bytes()) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

async fn connection(State(state): State<Arc<Mutex<StateData>>>) -> Json<Value> {
    let state = state.lock().await;
    Json(
        json!({"id":"connection","tenant_id":"tenant","workspace_id":"workspace","collection_id":"collection",
        "provider":state.provider,"authority":state.authority,"config":state.config,"scope":state.scope,
        "scope_revision":1,"credential_revision":1,"authorization_revision":1,"fence":1,
        "mode":"hosted","credential_mode":"managed","state":"active","recurring":state.recurring}),
    )
}

async fn begin(
    State(state): State<Arc<Mutex<StateData>>>,
    Json(request): Json<Value>,
) -> Result<Json<Run>, StatusCode> {
    let mut state = state.lock().await;
    if request["id"] != state.run.id
        || request["scan_id"] != state.run.scan_id
        || request["complete_inventory"].as_bool().is_none()
        || state
            .inventory
            .is_some_and(|mode| request["complete_inventory"] != mode)
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    state.started = true;
    Ok(Json(state.run.clone()))
}

async fn renew() -> Json<Value> {
    Json(json!({"lease_until":"2099-01-01T00:00:00Z","lease_remaining_ms":120000}))
}

async fn eligibility(
    State(state): State<Arc<Mutex<StateData>>>,
    Json(request): Json<Value>,
) -> Json<Value> {
    let mut state = state.lock().await;
    if !request["filename"].is_string() {
        return Json(Value::Null);
    }
    state.eligibility_requests.push(request.clone());
    let limit = if state.live { 64 << 20 } else { 196608 };
    Json(
        state
            .eligibility
            .get(request["filename"].as_str().unwrap())
            .cloned()
            .unwrap_or_else(|| json!({"eligible":true,"max_bytes":limit,"reason":null})),
    )
}

// Lock stdin across each exchange, independently of lease and run state.
async fn exchange(request: &Value) -> Option<Value> {
    let message = json!({"request":request});
    tokio::task::spawn_blocking(move || {
        use std::io::{self, BufRead, Write};

        let mut input = io::stdin().lock();
        writeln!(io::stdout(), "{message}").ok()?;
        io::stdout().flush().ok()?;
        let mut line = String::new();
        input.read_line(&mut line).ok()?;
        serde_json::from_str(&line).ok()
    })
    .await
    .ok()?
}

async fn provider(
    State(state): State<Arc<Mutex<StateData>>>,
    Json(request): Json<Value>,
) -> axum::response::Response {
    let mut state = state.lock().await;
    if !state.started
        || state.run.state != "running"
        || request["fence"] != state.run.fence
        || !request["operation"].is_string()
        || !request["arguments"].is_object()
        || !request["id"].is_string()
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    state.requests.push(request.clone());
    let reply = if state.live {
        drop(state);
        exchange(&request).await
    } else {
        state.replies.pop_front()
    };
    let Some(body) = reply else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    if let Some(status) = body["provider_status"].as_u64() {
        return (
            StatusCode::BAD_GATEWAY,
            Json(
                json!({"attempt_id":request["id"],"provider_status":status,"code":body["code"],
                "retryable":body["retryable"].as_bool().unwrap_or(false),
                "retry_after_seconds":body["retry_after_seconds"].as_u64().unwrap_or(0)}),
            ),
        )
            .into_response();
    }
    let length = match &body {
        Value::String(text) => text.len(),
        _ => serde_json::to_vec(&body).unwrap().len(),
    };
    Json(
        json!({"attempt_id":request["id"],"status":200,"sha256":"0".repeat(64),
        "byte_length":length,"body":body}),
    )
    .into_response()
}

async fn transfer(
    State(state): State<Arc<Mutex<StateData>>>,
    Json(request): Json<Value>,
) -> axum::response::Response {
    let mut state = state.lock().await;
    if !request["filename"].is_string() || !request["object_id"].is_string() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    state.transfer_requests.push(request.clone());
    let reply = if state.live {
        drop(state);
        let Some(reply) = exchange(&request).await else {
            return StatusCode::BAD_GATEWAY.into_response();
        };
        reply
    } else {
        transfer_reply(&mut state, &request)
    };
    transfer_response(request, reply)
}

fn transfer_reply(state: &mut StateData, request: &Value) -> Value {
    match state
        .transfers
        .get_mut(request["filename"].as_str().unwrap())
    {
        Some(Value::Array(replies)) if replies.len() > 1 => replies.remove(0),
        Some(Value::Array(replies)) => replies.first().cloned().unwrap_or_default(),
        Some(reply) => reply.clone(),
        None => Value::Null,
    }
}

fn transfer_response(request: Value, reply: Value) -> axum::response::Response {
    if let Some(status) = reply["status"].as_u64() {
        let status = StatusCode::from_u16(status as u16).unwrap();
        return match reply["retry_after"].as_u64() {
            Some(seconds) => (status, [("retry-after", seconds.to_string())]).into_response(),
            None => status.into_response(),
        };
    }
    if let Some(upload) = reply["unverified"].as_str() {
        return (
            StatusCode::ACCEPTED,
            Json(json!({"attempt_id":request["id"],"upload_id":upload})),
        )
            .into_response();
    }
    if let Some(status) = reply["provider_status"].as_u64() {
        return (
            StatusCode::BAD_GATEWAY,
            Json(
                json!({"attempt_id":request["id"],"provider_status":status,"code":reply["code"],
                "retryable":false,"retry_after_seconds":0}),
            ),
        )
            .into_response();
    }
    Json(json!({"attempt_id":request["id"],
        "upload_id":format!("upload-{}", request["object_id"].as_str().unwrap()),
        "sha256":reply["sha256"].as_str().unwrap_or(&"a".repeat(64)),"byte_length":reply["byte_length"].as_u64().unwrap_or(1024)}))
    .into_response()
}

async fn accept(
    State(state): State<Arc<Mutex<StateData>>>,
    bytes: Bytes,
) -> axum::response::Response {
    let Ok(validated) = ValidatedBatch::parse(&bytes) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let batch: Value = serde_json::from_slice(validated.bytes()).unwrap();
    let mut state = state.lock().await;
    let events = batch["events"].as_array().unwrap();
    let Some((checkpoint, changes)) = events.split_last() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !state.started
        || state.run.state != "running"
        || batch["fence"] != state.run.fence
        || batch["sequence"] != state.run.next_sequence
        || checkpoint["type"] != "checkpoint"
        || changes.iter().any(|event| event["type"] == "checkpoint")
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let mut sealed = false;
    for (index, event) in changes.iter().enumerate() {
        if event["type"] == "snapshot_complete" {
            if state.inventory == Some(false)
                || index + 1 != changes.len()
                || event["scan_id"] != state.run.scan_id
                || event["scope_revision"] != state.run.scope_revision
            {
                return StatusCode::BAD_REQUEST.into_response();
            }
            sealed = true;
        }
    }
    state.run.cursor = checkpoint["cursor"].clone();
    state.run.next_sequence += 1;
    if sealed {
        state.run.state = "sealed".into();
    }
    state.batches.push(batch.clone());
    Json(json!({"batch_id":batch["batch_id"],"sequence":batch["sequence"],"fence":batch["fence"],
        "sha256":"0".repeat(64),"changes":events.iter().filter_map(|e|e.get("change_id")).collect::<Vec<_>>()})).into_response()
}

async fn complete(
    State(state): State<Arc<Mutex<StateData>>>,
    Json(request): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let mut state = state.lock().await;
    if state.inventory == Some(true)
        || state.run.state != "running"
        || state.batches.is_empty()
        || request["fence"] != state.run.fence
        || request["next_sequence"] != state.run.next_sequence
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    state.run.state = "sealed".into();
    Ok(Json(json!({"state":"sealed"})))
}

pub fn of_object<'a>(events: &'a [Value], object: &str) -> Vec<&'a Value> {
    events
        .iter()
        .filter(|e| e["source"]["object_id"] == object)
        .collect()
}
