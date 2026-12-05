#[path = "credentials.rs"]
mod credentials;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use credentials::{CredentialFile, Credentials, Pairing};
use nebula_connector_sdk::{
    Client,
    connector::{EffectiveSpecification, effective_specification},
    runner,
    scope::Recursion,
};
use reqwest::{
    Client as HttpClient, Url,
    header::{HeaderMap, HeaderValue},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{task::JoinSet, time::Instant};
use zeroize::{Zeroize, Zeroizing};

const USAGE: &str = "usage: nebula-connector pair --endpoint URL [--state-file PATH] [--label LABEL] | serve [--state-file PATH]";
const WORK_LIMIT: usize = 4;

pub async fn execute(command: &str, args: Vec<String>) -> Result<(), String> {
    let (mut endpoint, mut state_path, mut label) = (None, None, None);
    let mut args = args.into_iter();
    while let Some(flag) = args.next() {
        let value = args.next().ok_or(USAGE)?;
        match flag.as_str() {
            "--endpoint" if command == "pair" && endpoint.is_none() => endpoint = Some(value),
            "--state-file" if state_path.is_none() => state_path = Some(PathBuf::from(value)),
            "--label" if command == "pair" && label.is_none() => label = Some(value),
            _ => return Err(USAGE.into()),
        }
    }
    let path = state_path
        .or_else(|| {
            std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".nebula-connector/runner.json"))
        })
        .ok_or(USAGE)?;
    let file = CredentialFile::open(path)?;
    if command == "pair" {
        let endpoint = endpoint.ok_or(USAGE)?;
        let transport = Transport::new(&endpoint)?;
        let mut state = match file.read()? {
            Some(state) if state.endpoint != endpoint => {
                return Err("runner_endpoint_mismatch".into());
            }
            Some(state) => state,
            None => Credentials {
                endpoint,
                runner_id: None,
                secret: new_secret(),
                pending_secret: None,
                pairing: None,
            },
        };
        if state.runner_id.is_some() {
            println!("runner_already_paired");
            return Ok(());
        }
        if state.pairing.as_ref().is_none_or(|p| p.expires_at <= now()) {
            let label = label.unwrap_or_else(|| "Nebula runner".into());
            let response=transport.request("v1/runner-pairings",None,&json!({"label":label,"version":env!("CARGO_PKG_VERSION"),"providers":super::PROVIDERS})).await.map_err(|e|e.code)?;
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Started {
                pairing_id: String,
                user_code: String,
                verification_uri: Option<String>,
                expires_in: u64,
                interval: u64,
            }
            let start: Started = decode(response)?;
            if start.interval == 0 || start.interval > start.expires_in {
                return Err("runner_response_invalid".into());
            }
            state.pairing = Some(Pairing {
                pairing_id: start.pairing_id,
                user_code: start.user_code,
                verification_uri: start.verification_uri,
                expires_at: now()
                    .checked_add(start.expires_in)
                    .ok_or("runner_response_invalid")?,
                interval: start.interval,
            });
            file.save(&state)?;
        }
        let pairing = state.pairing.as_ref().unwrap();
        println!(
            "Approve code {} at {}",
            pairing.user_code,
            pairing
                .verification_uri
                .as_deref()
                .unwrap_or(&state.endpoint)
        );
        loop {
            let pairing = state.pairing.as_ref().unwrap();
            if now() >= pairing.expires_at {
                return Err("runner_pairing_expired".into());
            }
            let response = transport
                .request(
                    &format!("v1/runner-pairings/{}/token", segment(&pairing.pairing_id)?),
                    None,
                    &json!({"secret":state.secret}),
                )
                .await;
            match response {
                Ok(value) if value.get("status").and_then(Value::as_str) == Some("pending") => {}
                Ok(value) => {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Delivered {
                        runner_id: String,
                    }
                    state.runner_id = Some(decode::<Delivered>(value)?.runner_id);
                    state.pairing = None;
                    file.save(&state)?;
                    println!("runner_paired");
                    return Ok(());
                }
                Err(error) if error.retryable => {}
                Err(error) => return Err(error.code),
            }
            tokio::time::sleep(Duration::from_secs(pairing.interval)).await;
        }
    }
    let mut state = file.read()?.ok_or("runner_not_paired")?;
    let runner_id = state.runner_id.clone().ok_or("runner_not_paired")?;
    let transport = Transport::new(&state.endpoint)?;
    let mut poll = WorkPoll::new(
        super::PROVIDERS
            .iter()
            .filter_map(|provider| super::connector(provider).ok())
            .map(effective_specification),
    );
    let mut access = Zeroizing::new(String::new());
    let mut expires = Instant::now();
    let mut tasks = JoinSet::new();
    loop {
        while let Some(result) = tasks.try_join_next() {
            report(result);
        }
        if Instant::now() >= expires {
            if state.pending_secret.is_none() {
                state.pending_secret = Some(new_secret());
                file.save(&state)?;
            }
            let started = Instant::now();
            match transport
                .request(
                    "v1/runner-tokens",
                    None,
                    &json!({"runner_id":runner_id,"secret":state.secret,"replacement_secret":state.pending_secret}),
                )
                .await
            {
                Ok(value) => {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Token {
                        access_token: String,
                        expires_in: u64,
                    }
                    let mut token: Token = decode(value)?;
                    if token.expires_in > 300 {
                        return Err("runner_response_invalid".into());
                    }
                    state.secret.zeroize();
                    state.secret = state.pending_secret.take().unwrap();
                    file.save(&state)?;
                    *access = std::mem::take(&mut token.access_token);
                    expires = started + Duration::from_secs(token.expires_in.saturating_sub(40));
                    if Instant::now() >= expires {
                        continue;
                    }
                }
                Err(error) if error.retryable => {
                    tokio::time::sleep(error.retry_after).await;
                    continue;
                }
                Err(error) => return Err(error.code),
            }
        }
        let path = format!("v1/runners/{}/work", segment(&runner_id)?);
        let reply = poll
            .send(&transport, &path, &access, WORK_LIMIT - tasks.len())
            .await;
        match reply {
            Ok(assignments) => {
                for assignment in assignments {
                    let endpoint = state.endpoint.clone();
                    tasks.spawn(async move { assignment.run(&endpoint).await });
                }
            }
            Err(error) if error.retryable => tokio::time::sleep(error.retry_after).await,
            Err(error) if error.unauthorized => {
                expires = Instant::now();
            }
            Err(error) => return Err(error.code),
        }
    }
}
/// Services and runners decode work polls and replies strictly, so a poll
/// carries the optional fields only while the service's latest work reply
/// lists them in `Runner-Poll-Fields`.
struct WorkPoll {
    providers: Vec<String>,
    cursor_versions: BTreeMap<String, u32>,
    incremental_providers: BTreeSet<String>,
    recursion: BTreeMap<String, Recursion>,
    fields: PollFields,
    lists_recursion: bool,
}
enum PollFields {
    Unknown,
    Rejected {
        failure: Failure,
        carried_recursion: bool,
    },
    Unlisted,
    Listed,
}
impl WorkPoll {
    fn new(specifications: impl IntoIterator<Item = EffectiveSpecification>) -> Self {
        let mut poll = Self {
            providers: Vec::new(),
            cursor_versions: BTreeMap::new(),
            incremental_providers: BTreeSet::new(),
            recursion: BTreeMap::new(),
            fields: PollFields::Unknown,
            lists_recursion: false,
        };
        for specification in specifications {
            if specification.capabilities.incremental {
                poll.incremental_providers
                    .insert(specification.provider.clone());
            }
            poll.recursion.insert(
                specification.provider.clone(),
                specification.capabilities.recursion,
            );
            poll.cursor_versions
                .insert(specification.provider.clone(), specification.cursor_version);
            poll.providers.push(specification.provider);
        }
        poll
    }
    async fn send(
        &mut self,
        transport: &Transport,
        path: &str,
        access: &str,
        free: usize,
    ) -> Result<Vec<Assignment>, Failure> {
        // A poll without cursor versions counts as version 1 for every
        // provider, so claim nothing until the service says whether it
        // accepts them.
        let (limit, wait_seconds) = match self.fields {
            PollFields::Unknown | PollFields::Rejected { .. } => (0, 0),
            PollFields::Unlisted | PollFields::Listed => (free, 30),
        };
        let mut body = json!({"protocol_version":1,"version":env!("CARGO_PKG_VERSION"),"providers":self.providers,"limit":limit,"wait_seconds":wait_seconds});
        let carries_fields = matches!(self.fields, PollFields::Listed);
        let carries_recursion = carries_fields && self.lists_recursion;
        if carries_fields {
            body["cursor_versions"] = json!(self.cursor_versions);
            body["incremental_providers"] = json!(self.incremental_providers);
        }
        if carries_recursion {
            body["recursion"] = json!(self.recursion);
        }
        let (headers, value) = match transport.exchange(path, Some(access), &body).await {
            Ok(reply) => reply,
            Err(failure) if carries_fields && failure.bad_request => {
                self.fields = PollFields::Rejected {
                    failure: failure.clone(),
                    carried_recursion: carries_recursion,
                };
                return Err(Failure {
                    retryable: true,
                    ..failure
                });
            }
            Err(failure) => return Err(failure),
        };
        let listed = |name: &str| {
            headers
                .get_all("Runner-Poll-Fields")
                .iter()
                .filter_map(|fields| fields.to_str().ok())
                .flat_map(|fields| fields.split(','))
                .any(|field| field.trim() == name)
        };
        let lists_fields = listed("cursor_versions") && listed("incremental_providers");
        self.lists_recursion = lists_fields && listed("recursion");
        let previous = std::mem::replace(
            &mut self.fields,
            if lists_fields {
                PollFields::Listed
            } else {
                PollFields::Unlisted
            },
        );
        // A service rolled back to a version without some fields stops listing
        // them; one that still lists every field the rejected poll carried
        // rejected this runner's report.
        if let PollFields::Rejected {
            failure,
            carried_recursion,
        } = previous
            && lists_fields
            && (self.lists_recursion || !carried_recursion)
        {
            return Err(failure);
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Work {
            assignments: Vec<Assignment>,
        }
        match serde_json::from_value::<Work>(value) {
            Ok(work) if work.assignments.len() <= limit => Ok(work.assignments),
            _ => Err(Failure::response_invalid()),
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    workspace_id: String,
    collection_id: String,
    connection_id: String,
    run_id: String,
    scan_id: String,
    complete_inventory: bool,
    reason: String,
    run_token: String,
}
impl Drop for Assignment {
    fn drop(&mut self) {
        self.run_token.zeroize();
    }
}
impl Assignment {
    async fn run(self, endpoint: &str) -> Result<(), String> {
        if self.reason != "triggered" {
            return Err("runner_assignment_invalid".into());
        }
        let client = Client::new(
            endpoint,
            &self.workspace_id,
            &self.collection_id,
            &self.connection_id,
            &self.run_token,
        )
        .map_err(|e| e.to_string())?;
        let connection = client.connection().await.map_err(|e| e.to_string())?;
        let connector = super::connector(&connection.provider)?;
        let completed = runner::run(
            connector,
            client,
            &self.run_id,
            &self.scan_id,
            self.complete_inventory,
        )
        .await
        .map_err(|e| e.to_string())?;
        println!(
            "{}",
            json!({"run_id":completed.id,"scan_id":completed.scan_id,"state":completed.state})
        );
        Ok(())
    }
}
fn report(result: Result<Result<(), String>, tokio::task::JoinError>) {
    match result {
        Ok(Ok(())) => {}
        Ok(Err(code)) => eprintln!("{code}"),
        Err(_) => eprintln!("runner_task_failed"),
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn segment(value: &str) -> Result<&str, String> {
    if value.is_empty()
        || value.len() > 256
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err("runner_response_invalid".into());
    }
    Ok(value)
}
fn new_secret() -> String {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    let value = format!("nrs_{}", URL_SAFE_NO_PAD.encode(bytes));
    bytes.zeroize();
    value
}
fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, String> {
    serde_json::from_value(value).map_err(|_| "runner_response_invalid".into())
}
#[derive(Clone)]
struct Failure {
    code: String,
    retryable: bool,
    unauthorized: bool,
    bad_request: bool,
    retry_after: Duration,
}
impl Failure {
    fn transport() -> Self {
        Self {
            code: "runner_transport_failed".into(),
            retryable: true,
            unauthorized: false,
            bad_request: false,
            retry_after: Duration::from_secs(5),
        }
    }
    fn response_invalid() -> Self {
        Self {
            code: "runner_response_invalid".into(),
            retryable: false,
            unauthorized: false,
            bad_request: false,
            retry_after: Duration::ZERO,
        }
    }
}
struct Transport {
    http: HttpClient,
    base: Url,
}
impl Transport {
    fn new(endpoint: &str) -> Result<Self, String> {
        Client::new(
            endpoint,
            "validation",
            "validation",
            "validation",
            "validation",
        )
        .map_err(|_| "runner_endpoint_invalid")?;
        let mut base = Url::parse(endpoint).map_err(|_| "runner_endpoint_invalid")?;
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        let http = HttpClient::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(45))
            .build()
            .map_err(|_| "runner_transport_failed")?;
        Ok(Self { http, base })
    }
    async fn request(
        &self,
        path: &str,
        token: Option<&str>,
        body: &Value,
    ) -> Result<Value, Failure> {
        Ok(self.exchange(path, token, body).await?.1)
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "Audited transport: serial control requests, bounded timeout and response bytes; redirects disabled"
    )]
    async fn exchange(
        &self,
        path: &str,
        token: Option<&str>,
        body: &Value,
    ) -> Result<(HeaderMap, Value), Failure> {
        let url = self.base.join(path).map_err(|_| Failure::transport())?;
        let mut request = self.http.post(url).json(body);
        if let Some(token) = token {
            let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| Failure::transport())?;
            header.set_sensitive(true);
            request = request.header("Authorization", header);
        }
        let mut response = request.send().await.map_err(|_| Failure::transport())?;
        let status = response.status();
        if !status.is_success() {
            return Err(Failure {
                code: format!("runner_request_rejected_{}", status.as_u16()),
                retryable: status.is_server_error() || status.as_u16() == 429,
                unauthorized: matches!(status.as_u16(), 401 | 403),
                bad_request: status.as_u16() == 400,
                retry_after: Duration::from_secs(
                    response
                        .headers()
                        .get("Retry-After")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or(5)
                        .clamp(1, 60),
                ),
            });
        }
        let headers = response.headers().clone();
        let mut bytes = Zeroizing::new(Vec::new());
        while let Some(chunk) = response.chunk().await.map_err(|_| Failure::transport())? {
            if bytes.len() + chunk.len() > 65536 {
                return Err(Failure::response_invalid());
            }
            bytes.extend_from_slice(&chunk);
        }
        let value = serde_json::from_slice(&bytes).map_err(|_| Failure::response_invalid())?;
        Ok((headers, value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::State,
        http::StatusCode,
        response::{IntoResponse, Response},
        routing::post,
    };
    use std::sync::{Arc, Mutex};

    const BOTH: &str = "cursor_versions,incremental_providers";
    const REJECTED: &str = "runner_request_rejected_400";

    #[derive(Clone, Copy)]
    enum Reply {
        Listing(&'static str),
        Plain,
        Rejected,
        Unavailable,
    }
    #[derive(Debug, PartialEq)]
    enum Outcome {
        Polled,
        Retry,
        Exit(String),
    }
    #[derive(Clone)]
    struct Service {
        received: Arc<Mutex<Vec<Value>>>,
        replies: Arc<Vec<Reply>>,
    }
    async fn work(State(service): State<Service>, Json(body): Json<Value>) -> Response {
        let mut received = service.received.lock().unwrap();
        received.push(body);
        let assignments = Json(json!({"assignments":[]}));
        match service.replies[received.len() - 1] {
            Reply::Listing(fields) => {
                ([("Runner-Poll-Fields", fields)], assignments).into_response()
            }
            Reply::Plain => assignments.into_response(),
            Reply::Rejected => {
                (StatusCode::BAD_REQUEST, Json(json!({"code":"invalid"}))).into_response()
            }
            Reply::Unavailable => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    }
    fn specification(
        provider: &str,
        cursor_version: u32,
        incremental: bool,
    ) -> EffectiveSpecification {
        let mut specification = effective_specification(super::super::connector(provider).unwrap());
        specification.cursor_version = cursor_version;
        specification.capabilities.incremental = incremental;
        specification
    }
    async fn send_polls(
        specifications: Vec<EffectiveSpecification>,
        replies: &[Reply],
    ) -> Vec<(Value, Outcome)> {
        let service = Service {
            received: Arc::default(),
            replies: Arc::new(replies.to_vec()),
        };
        let router = Router::new()
            .route("/v1/runners/{runner}/work", post(work))
            .with_state(service.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport =
            Transport::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let mut poll = WorkPoll::new(specifications);
        let mut outcomes = Vec::new();
        for _ in replies {
            outcomes.push(
                match poll
                    .send(&transport, "v1/runners/runner_one/work", "nra_poll", 4)
                    .await
                {
                    Ok(assignments) if assignments.is_empty() => Outcome::Polled,
                    Ok(_) => panic!("the stub assigns no work"),
                    Err(failure) if failure.retryable => Outcome::Retry,
                    Err(failure) => Outcome::Exit(failure.code),
                },
            );
        }
        server.abort();
        let mut received = service.received.lock().unwrap().clone();
        for body in &mut received {
            let fields = body.as_object_mut().unwrap();
            assert_eq!(fields.remove("protocol_version"), Some(json!(1)));
            assert!(fields.remove("version").is_some());
        }
        received.into_iter().zip(outcomes).collect()
    }

    #[tokio::test]
    async fn cursor_versions_are_sent_only_while_the_service_lists_both_fields() {
        let polls = send_polls(
            vec![
                specification("teams", 2, true),
                specification("outlook", 2, true),
                specification("slack", 1, false),
            ],
            &[
                Reply::Listing("future_field, cursor_versions,incremental_providers"),
                Reply::Listing(BOTH),
                Reply::Plain,
                Reply::Plain,
            ],
        )
        .await;
        let providers = json!(["teams", "outlook", "slack"]);
        let probe = json!({"providers":providers,"limit":0,"wait_seconds":0});
        let plain = json!({"providers":providers,"limit":4,"wait_seconds":30});
        let negotiated = json!({"providers":providers,"limit":4,"wait_seconds":30,
            "cursor_versions":{"outlook":2,"slack":1,"teams":2},"incremental_providers":["outlook","teams"]});
        assert_eq!(
            polls,
            [
                (probe, Outcome::Polled),
                (negotiated.clone(), Outcome::Polled),
                (negotiated, Outcome::Polled),
                (plain, Outcome::Polled),
            ]
        );
    }

    #[tokio::test]
    async fn services_that_do_not_list_both_fields_never_receive_them() {
        let polls = send_polls(
            vec![specification("outlook", 2, true)],
            &[
                Reply::Plain,
                Reply::Listing("cursor_versions"),
                Reply::Listing("incremental_providers"),
                Reply::Plain,
            ],
        )
        .await;
        let (probe, plain, _) = outlook_polls();
        assert_eq!(
            polls,
            [
                (probe, Outcome::Polled),
                (plain.clone(), Outcome::Polled),
                (plain.clone(), Outcome::Polled),
                (plain, Outcome::Polled),
            ]
        );
    }

    fn outlook_polls() -> (Value, Value, Value) {
        (
            json!({"providers":["outlook"],"limit":0,"wait_seconds":0}),
            json!({"providers":["outlook"],"limit":4,"wait_seconds":30}),
            json!({"providers":["outlook"],"limit":4,"wait_seconds":30,
                "cursor_versions":{"outlook":2},"incremental_providers":["outlook"]}),
        )
    }

    #[tokio::test]
    async fn a_service_that_stops_listing_the_fields_after_rejecting_them_is_polled_without_them() {
        let (probe, plain, negotiated) = outlook_polls();
        let polls = send_polls(
            vec![specification("outlook", 2, true)],
            &[
                Reply::Listing(BOTH),
                Reply::Rejected,
                Reply::Plain,
                Reply::Plain,
                Reply::Rejected,
            ],
        )
        .await;
        assert_eq!(
            polls,
            [
                (probe.clone(), Outcome::Polled),
                (negotiated, Outcome::Retry),
                (probe, Outcome::Polled),
                (plain.clone(), Outcome::Polled),
                (plain, Outcome::Exit(REJECTED.into())),
            ]
        );
    }

    #[tokio::test]
    async fn a_service_that_still_lists_the_fields_after_rejecting_them_stops_the_runner() {
        let (probe, _, negotiated) = outlook_polls();
        let still_listed = send_polls(
            vec![specification("outlook", 2, true)],
            &[
                Reply::Listing(BOTH),
                Reply::Rejected,
                Reply::Unavailable,
                Reply::Listing(BOTH),
            ],
        )
        .await;
        assert_eq!(
            still_listed,
            [
                (probe.clone(), Outcome::Polled),
                (negotiated.clone(), Outcome::Retry),
                (probe.clone(), Outcome::Retry),
                (probe.clone(), Outcome::Exit(REJECTED.into())),
            ]
        );
        let probe_rejected = send_polls(
            vec![specification("outlook", 2, true)],
            &[Reply::Listing(BOTH), Reply::Rejected, Reply::Rejected],
        )
        .await;
        assert_eq!(
            probe_rejected,
            [
                (probe.clone(), Outcome::Polled),
                (negotiated, Outcome::Retry),
                (probe, Outcome::Exit(REJECTED.into())),
            ]
        );
    }
}
