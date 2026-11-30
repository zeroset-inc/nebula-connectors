use std::{
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};

use nebula_connectors::control::{Credentials, Runtime};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "local-test-workload-credential-0123456789";

struct Server {
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Server {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let runtime = Runtime::new(Credentials {
            tokens: vec![TOKEN.to_owned()],
        })
        .unwrap();
        let task = tokio::spawn(async move {
            nebula_connectors::control::serve(listener, runtime, std::future::pending())
                .await
                .unwrap()
        });
        Self { address, task }
    }
    fn url(&self, provider: &str) -> String {
        format!(
            "http://{}/v1/providers/{provider}/webhook/verify",
            self.address
        )
    }
}

fn drive() -> Value {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../fixtures/webhooks-v1.json")).unwrap();
    cases
        .into_iter()
        .find(|c| c["name"] == "drive hint binds channel and resource")
        .unwrap()["request"]
        .clone()
}

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(4))
        .build()
        .unwrap()
}

struct ControlCredentials(PathBuf);

impl Drop for ControlCredentials {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct ControlProcess(Child);

impl Drop for ControlProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Local HTTP check of the address reported by the control executable"
)]
async fn control_executable_reports_its_ephemeral_address_and_bind_failure() {
    let credentials = ControlCredentials(
        std::env::temp_dir().join(format!("control-credentials-{}.json", uuid::Uuid::new_v4())),
    );
    std::fs::write(&credentials.0, json!({"tokens": [TOKEN]}).to_string()).unwrap();
    let start = |address: &str| {
        ControlProcess(
            Command::new(env!("CARGO_BIN_EXE_nebula-connector-control"))
                .env("CONNECTOR_CONTROL_CREDENTIALS_FILE", &credentials.0)
                .env("CONNECTOR_CONTROL_LISTEN", address)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    };
    let mut server = start("127.0.0.1:0");
    let stdout = server.0.stdout.take().unwrap();
    let announcement = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        line
    });
    let line = tokio::time::timeout(Duration::from_secs(5), announcement)
        .await
        .expect("control reports its bound address")
        .unwrap();
    let address: SocketAddr = line
        .trim_end()
        .strip_prefix("connector_control_listening ")
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    assert_ne!(address.port(), 0);
    let health = http()
        .get(format!("http://{address}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 204);

    let mut contender = start(&address.to_string());
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(status) = contender.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("contender exits on bind failure");
    assert_eq!(status.code(), Some(1));
    let error = std::io::read_to_string(contender.0.stderr.take().unwrap()).unwrap();
    assert_eq!(error.trim_end(), "connector_control_bind_failed");
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Local HTTP component test with a fixed response fixture and four-second client deadline"
)]
async fn rpc_requires_workload_identity_and_never_echoes_verification_material() {
    let server = Server::start().await;
    let client = http();
    let url = server.url("google_drive");
    let payload = drive();
    let denied = client.post(&url).json(&payload).send().await.unwrap();
    assert_eq!(denied.status(), 401);
    let allowed = client
        .post(&url)
        .bearer_auth(TOKEN)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(allowed.status(), 200);
    assert_eq!(allowed.headers()["cache-control"], "no-store");
    let body: Value = allowed.json().await.unwrap();
    assert_eq!(body["context"], payload["context"]);
    assert_eq!(body["outcome"]["events"][0]["kind"], "reconcile");
    assert!(!body.to_string().contains("fixture-secret"));
    assert!(body.get("verification").is_none());
    let corrupt = client
        .post(&url)
        .bearer_auth(TOKEN)
        .header("content-type", "application/json")
        .body("{\"context\":{},\"context\":{}}")
        .send()
        .await
        .unwrap();
    assert_eq!(corrupt.status(), 400);
    let oversized = client
        .post(&url)
        .bearer_auth(TOKEN)
        .header("content-type", "application/json")
        .body(" ".repeat((1 << 20) + 1))
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), 413);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::disallowed_methods,
    reason = "Local HTTP capacity test with fixed responses and four-second client deadline"
)]
async fn callback_storm_cannot_consume_another_providers_reserved_capacity() {
    const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
    const BAD_REQUEST: &[u8] = b"HTTP/1.1 400 ";
    let server = Server::start().await;
    let client = http();
    let headers = format!(
        "POST /v1/providers/slack/webhook/verify HTTP/1.1\r\n\
         Host: local\r\n\
         Authorization: Bearer {TOKEN}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: 1000\r\n\
         Expect: 100-continue\r\n\r\n"
    );
    let mut streams = tokio::time::timeout(Duration::from_secs(4), async {
        let mut streams = Vec::new();
        for _ in 0..8 {
            let mut stream = tokio::net::TcpStream::connect(server.address)
                .await
                .unwrap();
            stream.write_all(headers.as_bytes()).await.unwrap();
            streams.push(stream);
        }
        // The server acquires a callback permit before polling the request body.
        for stream in &mut streams {
            let mut reply = [0; CONTINUE.len()];
            stream.read_exact(&mut reply).await.unwrap();
            assert_eq!(reply.as_slice(), CONTINUE);
        }
        streams
    })
    .await
    .expect("all eight Slack callbacks reach their request bodies");
    let blocked = client
        .post(server.url("slack"))
        .bearer_auth(TOKEN)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 503);
    assert_eq!(blocked.headers()["retry-after"], "1");
    assert_eq!(
        blocked.json::<Value>().await.unwrap()["error"],
        "callback_capacity"
    );
    let other = client
        .post(server.url("google_drive"))
        .bearer_auth(TOKEN)
        .json(&drive())
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), 200);
    for stream in &mut streams {
        stream.write_all(&[b' '; 1000]).await.unwrap();
    }
    for mut stream in streams {
        let mut reply = [0; BAD_REQUEST.len()];
        tokio::time::timeout(Duration::from_secs(4), stream.read_exact(&mut reply))
            .await
            .expect("held callback responds after receiving its body")
            .unwrap();
        assert_eq!(reply.as_slice(), BAD_REQUEST);
    }
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Local discovery RPC test with bounded requests"
)]
async fn discovery_rpc_requires_identity_and_rejects_unknown_fields_versions_and_oversize() {
    let server = Server::start().await;
    let client = http();
    let url = format!(
        "http://{}/v1/providers/google_drive/discovery",
        server.address
    );
    let payload = json!({
        "context":{"version":1,"attempt_id":"attempt","tenant_id":"tenant","connection_id":"connection"},
        "parent":"","query":"","cursor":"","pages":0,"matched":0,"response":null
    });
    let response = client.post(&url).json(&payload).send().await.unwrap();
    assert_eq!(response.status(), 401);
    let response = client
        .post(&url)
        .bearer_auth(TOKEN)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["context"], payload["context"]);
    assert_eq!(body["operation"]["name"], "setup.folders.list");
    assert_eq!(body["operation"]["arguments"]["folder"], "root");
    for invalid in [
        {
            let mut value = payload.clone();
            value["context"]["version"] = 2.into();
            value
        },
        {
            let mut value = payload.clone();
            value["unexpected"] = true.into();
            value
        },
        {
            let mut value = payload.clone();
            value["pages"] = 5.into();
            value
        },
    ] {
        assert_eq!(
            client
                .post(&url)
                .bearer_auth(TOKEN)
                .json(&invalid)
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
    }
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(TOKEN)
            .header("content-type", "application/json")
            .body("{\"parent\":\"\",\"parent\":\"other\"}")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let oversized = " ".repeat(nebula_connectors::discovery::MAX_RPC_BYTES + 1);
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(TOKEN)
            .header("content-type", "application/json")
            .body(oversized)
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "Local bounded discovery RPC verifies the catalog-sized body path"
)]
async fn discovery_rpc_accepts_a_catalog_sized_github_body() {
    let server = Server::start().await;
    let client = http();
    let body = json!([{"full_name":"owner/repository","description":"x".repeat((1<<20)+1)}]);
    let request = json!({"context":{"version":1,"attempt_id":"attempt","tenant_id":"tenant","connection_id":"connection"},"parent":"","query":"","cursor":"","pages":0,"matched":0,"response":body});
    let response = client
        .post(format!(
            "http://{}/v1/providers/github/discovery",
            server.address
        ))
        .bearer_auth(TOKEN)
        .json(&request)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["page"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(body["page"]["items"][0]["id"], "owner/repository");
}
