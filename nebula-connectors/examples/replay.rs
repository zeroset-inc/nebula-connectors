//! Run the real adapter and HTTP SDK against a scripted local service.
#[path = "../tests/common/mod.rs"]
mod common;
#[path = "../src/bin/runner/registry.rs"]
mod registry;

use std::{collections::HashMap, env, ffi::OsString, fs, time::Duration};

use common::Server;
use nebula_connector_sdk::runner;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scenario {
    provider: String,
    authority: String,
    scope: Value,
    #[serde(default)]
    config: Option<Value>,
    recurring: Option<bool>,
    steps: Vec<Step>,
    #[serde(default)]
    transfers: HashMap<String, Value>,
    #[serde(default)]
    eligibility: HashMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    operation: String,
    arguments: Value,
    reply: Value,
}

#[cfg(unix)]
async fn launch(command: &[OsString], config: Value) -> Result<(), String> {
    use std::{
        io::Write,
        os::unix::fs::OpenOptionsExt,
        process::{Child, Command, Stdio},
    };

    struct RunFile(std::path::PathBuf);
    impl Drop for RunFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.0);
        }
    }

    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let path = env::temp_dir().join(format!("nebula-{}.json", uuid::Uuid::new_v4()));
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| e.to_string())?;
    let config_file = RunFile(path);
    write!(file, "{config}").map_err(|e| e.to_string())?;
    drop(file);
    let child = Command::new(&command[0])
        .args(&command[1..])
        .env("CONNECTOR_RUN_FILE", &config_file.0)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .map_err(|e| format!("launch failed: {e}"))?;
    let mut process = Process(child);
    loop {
        if let Some(status) = process.0.try_wait().map_err(|e| e.to_string())? {
            if status.success() {
                return Ok(());
            }
            return Err(format!("connector exited with {status}"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(not(unix))]
async fn launch(_: &[OsString], _: Value) -> Result<(), String> {
    Err("external commands require a Unix host".into())
}

async fn execute(
    scenario: Scenario,
    previous: Option<Value>,
    live: bool,
    command: &[OsString],
) -> Result<Value, String> {
    let Scenario {
        provider,
        authority,
        scope,
        config,
        recurring,
        steps,
        transfers,
        eligibility,
    } = scenario;
    let config = config.unwrap_or_else(|| json!({}));
    let recurring = recurring.unwrap_or(true);
    let connection = json!({
        "recurring":recurring,
        "provider":provider, "authority":authority, "scope":scope, "config":config
    });
    let inventory = previous.is_none();
    let mut replies = Vec::new();
    let mut expected = Vec::new();
    for step in steps {
        replies.push(step.reply);
        expected.push((step.operation, step.arguments));
    }
    let server = Server::start_as(&provider, &authority, replies, scope).await;
    server.configure(config, recurring, live).await;
    for (file, reply) in transfers {
        server.transfer_for(&file, reply).await;
    }
    for (file, decision) in eligibility {
        server.eligibility_for(&file, decision).await;
    }
    if let Some(last) = previous {
        if last["connection"] != connection || !last["checkpoint"].is_object() {
            return Err("previous result must have the same connection and a checkpoint".into());
        }
        server.resume_from(last["checkpoint"].clone()).await;
    }
    let timeout = Duration::from_secs(if live { 600 } else { 30 });
    let run = tokio::time::timeout(timeout, async {
        if command.is_empty() {
            let adapter = registry::connector(&provider).ok_or("unknown provider")?;
            runner::run(adapter, server.client(), "run", "scan", inventory)
                .await
                .map_err(|error| error.to_string())
        } else {
            launch(command, server.launch_config(inventory).await).await?;
            server.finished().await
        }
    })
    .await;
    let actual = server.operations().await;
    for (index, (want, got)) in expected.iter().zip(&actual).enumerate() {
        if want != got {
            return Err(format!(
                "step {}: expected {} {}, received {} {}",
                index + 1,
                want.0,
                want.1,
                got.0,
                got.1
            ));
        }
    }
    if !live && actual.len() > expected.len() {
        return Err(format!("unexpected operation {}", actual[expected.len()].0));
    }
    let run = run
        .map_err(|_| "connector run timed out")?
        .map_err(|error| format!("after {} requests: {error}", actual.len()))?;
    if actual.len() < expected.len() {
        return Err(format!("unused step {}", actual.len() + 1));
    }
    Ok(json!({
        "connection":connection,
        "state":run.state,
        "checkpoint":run.cursor,
        "events":server.events().await,
        "operations":actual,
        "transfers":server.transfer_requests().await,
        "eligibility":server.eligibility_requests().await
    }))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let (options, command) = match args.iter().position(|arg| arg == "--") {
        Some(i) if i + 1 == args.len() => return Err("missing connector command".into()),
        Some(i) => (&args[..i], &args[i + 1..]),
        None => (args.as_slice(), &[][..]),
    };
    let previous = match options {
        [_] => None,
        [_, flag, path] if flag == "--incremental" => Some(fs::read(path)?),
        _ => return Err("replay FILE [--incremental RESULT] [-- COMMAND...]".into()),
    };
    let previous = previous
        .as_deref()
        .map(serde_json::from_slice)
        .transpose()?;
    let live = args[0] == "--pipe";
    let scenario = if live {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        serde_json::from_str(&line)?
    } else {
        serde_json::from_slice(&fs::read(&args[0])?)?
    };
    let result = execute(scenario, previous, live, command).await?;
    println!("{result}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn replay(scenario: Scenario, previous: Option<Value>) -> Result<Value, String> {
        execute(scenario, previous, false, &[]).await
    }

    fn github() -> Scenario {
        serde_json::from_str(include_str!("github.json")).unwrap()
    }

    #[tokio::test]
    async fn local_service_renews_the_run() {
        let server = Server::start("github", vec![], github().scope).await;
        let client = server.client();
        let run = client.begin("run", "scan", true).await.unwrap();
        let lease = client.renew(&run).await.unwrap();
        assert_eq!(lease.lease_remaining_ms, run.lease_remaining_ms);
    }

    #[tokio::test]
    async fn renders_issue_and_seals_inventory() {
        let result = replay(github(), None).await.unwrap();
        assert_eq!(result["state"], "sealed");
        let events = result["events"].as_array().unwrap();
        assert_eq!(events[1]["type"], "upsert");
        let text = events[1]["content"]["text"].as_str().unwrap();
        assert!(text.contains("Fix login"));
        assert!(text.contains("Users see a 500."));
        assert_eq!(events.last().unwrap()["cursor"], result["checkpoint"]);
    }

    #[tokio::test]
    async fn one_off_inventory_accepts_an_upper_time_bound() {
        let mut scenario = github();
        scenario.recurring = Some(false);
        scenario.scope["modified"] = json!({"from_ms":10,"to_ms":20});
        let result = replay(scenario, None).await.unwrap();
        assert_eq!(result["state"], "sealed");
        assert_eq!(result["events"][0]["outcome"], "skipped");
    }

    #[tokio::test]
    async fn rejects_wrong_arguments_and_unused_replies() {
        let mut scenario = github();
        scenario.steps[1].arguments["page"] = json!("2");
        let error = replay(scenario, None).await.unwrap_err();
        assert!(error.contains("step 2"));
        let mut scenario = github();
        scenario.steps.push(github().steps.remove(0));
        assert_eq!(replay(scenario, None).await.unwrap_err(), "unused step 3");
    }

    #[tokio::test]
    async fn continues_dropbox_from_inventory_checkpoint() {
        let full = serde_json::from_str(include_str!("dropbox.json")).unwrap();
        let changes = serde_json::from_str(include_str!("changes.json")).unwrap();
        let first = replay(full, None).await.unwrap();
        let next = replay(changes, Some(first.clone())).await.unwrap();
        assert_ne!(next["checkpoint"], first["checkpoint"]);
        assert_eq!(next["state"], "sealed");
        assert_eq!(next["events"].as_array().unwrap().len(), 1);
        assert_eq!(next["events"][0]["type"], "checkpoint");
        assert!(replay(github(), Some(first)).await.is_err());
    }
}
