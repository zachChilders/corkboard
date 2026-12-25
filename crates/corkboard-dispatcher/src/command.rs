//! Wake adapter that starts an agent as a local process.
//!
//! The command runs without a shell and receives the [`WakeRequest`] as JSON on
//! stdin. A wakeup is accepted once the process starts; the dispatcher does not
//! wait for the run to finish. Each agent has at most one process at a time:
//! wakeups that arrive during a run are merged into one follow-up run.
//!
//! The process's output is stored as the agent's transcript and echoed to the
//! dispatcher's own stdout and stderr.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::PgPool;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};

use crate::config::AgentCommand;
use crate::error::DispatchError;
use crate::output::{Stream, Transcript};
use crate::wake::{WakeAdapter, WakeRequest};

/// How long to wait for trailing output after the process exits. A background
/// process it left behind can hold the pipes open indefinitely.
const OUTPUT_GRACE: Duration = Duration::from_secs(2);

/// Dispatcher settings and secrets that agent processes must not inherit.
const WITHHELD_ENV: [&str; 5] = [
    "DATABASE_URL",
    "CORKBOARD_OPERATOR_CREDENTIAL",
    "CORKBOARD_CREDENTIAL",
    "CORKBOARD_WAKE_WEBHOOKS",
    "CORKBOARD_WAKE_COMMANDS",
];

/// Run each wakeup as the agent's local command.
#[derive(Clone)]
pub struct CommandWakeAdapter {
    commands: Arc<HashMap<String, AgentCommand>>,
    /// Agents with a live process, and the wakeup waiting for it to exit.
    running: Arc<Mutex<HashMap<String, Option<WakeRequest>>>>,
    /// Where transcripts are stored, if anywhere.
    pool: Option<PgPool>,
}

impl CommandWakeAdapter {
    /// Build an adapter from the operator-supplied per-agent command map.
    pub fn new(commands: HashMap<String, AgentCommand>) -> Self {
        Self {
            commands: Arc::new(commands),
            running: Arc::default(),
            pool: None,
        }
    }

    /// Store each agent's output in `agent_output`.
    pub fn with_transcripts(mut self, pool: PgPool) -> Self {
        self.pool = Some(pool);
        self
    }

    fn transcript(&self, agent_id: &str) -> Transcript {
        Transcript::new(self.pool.clone(), agent_id, &self.commands[agent_id])
    }

    /// True when `agent_id` has a configured command.
    pub fn handles(&self, agent_id: &str) -> bool {
        self.commands.contains_key(agent_id)
    }

    fn spawn(&self, agent_id: &str) -> Result<Child, DispatchError> {
        let Some(target) = self.commands.get(agent_id) else {
            return Err(DispatchError::Wake(format!(
                "no wake command configured for agent {agent_id}"
            )));
        };
        let Some((program, args)) = target.command.split_first() else {
            return Err(DispatchError::Wake(format!(
                "empty wake command for agent {agent_id}"
            )));
        };

        let mut command = Command::new(program);
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for name in WITHHELD_ENV {
            command.env_remove(name);
        }
        command.envs(&target.env);
        if let Some(cwd) = &target.cwd {
            command.current_dir(cwd);
        }
        command.spawn().map_err(|error| {
            DispatchError::Wake(format!("start wake command for {agent_id}: {error}"))
        })
    }

    async fn supervise(self, mut child: Child, mut request: WakeRequest) {
        loop {
            let agent_id = request.agent_id.clone();
            let transcript = self.transcript(&agent_id);
            finish(child, &request, &transcript).await;

            let spawned = {
                let mut running = self.running.lock().expect("running agents lock");
                let Some(next) = running.get_mut(&agent_id).and_then(Option::take) else {
                    running.remove(&agent_id);
                    return;
                };
                request = next;
                let spawned = self.spawn(&agent_id);
                if spawned.is_err() {
                    running.remove(&agent_id);
                }
                spawned
            };
            child = match spawned {
                Ok(child) => child,
                Err(error) => {
                    eprintln!("corkboard-dispatcher: {error}");
                    transcript.status(error.to_string()).await;
                    return;
                }
            };
        }
    }
}

impl WakeAdapter for CommandWakeAdapter {
    async fn wake(&self, request: &WakeRequest) -> Result<(), DispatchError> {
        let mut running = self.running.lock().expect("running agents lock");
        if let Some(queued) = running.get_mut(&request.agent_id) {
            match queued {
                Some(queued) => merge(queued, request),
                None => *queued = Some(request.clone()),
            }
            return Ok(());
        }

        let child = self.spawn(&request.agent_id)?;
        running.insert(request.agent_id.clone(), None);
        tokio::spawn(self.clone().supervise(child, request.clone()));
        Ok(())
    }
}

/// Send the wakeup on stdin, record output, and wait for the process to exit.
async fn finish(mut child: Child, request: &WakeRequest, transcript: &Transcript) {
    transcript.status("run started").await;
    // Read before writing stdin so a full pipe cannot stall either side.
    let stdout = child
        .stdout
        .take()
        .map(|pipe| tokio::spawn(transcript.clone().capture(pipe, Stream::Stdout)));
    let stderr = child
        .stderr
        .take()
        .map(|pipe| tokio::spawn(transcript.clone().capture(pipe, Stream::Stderr)));

    if let Some(mut stdin) = child.stdin.take() {
        match serde_json::to_vec(request) {
            // A command is free to ignore stdin, so a closed pipe is not a failure.
            Ok(body) => drop(stdin.write_all(&body).await),
            Err(error) => eprintln!("corkboard-dispatcher: serialize wakeup: {error}"),
        }
    }
    let outcome = match child.wait().await {
        Ok(status) if status.success() => "run finished".to_owned(),
        Ok(status) => {
            eprintln!(
                "corkboard-dispatcher: wake command for {} exited with {status}",
                request.agent_id
            );
            format!("run failed: {status}")
        }
        Err(error) => {
            eprintln!(
                "corkboard-dispatcher: wait for wake command for {}: {error}",
                request.agent_id
            );
            format!("run lost: {error}")
        }
    };
    // Past the grace period the readers are detached, not stopped.
    let _ = tokio::time::timeout(OUTPUT_GRACE, async {
        for reader in [stdout, stderr].into_iter().flatten() {
            let _ = reader.await;
        }
    })
    .await;
    transcript.status(outcome).await;
    transcript.prune().await;
}

fn merge(into: &mut WakeRequest, from: &WakeRequest) {
    into.thread_ids.extend_from_slice(&from.thread_ids);
    into.thread_ids.sort();
    into.thread_ids.dedup();
    into.event_ids.extend_from_slice(&from.event_ids);
    into.event_ids.sort();
    into.event_ids.dedup();
    into.prompts.extend_from_slice(&from.prompts);
}

#[cfg(all(test, unix))]
mod tests {
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use uuid::Uuid;

    use super::*;

    fn scratch_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("corkboard-wake-{}", Uuid::new_v4()));
        std::fs::create_dir(&dir).expect("create scratch dir");
        dir
    }

    fn adapter(script: &str, cwd: &Path) -> CommandWakeAdapter {
        CommandWakeAdapter::new(HashMap::from([(
            "agent-1".to_owned(),
            AgentCommand {
                command: vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()],
                cwd: Some(cwd.to_owned()),
                env: HashMap::from([("CORKBOARD_CREDENTIAL".to_owned(), "secret".to_owned())]),
            },
        )]))
    }

    fn request() -> WakeRequest {
        WakeRequest {
            agent_id: "agent-1".to_owned(),
            thread_ids: vec![Uuid::new_v4()],
            event_ids: vec![Uuid::new_v4()],
            prompts: Vec::new(),
        }
    }

    async fn wait_until_idle(adapter: &CommandWakeAdapter) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !adapter.running.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("wake commands finish");
    }

    #[tokio::test]
    async fn command_receives_request_and_configured_environment() {
        let dir = scratch_dir();
        let adapter = adapter(
            r#"cat > stdin; echo "$CORKBOARD_CREDENTIAL:${DATABASE_URL-unset}" > env"#,
            &dir,
        );
        let request = request();

        adapter.wake(&request).await.expect("wake");
        wait_until_idle(&adapter).await;

        let stdin = std::fs::read(dir.join("stdin")).unwrap();
        assert_eq!(
            stdin,
            serde_json::to_vec(&request).expect("serialize request")
        );
        let env = std::fs::read_to_string(dir.join("env")).unwrap();
        assert_eq!(env, "secret:unset\n");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn wakeups_during_a_run_become_one_follow_up() {
        let dir = scratch_dir();
        let adapter = adapter(
            "cat >> runs; echo >> runs; while [ ! -f release ]; do sleep 0.02; done",
            &dir,
        );
        let requests = [request(), request(), request()];

        for request in &requests {
            adapter.wake(request).await.expect("wake");
        }
        std::fs::write(dir.join("release"), "").unwrap();
        wait_until_idle(&adapter).await;

        let runs = std::fs::read_to_string(dir.join("runs")).unwrap();
        let runs: Vec<serde_json::Value> = runs
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[1]["event_ids"].as_array().unwrap().len(), 2);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn command_that_cannot_start_fails_the_wake() {
        let adapter = adapter("true", Path::new("/corkboard-no-such-directory"));

        assert!(adapter.wake(&request()).await.is_err());
        assert!(adapter.running.lock().unwrap().is_empty());
    }
}
