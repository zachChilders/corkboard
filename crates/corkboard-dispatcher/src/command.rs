//! Wake adapter that starts an agent as a local process.
//!
//! The command runs without a shell and receives the [`WakeRequest`] as JSON on
//! stdin. A wakeup is accepted once the process starts; the dispatcher does not
//! wait for the run to finish. Each agent has at most one process at a time:
//! wakeups that arrive during a run are merged into one follow-up run.
//!
//! While a process runs, the adapter renews the agent's claims, so a lease
//! only expires once the agent is gone. When a run ends with tasks the agent
//! could claim or has not finished, the agent is started again. A run makes
//! progress when that set of tasks changes. After [`RunPolicy::max_idle_runs`]
//! runs in a row without progress the agent is left stopped, with a note for
//! the operator, until its work changes or the operator prompts it.
//!
//! The process's output is stored as the agent's transcript and echoed to the
//! dispatcher's own stdout and stderr.

use std::collections::{BTreeSet, HashMap};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use corkboard_tasks::UnfinishedWork;
use sqlx::PgPool;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, Command};
use uuid::Uuid;

use crate::config::{AgentCommand, RunPolicy};
use crate::error::DispatchError;
use crate::output::{Stream, Transcript};
use crate::store::insert_note;
use crate::wake::{WakeAdapter, WakeRequest};

/// How long to wait for trailing output after the process exits. A background
/// process it left behind can hold the pipes open indefinitely.
const OUTPUT_GRACE: Duration = Duration::from_secs(2);

/// How often a running agent's claims are renewed. Well under the lease.
const RENEW_INTERVAL: Duration = Duration::from_secs(20);

/// How often a delayed restart checks for a wakeup that should start it now.
const DELAY_POLL: Duration = Duration::from_millis(250);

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
    /// Progress of each agent, kept between wakeups.
    progress: Arc<Mutex<HashMap<String, Progress>>>,
    policy: RunPolicy,
    /// Board database. Without it there are no transcripts, renewals, or restarts.
    pool: Option<PgPool>,
}

/// What an agent's recent runs achieved.
#[derive(Default)]
struct Progress {
    /// Unfinished tasks when last checked.
    tasks: BTreeSet<Uuid>,
    /// Runs in a row that left `tasks` unchanged.
    idle_runs: u32,
    /// The operator was told that the agent is stopped.
    noted: bool,
}

impl Progress {
    /// Note the current work. Returns whether it changed.
    fn observe(&mut self, work: &UnfinishedWork) -> bool {
        let tasks: BTreeSet<Uuid> = work
            .open
            .iter()
            .copied()
            .chain(work.claimed.iter().map(|claim| claim.task_id))
            .collect();
        let changed = tasks != self.tasks;
        if changed {
            *self = Self {
                tasks,
                ..Self::default()
            };
        }
        changed
    }
}

/// What to do after a run.
enum Next {
    /// Nothing is left, or restarts are off.
    Rest,
    /// Work is left. Start again after the delay.
    Restart(Duration),
    /// Work is left, but recent runs did not change it.
    Stalled { first: bool, tasks: usize },
}

impl CommandWakeAdapter {
    /// Build an adapter from the operator-supplied per-agent command map.
    pub fn new(commands: HashMap<String, AgentCommand>) -> Self {
        Self {
            commands: Arc::new(commands),
            running: Arc::default(),
            progress: Arc::default(),
            policy: RunPolicy::default(),
            pool: None,
        }
    }

    /// Replace the default restart and timeout rules.
    pub fn with_policy(mut self, policy: RunPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Store transcripts and notes, renew claims, and restart agents with work left.
    pub fn with_pool(mut self, pool: PgPool) -> Self {
        self.pool = Some(pool);
        self
    }

    fn transcript(&self, agent_id: &str) -> Transcript {
        Transcript::new(self.pool.clone(), agent_id, &self.commands[agent_id])
    }

    /// True when no agent is running or waiting to restart.
    #[cfg(test)]
    pub(crate) fn is_idle(&self) -> bool {
        self.running.lock().expect("running agents lock").is_empty()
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
            self.before_run(&mut request).await;
            finish(
                child,
                &request,
                &transcript,
                self.pool.as_ref(),
                self.policy.run_timeout,
            )
            .await;

            let next = self.after_run(&agent_id).await;
            if let Next::Restart(delay) = next {
                self.wait_for_wakeup(&agent_id, delay).await;
            }
            if let Next::Stalled { first: true, tasks } = next {
                self.report_stall(&agent_id, tasks, &transcript).await;
            }

            let spawned = {
                let mut running = self.running.lock().expect("running agents lock");
                let queued = running.get_mut(&agent_id).and_then(Option::take);
                request = match (queued, next) {
                    (Some(queued), _) => queued,
                    (None, Next::Restart(_)) => WakeRequest {
                        agent_id: agent_id.clone(),
                        thread_ids: Vec::new(),
                        event_ids: Vec::new(),
                        prompts: Vec::new(),
                        unfinished: UnfinishedWork::default(),
                    },
                    (None, Next::Rest | Next::Stalled { .. }) => {
                        running.remove(&agent_id);
                        return;
                    }
                };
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

impl CommandWakeAdapter {
    /// The agent's unfinished work, or `None` when it cannot be read.
    async fn unfinished(&self, agent_id: &str) -> Option<UnfinishedWork> {
        match corkboard_tasks::unfinished_work(self.pool.as_ref()?, agent_id).await {
            Ok(work) => Some(work),
            Err(error) => {
                eprintln!("corkboard-dispatcher: read unfinished work of {agent_id}: {error}");
                None
            }
        }
    }

    /// Tell the agent what is left, and record it to measure this run against.
    async fn before_run(&self, request: &mut WakeRequest) {
        let Some(work) = self.unfinished(&request.agent_id).await else {
            return;
        };
        let mut progress = self.progress.lock().expect("agent progress lock");
        let progress = progress.entry(request.agent_id.clone()).or_default();
        progress.observe(&work);
        if !request.prompts.is_empty() {
            // The operator may have just unblocked the agent.
            progress.idle_runs = 0;
            progress.noted = false;
        }
        request.unfinished = work;
    }

    async fn after_run(&self, agent_id: &str) -> Next {
        let max_idle_runs = self.policy.max_idle_runs;
        if max_idle_runs == 0 || !self.commands[agent_id].restart {
            return Next::Rest;
        }
        if self.pool.is_none() {
            return Next::Rest;
        }
        // An unreadable board must not end the plan, and the agent could not
        // work without it, so keep asking.
        let work = loop {
            if let Some(work) = self.unfinished(agent_id).await {
                break work;
            }
            if self.wait_for_wakeup(agent_id, self.policy.idle_delay).await {
                return Next::Rest;
            }
        };
        let mut progress = self.progress.lock().expect("agent progress lock");
        let progress = progress.entry(agent_id.to_owned()).or_default();
        if progress.observe(&work) {
            return if work.is_empty() {
                Next::Rest
            } else {
                Next::Restart(Duration::ZERO)
            };
        }
        if work.is_empty() {
            return Next::Rest;
        }
        progress.idle_runs = progress.idle_runs.saturating_add(1);
        if progress.idle_runs < max_idle_runs {
            return Next::Restart(self.policy.idle_delay);
        }
        Next::Stalled {
            first: !std::mem::replace(&mut progress.noted, true),
            tasks: progress.tasks.len(),
        }
    }

    /// Wait for `delay`, or until a wakeup is queued for the agent. Returns
    /// whether one is.
    async fn wait_for_wakeup(&self, agent_id: &str, delay: Duration) -> bool {
        let queued = || {
            let running = self.running.lock().expect("running agents lock");
            running.get(agent_id).is_some_and(Option::is_some)
        };
        let deadline = tokio::time::Instant::now() + delay;
        while tokio::time::Instant::now() < deadline && !queued() {
            tokio::time::sleep(DELAY_POLL.min(delay)).await;
        }
        queued()
    }

    async fn report_stall(&self, agent_id: &str, tasks: usize, transcript: &Transcript) {
        let body = format!(
            "The dispatcher stopped restarting this agent: {} runs in a row changed nothing, \
             with {tasks} unfinished task(s). It runs again when a followed thread changes or \
             you prompt it. Its transcript shows why it stopped.",
            self.policy.max_idle_runs
        );
        transcript.status(body.clone()).await;
        let Some(pool) = &self.pool else { return };
        if let Err(error) = insert_note(pool, agent_id, &body).await {
            eprintln!("corkboard-dispatcher: note that {agent_id} stopped: {error}");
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

/// Wait for the process to exit, renewing the agent's claims until it does.
///
/// Returns `None` if the process outlived `timeout` and was killed.
async fn wait_renewing(
    child: &mut Child,
    agent_id: &str,
    pool: Option<&PgPool>,
    timeout: Option<Duration>,
) -> Option<std::io::Result<std::process::ExitStatus>> {
    let renew = async {
        let mut ticks = tokio::time::interval(RENEW_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            renew_claims(pool, agent_id).await;
        }
    };
    let expire = async {
        match timeout {
            Some(timeout) => tokio::time::sleep(timeout).await,
            None => std::future::pending().await,
        }
    };
    let outcome = tokio::select! {
        status = child.wait() => Some(status),
        () = renew => None,
        () = expire => None,
    };
    if outcome.is_none()
        && let Err(error) = child.kill().await
    {
        eprintln!("corkboard-dispatcher: kill timed out run of {agent_id}: {error}");
    }
    outcome
}

async fn renew_claims(pool: Option<&PgPool>, agent_id: &str) {
    let Some(pool) = pool else { return };
    if let Err(error) = corkboard_tasks::renew_claims(pool, agent_id).await {
        eprintln!("corkboard-dispatcher: renew claims of {agent_id}: {error}");
    }
}

/// Send the wakeup on stdin, record output, and wait for the process to exit.
async fn finish(
    mut child: Child,
    request: &WakeRequest,
    transcript: &Transcript,
    pool: Option<&PgPool>,
    timeout: Option<Duration>,
) {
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
            // Written on the side so a command that never reads it can still
            // time out.
            Ok(body) => drop(tokio::spawn(async move {
                let _ = stdin.write_all(&body).await;
            })),
            Err(error) => eprintln!("corkboard-dispatcher: serialize wakeup: {error}"),
        }
    }
    let outcome = match wait_renewing(&mut child, &request.agent_id, pool, timeout).await {
        None => {
            eprintln!(
                "corkboard-dispatcher: wake command for {} timed out",
                request.agent_id
            );
            "run timed out and was stopped".to_owned()
        }
        Some(Ok(status)) if status.success() => "run finished".to_owned(),
        Some(Ok(status)) => {
            eprintln!(
                "corkboard-dispatcher: wake command for {} exited with {status}",
                request.agent_id
            );
            format!("run failed: {status}")
        }
        Some(Err(error)) => {
            eprintln!(
                "corkboard-dispatcher: wait for wake command for {}: {error}",
                request.agent_id
            );
            format!("run lost: {error}")
        }
    };
    // A restarted run needs time to pick its claims back up.
    renew_claims(pool, &request.agent_id).await;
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
                restart: true,
            },
        )]))
    }

    fn request() -> WakeRequest {
        WakeRequest {
            agent_id: "agent-1".to_owned(),
            thread_ids: vec![Uuid::new_v4()],
            event_ids: vec![Uuid::new_v4()],
            prompts: Vec::new(),
            unfinished: UnfinishedWork::default(),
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
