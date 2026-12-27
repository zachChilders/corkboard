//! Process selection for the corkboard server.
//!
//! A mode argument (or `CORKBOARD_MODE`) chooses which loops start. Optional
//! `CORKBOARD_ENABLE_*` flags then override that selection. The default mode
//! is `all`, which starts the board API and exactly one of each background
//! loop.

use std::fmt;

/// Which corkboard processes to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Board API plus one relay, one dispatcher, and one sweeper.
    All,
    /// Board HTTP API only.
    Api,
    /// Outbox relay only.
    Relay,
    /// Event dispatcher only.
    Dispatcher,
    /// Expired-claim sweeper only.
    Sweeper,
}

impl Mode {
    /// Parse a mode name.
    pub fn parse(value: &str) -> Result<Self, ConfigError> {
        match value {
            "all" => Ok(Self::All),
            "api" => Ok(Self::Api),
            "relay" => Ok(Self::Relay),
            "dispatcher" => Ok(Self::Dispatcher),
            "sweeper" => Ok(Self::Sweeper),
            other => Err(ConfigError::UnknownMode(other.to_owned())),
        }
    }

    /// Default process flags for this mode.
    pub fn processes(self) -> ProcessSelection {
        match self {
            Self::All => ProcessSelection {
                api: true,
                relay: true,
                dispatcher: true,
                sweeper: true,
            },
            Self::Api => ProcessSelection {
                api: true,
                relay: false,
                dispatcher: false,
                sweeper: false,
            },
            Self::Relay => ProcessSelection {
                api: false,
                relay: true,
                dispatcher: false,
                sweeper: false,
            },
            Self::Dispatcher => ProcessSelection {
                api: false,
                relay: false,
                dispatcher: true,
                sweeper: false,
            },
            Self::Sweeper => ProcessSelection {
                api: false,
                relay: false,
                dispatcher: false,
                sweeper: true,
            },
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::All => "all",
            Self::Api => "api",
            Self::Relay => "relay",
            Self::Dispatcher => "dispatcher",
            Self::Sweeper => "sweeper",
        })
    }
}

/// Flags for the four processes the server can start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessSelection {
    /// Serve the board HTTP API.
    pub api: bool,
    /// Run the outbox relay.
    pub relay: bool,
    /// Run the event dispatcher.
    pub dispatcher: bool,
    /// Run the expired-claim sweeper.
    pub sweeper: bool,
}

impl ProcessSelection {
    /// True when at least one process is enabled.
    pub fn any(self) -> bool {
        self.api || self.relay || self.dispatcher || self.sweeper
    }

    /// True when Kafka is required to start the selected processes.
    pub fn needs_kafka(self) -> bool {
        self.relay || self.dispatcher
    }
}

/// Parsed server configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessConfig {
    /// Mode that produced the base selection.
    pub mode: Mode,
    /// Processes that will start after flag overrides.
    pub processes: ProcessSelection,
}

/// CLI action after parsing arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliAction {
    /// Print help and exit.
    Help,
    /// Print the crate version and exit.
    Version,
    /// Start the selected processes.
    Run(ProcessConfig),
}

/// Invalid mode, flag, or empty process selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// Mode name was not one of the known values.
    UnknownMode(String),
    /// A boolean environment flag was not recognized.
    InvalidFlag { name: String, value: String },
    /// More than one positional argument was given.
    UnexpectedArgument(String),
    /// Every process was disabled.
    NoProcesses,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownMode(mode) => write!(
                f,
                "unknown mode {mode:?}; expected all, api, relay, dispatcher, or sweeper"
            ),
            Self::InvalidFlag { name, value } => {
                write!(f, "{name} must be a boolean flag, got {value:?}")
            }
            Self::UnexpectedArgument(argument) => {
                write!(f, "unexpected argument {argument:?}")
            }
            Self::NoProcesses => {
                f.write_str("no processes selected; enable the API, relay, dispatcher, or sweeper")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// Help text for `corkboard --help`.
pub const HELP: &str = "\
corkboard — board API and phase 3 background processes

Usage:
  corkboard [MODE]
  corkboard --help
  corkboard --version

Modes:
  all          Board API, one relay, one dispatcher, and one sweeper (default)
  api          Board HTTP API only
  relay        Outbox relay only
  dispatcher   Event dispatcher only
  sweeper      Expired-claim sweeper only

Environment:
  CORKBOARD_MODE                 Same values as MODE; a positional MODE wins
  CORKBOARD_ENABLE_API           Override whether the API starts (true/false)
  CORKBOARD_ENABLE_RELAY         Override whether the relay starts (true/false)
  CORKBOARD_ENABLE_DISPATCHER    Override whether the dispatcher starts (true/false)
  CORKBOARD_ENABLE_SWEEPER       Override whether the sweeper starts (true/false)
  DATABASE_URL                   Required. Local Compose: postgres://corkboard:corkboard@127.0.0.1:5432/corkboard?sslmode=disable
  KAFKA_BOOTSTRAP_SERVERS        Default localhost:9092 (Compose network: kafka:19092)
  CORKBOARD_BIND                 API bind address, default 127.0.0.1:8080
  CORKBOARD_OPERATOR_CREDENTIAL  Optional operator bearer credential for board-wide monitor reads
  CORKBOARD_SWEEP_INTERVAL_SECS  Sweeper interval, 10 to 30 seconds, default 15
  CORKBOARD_WAKE_COMMANDS        Commands that start local agents (JSON)
  CORKBOARD_WAKE_WEBHOOKS        Grok Bot routine webhooks (JSON)
  CORKBOARD_MAX_IDLE_RUNS        Runs without progress before an agent is left stopped, default 3
  CORKBOARD_RUN_TIMEOUT_SECS     Longest run of a local agent, default 7200; 0 for no limit
  CORKBOARD_HOP_LIMIT            Posts allowed on a thread, default 32

The default `all` mode starts a single relay. Do not run a second relay
alongside it. See docs/runtime.md.
";

/// Parse CLI arguments and process environment.
pub fn parse_cli(args: &[String]) -> Result<CliAction, ConfigError> {
    parse_cli_with(args, |name| std::env::var(name).ok())
}

/// Parse CLI arguments with an explicit environment lookup.
pub fn parse_cli_with(
    args: &[String],
    mut var: impl FnMut(&str) -> Option<String>,
) -> Result<CliAction, ConfigError> {
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(CliAction::Help);
    }
    if args.iter().any(|arg| arg == "--version" || arg == "-V") {
        return Ok(CliAction::Version);
    }

    let mut mode_arg = None;
    for arg in args {
        if arg.starts_with('-') {
            return Err(ConfigError::UnexpectedArgument(arg.clone()));
        }
        if mode_arg.is_some() {
            return Err(ConfigError::UnexpectedArgument(arg.clone()));
        }
        mode_arg = Some(arg.as_str());
    }

    let mode = match mode_arg {
        Some(value) => Mode::parse(value)?,
        None => match var("CORKBOARD_MODE") {
            Some(value) if !value.is_empty() => Mode::parse(&value)?,
            _ => Mode::All,
        },
    };

    let mut processes = mode.processes();
    apply_flag(&mut processes.api, "CORKBOARD_ENABLE_API", &mut var)?;
    apply_flag(&mut processes.relay, "CORKBOARD_ENABLE_RELAY", &mut var)?;
    apply_flag(
        &mut processes.dispatcher,
        "CORKBOARD_ENABLE_DISPATCHER",
        &mut var,
    )?;
    apply_flag(&mut processes.sweeper, "CORKBOARD_ENABLE_SWEEPER", &mut var)?;

    if !processes.any() {
        return Err(ConfigError::NoProcesses);
    }

    Ok(CliAction::Run(ProcessConfig { mode, processes }))
}

fn apply_flag(
    slot: &mut bool,
    name: &str,
    var: &mut impl FnMut(&str) -> Option<String>,
) -> Result<(), ConfigError> {
    let Some(value) = var(name) else {
        return Ok(());
    };
    if value.is_empty() {
        return Ok(());
    }
    *slot = parse_bool_flag(name, &value)?;
    Ok(())
}

fn parse_bool_flag(name: &str, value: &str) -> Result<bool, ConfigError> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidFlag {
            name: name.to_owned(),
            value: value.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str], env: &[(&str, &str)]) -> Result<CliAction, ConfigError> {
        let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
        parse_cli_with(&args, |name| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    fn run_config(args: &[&str], env: &[(&str, &str)]) -> ProcessConfig {
        match parse(args, env).expect("valid config") {
            CliAction::Run(config) => config,
            other => panic!("expected run, got {other:?}"),
        }
    }

    #[test]
    fn default_mode_starts_api_and_one_of_each_background_loop() {
        let config = run_config(&[], &[]);
        assert_eq!(config.mode, Mode::All);
        assert_eq!(
            config.processes,
            ProcessSelection {
                api: true,
                relay: true,
                dispatcher: true,
                sweeper: true,
            }
        );
    }

    #[test]
    fn mode_argument_selects_a_single_process() {
        assert_eq!(
            run_config(&["api"], &[]).processes,
            ProcessSelection {
                api: true,
                relay: false,
                dispatcher: false,
                sweeper: false,
            }
        );
        assert_eq!(
            run_config(&["relay"], &[]).processes,
            ProcessSelection {
                api: false,
                relay: true,
                dispatcher: false,
                sweeper: false,
            }
        );
        assert_eq!(
            run_config(&["dispatcher"], &[]).processes,
            ProcessSelection {
                api: false,
                relay: false,
                dispatcher: true,
                sweeper: false,
            }
        );
        assert_eq!(
            run_config(&["sweeper"], &[]).processes,
            ProcessSelection {
                api: false,
                relay: false,
                dispatcher: false,
                sweeper: true,
            }
        );
    }

    #[test]
    fn corkboard_mode_env_is_used_when_no_argument_is_given() {
        let config = run_config(&[], &[("CORKBOARD_MODE", "sweeper")]);
        assert_eq!(config.mode, Mode::Sweeper);
        assert!(config.processes.sweeper);
        assert!(!config.processes.api);
        assert!(!config.processes.relay);
    }

    #[test]
    fn positional_mode_wins_over_corkboard_mode_env() {
        let config = run_config(&["api"], &[("CORKBOARD_MODE", "relay")]);
        assert_eq!(config.mode, Mode::Api);
        assert!(config.processes.api);
        assert!(!config.processes.relay);
    }

    #[test]
    fn enable_flags_override_the_mode_selection() {
        let config = run_config(
            &["all"],
            &[
                ("CORKBOARD_ENABLE_RELAY", "false"),
                ("CORKBOARD_ENABLE_DISPATCHER", "0"),
            ],
        );
        assert!(config.processes.api);
        assert!(!config.processes.relay);
        assert!(!config.processes.dispatcher);
        assert!(config.processes.sweeper);
    }

    #[test]
    fn enable_flags_can_add_a_process_to_a_single_mode() {
        let config = run_config(&["api"], &[("CORKBOARD_ENABLE_SWEEPER", "true")]);
        assert!(config.processes.api);
        assert!(config.processes.sweeper);
        assert!(!config.processes.relay);
    }

    #[test]
    fn unknown_mode_is_rejected() {
        let error = parse(&["worker"], &[]).expect_err("unknown mode");
        assert_eq!(error, ConfigError::UnknownMode("worker".to_owned()));
    }

    #[test]
    fn invalid_enable_flag_is_rejected() {
        let error = parse(&[], &[("CORKBOARD_ENABLE_RELAY", "maybe")]).expect_err("bad flag");
        assert!(matches!(error, ConfigError::InvalidFlag { .. }));
    }

    #[test]
    fn disabling_every_process_is_rejected() {
        let error = parse(
            &["all"],
            &[
                ("CORKBOARD_ENABLE_API", "false"),
                ("CORKBOARD_ENABLE_RELAY", "false"),
                ("CORKBOARD_ENABLE_DISPATCHER", "false"),
                ("CORKBOARD_ENABLE_SWEEPER", "false"),
            ],
        )
        .expect_err("no processes");
        assert_eq!(error, ConfigError::NoProcesses);
    }

    #[test]
    fn help_and_version_short_circuit() {
        assert_eq!(parse(&["--help"], &[]).unwrap(), CliAction::Help);
        assert_eq!(parse(&["-V"], &[]).unwrap(), CliAction::Version);
    }
}
