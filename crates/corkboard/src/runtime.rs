//! Start the selected corkboard processes and supervise them.

use sqlx::PgPool;
use tokio::task::JoinSet;

use crate::config::ProcessConfig;
use crate::error::ServerError;

/// Connect, migrate, and run the selected processes until shutdown or failure.
///
/// Combined mode starts at most one relay. A background loop that returns an
/// error stops the other loops and the API so a supervisor sees a failed
/// process. Relay poll errors and sweeper pass errors stay inside those loops
/// and do not stop the server. Ctrl-C or SIGTERM stops every selected process.
pub async fn run(config: ProcessConfig) -> Result<(), ServerError> {
    let database_url = database_url()?;
    let pool = corkboard_db::connect(&database_url)
        .await
        .map_err(|error| ServerError::Database(error.to_string()))?;
    corkboard_db::migrate(&pool)
        .await
        .map_err(|error| ServerError::Migrate(error.to_string()))?;

    eprintln!(
        "corkboard starting mode={} api={} relay={} dispatcher={} sweeper={}",
        config.mode,
        config.processes.api,
        config.processes.relay,
        config.processes.dispatcher,
        config.processes.sweeper
    );

    // The dispatcher subscribe fails on a fresh broker until the topic exists.
    // The relay creates `corkboard.events` when it connects; do that first so
    // combined startup does not race.
    if config.processes.dispatcher {
        ensure_events_topic().await?;
    }

    let mut tasks = JoinSet::new();
    if config.processes.api {
        let pool = pool.clone();
        tasks.spawn(async move { run_api(pool).await });
    }
    if config.processes.relay {
        let pool = pool.clone();
        tasks.spawn(async move { run_relay(pool).await });
    }
    if config.processes.dispatcher {
        let pool = pool.clone();
        tasks.spawn(async move { run_dispatcher(pool).await });
    }
    if config.processes.sweeper {
        tasks.spawn(async move { run_sweeper(pool).await });
    }

    supervise(tasks).await
}

async fn supervise(mut tasks: JoinSet<Result<(), ServerError>>) -> Result<(), ServerError> {
    tokio::select! {
        _ = shutdown_signal() => {
            eprintln!("corkboard: shutting down");
            stop_tasks(&mut tasks).await;
            Ok(())
        }
        joined = tasks.join_next() => {
            match joined {
                None => Ok(()),
                Some(Ok(Ok(()))) => {
                    eprintln!("corkboard: a component stopped; shutting down");
                    stop_tasks(&mut tasks).await;
                    Ok(())
                }
                Some(Ok(Err(error))) => {
                    eprintln!("corkboard: component failed: {error}");
                    stop_tasks(&mut tasks).await;
                    Err(error)
                }
                Some(Err(error)) => {
                    eprintln!("corkboard: component task failed: {error}");
                    stop_tasks(&mut tasks).await;
                    Err(ServerError::Join(error.to_string()))
                }
            }
        }
    }
}

async fn stop_tasks(tasks: &mut JoinSet<Result<(), ServerError>>) {
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

async fn run_api(pool: PgPool) -> Result<(), ServerError> {
    corkboard_api::serve(pool)
        .await
        .map_err(|error| ServerError::Api(error.to_string()))
}

async fn run_relay(pool: PgPool) -> Result<(), ServerError> {
    let config = corkboard_relay::RelayConfig::from_env()?;
    let publisher = corkboard_relay::KafkaPublisher::connect(
        &config.kafka_bootstrap_servers,
        &config.kafka_topic,
    )
    .await?;
    eprintln!(
        "corkboard: relay publishing to {} via {}",
        config.kafka_topic, config.kafka_bootstrap_servers
    );
    corkboard_relay::Relay::new(pool, publisher, &config)
        .run()
        .await?;
    Ok(())
}

async fn run_dispatcher(pool: PgPool) -> Result<(), ServerError> {
    let config = corkboard_dispatcher::DispatcherConfig::from_env()?;
    let wake = corkboard_dispatcher::wake_adapter_from_config(
        config.wake_webhooks.clone(),
        config.wake_commands.clone(),
        config.run_policy,
        pool.clone(),
    )?;
    let mut consumer = corkboard_dispatcher::KafkaEventConsumer::connect(
        &config.kafka_bootstrap_servers,
        &config.consumer_group,
        &config.kafka_topic,
    )?;
    eprintln!(
        "corkboard: dispatcher consuming {} as group {} via {}",
        config.kafka_topic, config.consumer_group, config.kafka_bootstrap_servers
    );
    corkboard_dispatcher::Dispatcher::new(pool, wake, &config)
        .run(&mut consumer)
        .await?;
    Ok(())
}

async fn run_sweeper(pool: PgPool) -> Result<(), ServerError> {
    let interval = corkboard_sweeper::interval_from_env()?;
    eprintln!("corkboard: sweeper running every {}s", interval.as_secs());
    corkboard_sweeper::run_with_interval(pool, interval).await?;
    Ok(())
}

async fn ensure_events_topic() -> Result<(), ServerError> {
    let bootstrap = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| corkboard_relay::DEFAULT_KAFKA_BOOTSTRAP_SERVERS.to_owned());
    let topic = std::env::var("KAFKA_TOPIC")
        .unwrap_or_else(|_| corkboard_relay::BOARD_EVENTS_TOPIC.to_owned());
    corkboard_relay::KafkaPublisher::connect(&bootstrap, &topic).await?;
    Ok(())
}

fn database_url() -> Result<String, ServerError> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.is_empty() => Ok(url),
        Ok(_) | Err(_) => Err(ServerError::MissingDatabaseUrl),
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = terminate.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        ctrl_c.await;
    }
}
