// Author: Animesh Kumar Dubey

//! `guard`: the proxy and its tools.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tracing::info;

use guard::config::Config;
use guard::decisions::analytics::DecisionWriter;
use guard::decisions::kafka::{AnalyticsOptions, ensure_topics, run_analytics, service_topics};
use guard::detect::injection::InjectionModel;
use guard::metrics::Metrics;
use guard::policy::PolicySet;
use guard::{app, bench, eval, train};

#[derive(Debug, Parser)]
#[command(name = "guard", version, about = "LLM guardrail proxy")]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the proxy (the default).
    Serve,
    /// Apply the database migrations and exit.
    Migrate,
    /// Run the analytics consumer: guard.decisions to Postgres.
    Consume,
    /// Run the deterministic stand-in provider over HTTP.
    Standin {
        /// Address to listen on.
        #[arg(long, default_value = "127.0.0.1:8090")]
        addr: String,
        /// Pause between streamed chunks.
        #[arg(long, default_value_t = 0)]
        delay_ms: u64,
    },
    /// Check a prompt against a policy without calling any upstream.
    DryRun {
        /// Policy id.
        #[arg(long, default_value = "standard")]
        policy: String,
        /// Policy file (default: the built-in example).
        #[arg(long)]
        file: Option<PathBuf>,
        /// The text; read from stdin when absent.
        text: Option<String>,
    },
    /// Measure detection quality on the held-out synthetic set.
    Eval {
        /// Exit 1 when a metric is below its floor.
        #[arg(long)]
        gate: bool,
        /// Print JSON instead of a table.
        #[arg(long)]
        json: bool,
        /// Smaller sets.
        #[arg(long)]
        quick: bool,
    },
    /// Measure the latency the proxy adds over a local stand-in.
    Bench {
        /// Short run (CI).
        #[arg(long)]
        quick: bool,
        /// Requests in flight.
        #[arg(long)]
        concurrency: Option<usize>,
        /// Measured requests per scenario and target.
        #[arg(long)]
        requests: Option<usize>,
        /// Also write the JSON report here.
        #[arg(long)]
        json: Option<PathBuf>,
    },
    /// Train the injection model and write its weights.
    TrainInjection {
        /// Output file.
        #[arg(long, default_value = "model/injection_lr.json")]
        out: PathBuf,
    },
    /// Validate a policy file.
    Policies {
        /// The file.
        file: PathBuf,
    },
}

fn init_logging(json: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,tower_http=warn,rdkafka=warn"));
    let builder = tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr);
    if json {
        builder.json().flatten_event(true).init();
    } else {
        builder.compact().init();
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn config() -> anyhow::Result<Config> {
    Config::from_env().map_err(|e| anyhow::anyhow!(e.0))
}

async fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    match cli.command.unwrap_or(Command::Serve) {
        Command::Serve => {
            let config = config()?;
            init_logging(config.log_json);
            app::serve(config).await?;
        }
        Command::Migrate => {
            let config = config()?;
            init_logging(config.log_json);
            let store = app::open_store(&config).await?.context("DATABASE_URL is required")?;
            let applied = store.migrate().await?;
            println!("applied {} migration(s): {:?}", applied.len(), applied);
        }
        Command::Consume => {
            let config = config()?;
            init_logging(config.log_json);
            consume(config).await?;
        }
        Command::Standin { addr, delay_ms } => {
            init_logging(false);
            let listener = tokio::net::TcpListener::bind(&addr).await.with_context(|| format!("binding {addr}"))?;
            info!(%addr, "stand-in provider listening (not a language model)");
            let listener = axum::serve::ListenerExt::tap_io(listener, |tcp| {
                let _ = tcp.set_nodelay(true);
            });
            axum::serve(listener, guard::upstream::standin::router(Duration::from_millis(delay_ms)))
                .with_graceful_shutdown(app::shutdown_signal())
                .await?;
        }
        Command::DryRun { policy, file, text } => {
            let set = match file {
                Some(f) => PolicySet::from_yaml(&std::fs::read_to_string(&f)?, &f.display().to_string())
                    .map_err(|e| anyhow::anyhow!(e.0))?,
                None => PolicySet::example(),
            };
            let p = set.policy(&policy).with_context(|| format!("no policy {policy:?}"))?;
            let text = match text {
                Some(t) => t,
                None => std::io::read_to_string(std::io::stdin())?,
            };
            let r = guard::guard::dry_run(&p, InjectionModel::builtin(), &text);
            println!("{}", serde_json::to_string_pretty(&r)?);
        }
        Command::Eval { gate, json, quick } => {
            let cfg = if quick {
                eval::EvalConfig { pii_per_kind: 100, pii_lookalikes: 100, injection_each: 200, ..Default::default() }
            } else {
                eval::EvalConfig::default()
            };
            let r = eval::run(&cfg, InjectionModel::builtin(), &PolicySet::example(), eval::Gate::default());
            if json {
                println!("{}", serde_json::to_string_pretty(&r)?);
            } else {
                print!("{}", eval::render(&r));
            }
            if gate && !r.failures.is_empty() {
                return Ok(ExitCode::FAILURE);
            }
        }
        Command::Bench { quick, concurrency, requests, json } => {
            let mut cfg = if quick { bench::BenchConfig::quick() } else { bench::BenchConfig::default() };
            if let Some(c) = concurrency {
                cfg.concurrency = c;
            }
            if let Some(n) = requests {
                cfg.requests = n;
            }
            let r = bench::run(cfg).await?;
            print!("{}", bench::render(&r));
            if let Some(path) = json {
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir).ok();
                }
                std::fs::write(&path, serde_json::to_string_pretty(&r)?)?;
            }
            let errors: usize = r.scenarios.iter().map(|s| s.direct.errors + s.proxied.errors).sum();
            if errors > 0 {
                return Ok(ExitCode::FAILURE);
            }
        }
        Command::TrainInjection { out } => {
            let model = train::train(&train::TrainConfig::default());
            std::fs::write(&out, serde_json::to_string_pretty(&model)? + "\n")?;
            println!("wrote {}: {}", out.display(), serde_json::to_string_pretty(&model.training)?);
        }
        Command::Policies { file } => {
            let yaml = std::fs::read_to_string(&file)?;
            match PolicySet::from_yaml(&yaml, &file.display().to_string()) {
                Ok(set) => println!(
                    "ok: version {}, {} upstreams, {} policies, {} tenants",
                    set.version,
                    set.file.upstreams.len(),
                    set.file.policies.len(),
                    set.file.tenants.len()
                ),
                Err(e) => {
                    eprintln!("invalid: {}", e.0);
                    return Ok(ExitCode::FAILURE);
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn consume(config: Config) -> anyhow::Result<()> {
    let kafka = config.kafka.clone().context("KAFKA_BOOTSTRAP_SERVERS is required")?;
    let store = app::open_store(&config).await?.context("DATABASE_URL is required")?;
    if kafka.create_topics {
        ensure_topics(&kafka, &service_topics(&kafka), Duration::from_secs(30))
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
    }
    let metrics = Arc::new(Metrics::new());
    // Probes and metrics for the consumer's own deployment.
    let health_store = store.clone();
    let m2 = metrics.clone();
    let health = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .route(
            "/readyz",
            axum::routing::get(move || {
                let s = health_store.clone();
                async move {
                    if s.ping().await {
                        (axum::http::StatusCode::OK, "ready")
                    } else {
                        (axum::http::StatusCode::SERVICE_UNAVAILABLE, "postgres unreachable")
                    }
                }
            }),
        )
        .route(
            "/metrics",
            axum::routing::get(move || {
                let m = m2.clone();
                async move { m.render() }
            }),
        );
    let stop = app::shutdown_signal();
    let listener = tokio::net::TcpListener::bind(config.http_addr).await?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, health).await;
    });
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        stop.await;
        let _ = tx.send(true);
    });
    let writer: Arc<dyn DecisionWriter> = Arc::new(store);
    let opts = AnalyticsOptions::from_settings(&kafka);
    let stats = run_analytics(writer, kafka, opts, Some(metrics), rx).await.map_err(|e| anyhow::anyhow!(e))?;
    info!(?stats, "analytics consumer finished");
    Ok(())
}
