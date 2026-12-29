// Author: Animesh Kumar Dubey

//! Tests of the `vse` binary itself: every subcommand runs as a child process, and
//! `serve` is stopped with SIGTERM so it shuts down the way it does in a container.

use std::net::TcpListener;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

const KEY: &str = "cli-test-key-0123456789";

fn vse() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_vse"));
    for k in [
        "DATABASE_URL",
        "REDIS_URL",
        "KAFKA_BROKERS",
        "KAFKA_BOOTSTRAP_SERVERS",
        "VSE_API_KEYS",
        "VSE_ALLOW_ANONYMOUS",
        "VSE_URL",
        "VSE_API_KEY",
        "SEED_COLLECTION",
        "EMBEDDINGS_PROVIDER",
        "LLM_PROVIDER",
    ] {
        c.env_remove(k);
    }
    c.env("RUST_LOG", "warn");
    c
}

fn run(args: &[&str]) -> Output {
    vse().args(args).output().expect("run vse")
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn ok(out: &Output) -> String {
    assert!(out.status.success(), "status {}: {}\n{}", out.status, text(&out.stdout), text(&out.stderr));
    text(&out.stdout)
}

fn fails(out: &Output, want: &str) {
    assert!(!out.status.success(), "should fail: {}", text(&out.stdout));
    assert!(text(&out.stderr).contains(want), "want {want:?} in {}", text(&out.stderr));
}

fn free_addr() -> String {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string()
}

/// Stops a child with SIGTERM and returns its exit status.
fn terminate(mut child: Child) -> std::process::ExitStatus {
    let _ = Command::new("kill").args(["-TERM", &child.id().to_string()]).status();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("vse did not stop after SIGTERM");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// GET with the test key: status and JSON body.
fn http_get(url: &str) -> (u16, serde_json::Value) {
    use std::io::{Read, Write};
    let (addr, path) = url.strip_prefix("http://").unwrap().split_once('/').unwrap();
    let mut s = std::net::TcpStream::connect(addr).unwrap();
    s.write_all(format!("GET /{path} HTTP/1.0\r\nX-API-Key: {KEY}\r\n\r\n").as_bytes()).unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let (head, body) = resp.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap_or_default())
}

/// Starts `vse serve` with `env` and waits for /healthz.
fn serve(env: &[(&str, &str)]) -> (Child, String) {
    let addr = free_addr();
    let mut child = vse()
        .arg("serve")
        .env("HTTP_ADDR", &addr)
        .env("VSE_API_KEYS", KEY)
        .envs(env.iter().copied())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if let Ok(mut s) = std::net::TcpStream::connect(&addr) {
            use std::io::{Read, Write};
            let _ = s.write_all(b"GET /healthz HTTP/1.0\r\n\r\n");
            let mut resp = String::new();
            let _ = s.read_to_string(&mut resp);
            if resp.starts_with("HTTP/1.0 200") || resp.starts_with("HTTP/1.1 200") {
                return (child, format!("http://{addr}"));
            }
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("vse serve exited early: {status}");
        }
        assert!(Instant::now() < deadline, "vse serve did not come up");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn bench_reports_recall_and_throughput() {
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("bench.json");
    let args = ["bench", "--n", "300", "--dim", "16", "--queries", "20", "--ef", "16,32", "--threads", "1"];
    let out = ok(&run(&[&args[..], &["--json", report.to_str().unwrap()]].concat()));
    assert!(out.contains("JSON report written"), "{out}");
    let v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&report).unwrap()).unwrap();
    assert!(v.is_object());
    let out = ok(&run(&[&args[..], &["--metric", "l2", "--spread", "0.5", "--clusters", "4"]].concat()));
    assert!(out.contains('{'), "the JSON goes to stdout without --json: {out}");
    fails(&run(&["bench", "--n", "0"]), "must not be empty");
}

#[test]
fn search_ask_and_eval_load_the_bundled_corpus() {
    let out = ok(&run(&["search", "How many regions does Larkspur run in?", "--k", "3", "--ef", "40"]));
    assert!(out.contains("strategy="), "{out}");

    let out = ok(&run(&["ask", "How many regions does Larkspur run in?", "--k", "4"]));
    assert!(out.contains("support="), "{out}");
    let out = ok(&run(&["ask", "What is the airspeed of an unladen swallow?"]));
    assert!(out.contains("support="), "{out}");
    let json = ok(&run(&["ask", "Which region do new projects use by default?", "--json"]));
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert!(v["answer"].is_string(), "{v}");

    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("eval.json");
    let out = ok(&run(&["eval", "--k", "5", "--json", report.to_str().unwrap()]));
    assert!(out.contains("JSON report written"), "{out}");
    let questions = dir.path().join("q.jsonl");
    std::fs::write(&questions, "{\"id\": 1}\n").unwrap();
    assert!(!run(&["eval", "--questions", questions.to_str().unwrap()]).status.success());
    assert!(!run(&["eval", "--questions", "does/not/exist.jsonl"]).status.success());
}

#[test]
fn ingest_writes_directly_and_checks_its_inputs() {
    let out = ok(&run(&["ingest"]));
    let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(v["store"], "memory", "{v}");

    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("alpha.md"), "# Alpha\n\nAlpha clusters run in two zones.").unwrap();
    std::fs::write(dir.path().join("notes.txt"), "not markdown").unwrap();
    let out = ok(&run(&["ingest", "--collection", "docs", "--dir", dir.path().to_str().unwrap()]));
    let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(v["upserted"], 1, "{v}");

    fails(&run(&["ingest", "--dir", "does/not/exist"]), "reading does/not/exist");
    fails(&run(&["ingest", "--via", "kafka"]), "KAFKA_BROKERS is not set");
    fails(&run(&["migrate"]), "DATABASE_URL is not set");
}

#[test]
fn serve_refuses_a_config_without_keys() {
    let out = vse().arg("serve").output().unwrap();
    fails(&out, "VSE_API_KEYS");
}

#[test]
fn serve_takes_writes_and_questions_from_the_cli() {
    let (child, url) =
        serve(&[("SEED_COLLECTION", "larkspur"), ("SNAPSHOT_INTERVAL_SECS", "1"), ("LOG_FORMAT", "text")]);
    let dir = tempfile::tempdir().unwrap();
    for i in 0..12 {
        std::fs::write(dir.path().join(format!("doc{i:02}.md")), format!("# Doc {i}\n\nPlain text number {i}."))
            .unwrap();
    }
    let d = dir.path().to_str().unwrap();
    let out =
        ok(&run(&["ingest", "--via", "http", "--url", &url, "--api-key", KEY, "--collection", "notes", "--dir", d]));
    let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(v["upserted"], 12, "{v}");
    // The collection exists now: the second run gets 409 on create and goes on.
    ok(&run(&["ingest", "--via", "http", "--url", &url, "--api-key", KEY, "--collection", "notes", "--dir", d]));

    let out = ok(&run(&["ask", "How many regions does Larkspur run in?", "--url", &url, "--api-key", KEY]));
    assert!(out.contains("support="), "{out}");

    fails(&run(&["ask", "anything", "--url", &url, "--api-key", "wrong-key-0123456789"]), "HTTP 401");
    fails(
        &run(&["ingest", "--via", "http", "--url", &url, "--api-key", "wrong-key-0123456789"]),
        "creating the collection",
    );
    fails(&run(&["ingest", "--via", "http", "--url", &url, "--api-key", KEY, "--collection", "Bad Name!"]), "HTTP");
    assert!(terminate(child).success());
}

#[test]
fn serve_starts_while_redis_and_kafka_are_away() {
    let (child, url) = serve(&[
        ("SEED_COLLECTION", "larkspur"),
        ("REDIS_URL", "redis://127.0.0.1:1/0"),
        ("KAFKA_BROKERS", "127.0.0.1:1"),
    ]);
    let (status, ready) = http_get(&format!("{url}/readyz"));
    assert_eq!((status, &ready["redis"]["ok"]), (200, &serde_json::json!(false)), "{ready}");
    let (status, info) = http_get(&format!("{url}/v1/collections/larkspur"));
    assert_eq!((status, &info["documents"]), (200, &serde_json::json!(31)), "{info}");
    let started = Instant::now();
    assert!(terminate(child).success());
    assert!(started.elapsed() < Duration::from_secs(30), "{:?}", started.elapsed());
}

#[cfg(feature = "integration")]
mod common;

#[cfg(feature = "integration")]
mod services {
    use super::*;

    #[tokio::test]
    async fn migrate_and_bench_against_postgres() {
        let db = crate::common::TestDb::new().await;
        let url = crate::common::database_url();
        let out = vse().args(["migrate"]).env("DATABASE_URL", &url).env("DB_SCHEMA", &db.schema).output().unwrap();
        let v: serde_json::Value = serde_json::from_str(ok(&out).trim()).unwrap();
        assert_eq!(v["applied"].as_array().map(Vec::len), Some(0), "already migrated: {v}");
        let out = vse()
            .args([
                "bench",
                "--n",
                "200",
                "--dim",
                "16",
                "--queries",
                "10",
                "--ef",
                "16",
                "--threads",
                "1",
                "--pgvector",
            ])
            .env("DATABASE_URL", &url)
            .env("DB_SCHEMA", &db.schema)
            .output()
            .unwrap();
        assert!(ok(&out).contains("pgvector"), "{}", text(&out.stdout));
        db.drop().await;
    }

    #[tokio::test]
    async fn serve_with_every_service_and_ingest_through_kafka() {
        let db = crate::common::TestDb::new().await;
        let kafka = crate::common::kafka_settings();
        let url = crate::common::database_url();
        let brokers = crate::common::kafka_brokers();
        let redis = crate::common::redis_url();
        let prefix = kafka.topic_prefix.clone();
        let group = format!("vse-cli-{}", crate::common::unique());
        let env = [
            ("DATABASE_URL", url.as_str()),
            ("DB_SCHEMA", db.schema.as_str()),
            ("MIGRATE_ON_START", "true"),
            ("REDIS_URL", redis.as_str()),
            ("KAFKA_BROKERS", brokers.as_str()),
            ("KAFKA_TOPIC_PREFIX", prefix.as_str()),
            ("KAFKA_INGEST_GROUP", group.as_str()),
            ("KAFKA_CREATE_TOPICS", "true"),
            ("KAFKA_INGEST_ENABLED", "true"),
            ("KAFKA_SYNC_ENABLED", "true"),
            ("KAFKA_PARTITIONS", "1"),
            ("RECONCILE_INTERVAL_SECS", "1"),
        ];
        let (child, base) = serve(&env);
        let out = vse().args(["ingest", "--via", "kafka", "--collection", "streamed"]).envs(env).output().unwrap();
        let v: serde_json::Value = serde_json::from_str(ok(&out).trim()).unwrap();
        let produced = v["produced"].as_u64().unwrap_or(0);
        assert!(produced > 0, "{v}");
        // The command created the collection itself, so the service first hears of it now.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let (status, body) = http_get(&format!("{base}/v1/collections/streamed"));
            if status == 200 && body["documents"] == produced {
                break;
            }
            assert!(Instant::now() < deadline, "not every record arrived: {status} {body}");
            std::thread::sleep(Duration::from_millis(100));
        }
        let out = vse()
            .args(["ingest", "--via", "kafka", "--collection", "streamed"])
            .env("KAFKA_BROKERS", &brokers)
            .env("KAFKA_TOPIC_PREFIX", &prefix)
            .output()
            .unwrap();
        ok(&out);
        assert!(text(&out.stderr).contains("must already exist"));
        let out = vse().args(["ingest", "--collection", "direct"]).envs(env).output().unwrap();
        ok(&out);
        assert!(terminate(child).success());
        crate::common::delete_topics(&kafka).await;
        db.drop().await;
    }
}
