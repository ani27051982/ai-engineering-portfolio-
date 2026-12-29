// Author: Animesh Kumar Dubey

//! Configuration from environment variables, validated at startup.
//!
//! Every setting has a default that works on a laptop: the example policies compiled
//! into the binary, the offline stand-in upstream, decisions kept in memory, limits in
//! process. Production settings come from the same variables: `DATABASE_URL` with
//! `sslmode`, `REDIS_URL` with `rediss://`, and the `KAFKA_SECURITY_PROTOCOL` /
//! `KAFKA_SASL_*` family for MSK, Event Hubs or Managed Kafka.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

/// A configuration problem, reported before anything starts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid configuration: {0}")]
pub struct ConfigError(pub String);

/// Where variables are read from; a map in tests, the process environment otherwise.
pub trait VarSource {
    /// The value of a variable, if set and not empty.
    fn var(&self, name: &str) -> Option<String>;
}

/// The process environment.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessEnv;

impl VarSource for ProcessEnv {
    fn var(&self, name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }
}

impl VarSource for HashMap<String, String> {
    fn var(&self, name: &str) -> Option<String> {
        self.get(name).cloned().filter(|v| !v.trim().is_empty())
    }
}

/// Kafka settings.
#[derive(Debug, Clone, PartialEq)]
pub struct KafkaSettings {
    /// `host:port,host:port`.
    pub brokers: String,
    /// PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL.
    pub security_protocol: String,
    /// PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER.
    pub sasl_mechanism: Option<String>,
    /// SASL user name (Event Hubs: `$ConnectionString`).
    pub sasl_username: Option<String>,
    /// SASL password.
    pub sasl_password: Option<String>,
    /// PEM CA bundle for the brokers' certificates.
    pub ssl_ca_location: Option<String>,
    /// Extra librdkafka properties, `KAFKA_EXTRA_PROPERTIES=k=v;k=v`.
    pub extra: Vec<(String, String)>,
    /// Topic prefix, `guard.` by default.
    pub topic_prefix: String,
    /// Group of the analytics consumer.
    pub analytics_group: String,
    /// Partitions for topics this service creates.
    pub partitions: i32,
    /// Replication factor for topics this service creates.
    pub replication: i32,
    /// Create missing topics at startup.
    pub create_topics: bool,
    /// Client id.
    pub client_id: String,
}

impl KafkaSettings {
    /// The audit topic.
    pub fn decisions_topic(&self) -> String {
        format!("{}decisions", self.topic_prefix)
    }

    /// Its dead-letter topic.
    pub fn dlt_topic(&self) -> String {
        format!("{}decisions.dlt", self.topic_prefix)
    }

    /// Properties shared by producers, consumers and the admin client.
    pub fn client_properties(&self) -> Vec<(String, String)> {
        let mut p = vec![
            ("bootstrap.servers".to_string(), self.brokers.clone()),
            ("client.id".to_string(), self.client_id.clone()),
            ("security.protocol".to_string(), self.security_protocol.to_lowercase()),
        ];
        if let Some(m) = &self.sasl_mechanism {
            p.push(("sasl.mechanism".into(), m.clone()));
        }
        if let Some(u) = &self.sasl_username {
            p.push(("sasl.username".into(), u.clone()));
        }
        if let Some(pw) = &self.sasl_password {
            p.push(("sasl.password".into(), pw.clone()));
        }
        match &self.ssl_ca_location {
            Some(ca) => p.push(("ssl.ca.location".into(), ca.clone())),
            // librdkafka's vendored OpenSSL does not know the system trust store's path;
            // "probe" searches the usual locations (ca-certificates is in the image).
            None if self.security_protocol.ends_with("SSL") => p.push(("ssl.ca.location".into(), "probe".into())),
            None => {}
        }
        for (k, v) in &self.extra {
            p.retain(|(existing, _)| existing != k);
            p.push((k.clone(), v.clone()));
        }
        p
    }
}

/// All settings.
#[derive(Debug, Clone)]
pub struct Config {
    /// Listen address.
    pub http_addr: SocketAddr,
    /// Policy file; `None` uses the compiled example file.
    pub policy_file: Option<PathBuf>,
    /// How often the policy file's timestamp is checked.
    pub policy_poll: Duration,
    /// Bearer key of the admin API (at least 16 characters).
    pub admin_key: Option<String>,
    /// Admin API without a key (local development only).
    pub allow_anonymous_admin: bool,
    /// Log raw prompts (debugging only; off by default, logs carry hashes).
    pub log_prompts: bool,
    /// Bytes the stream scanner holds back.
    pub stream_holdback: usize,
    /// Postgres URL; `None` keeps decisions in memory only.
    pub database_url: Option<String>,
    /// Schema for the tables.
    pub db_schema: Option<String>,
    /// Pool size.
    pub db_pool_max: usize,
    /// Extra CA bundle for Postgres.
    pub database_ca_file: Option<String>,
    /// Run migrations in `serve` before starting.
    pub migrate_on_start: bool,
    /// Redis URL (`redis://` or `rediss://`); `None` keeps limits and budgets in process.
    pub redis_url: Option<String>,
    /// Redis key prefix.
    pub redis_key_prefix: String,
    /// PEM roots for `rediss://` (`REDIS_CA_CERT` text or `REDIS_CA_FILE`).
    pub redis_ca_pem: Option<Vec<u8>>,
    /// Kafka; `None` without `KAFKA_BOOTSTRAP_SERVERS`.
    pub kafka: Option<KafkaSettings>,
    /// Decisions kept in memory for the admin API when there is no database.
    pub decisions_memory: usize,
    /// Largest request body.
    pub max_body_bytes: usize,
    /// Time for a request from its body until its reply (a stream: until its first event), and
    /// before that the same time for the body to arrive. A running stream
    /// has no total limit; it ends when the provider is silent for `first_byte_timeout_ms`.
    pub request_timeout: Duration,
    /// First retry delay.
    pub retry_base: Duration,
    /// Largest retry delay.
    pub retry_cap: Duration,
    /// JSON logs (`LOG_FORMAT=json`) or text.
    pub log_json: bool,
    /// Origin allowed by CORS (off when unset; the UI is served behind the same origin).
    pub cors_origin: Option<String>,
    /// Replica name (logs, Kafka client id).
    pub instance_id: String,
}

fn parse<T: std::str::FromStr>(env: &dyn VarSource, name: &str, default: T) -> Result<T, ConfigError>
where
    T::Err: std::fmt::Display,
{
    match env.var(name) {
        None => Ok(default),
        Some(v) => v.trim().parse().map_err(|e| ConfigError(format!("{name}={v:?}: {e}"))),
    }
}

fn flag(env: &dyn VarSource, name: &str, default: bool) -> Result<bool, ConfigError> {
    match env.var(name).map(|v| v.trim().to_ascii_lowercase()) {
        None => Ok(default),
        Some(v) if ["1", "true", "yes", "on"].contains(&v.as_str()) => Ok(true),
        Some(v) if ["0", "false", "no", "off"].contains(&v.as_str()) => Ok(false),
        Some(v) => Err(ConfigError(format!("{name}={v:?}: expected true or false"))),
    }
}

fn string(env: &dyn VarSource, name: &str, default: &str) -> String {
    env.var(name).unwrap_or_else(|| default.to_string())
}

/// Parses `k=v;k=v` (also accepts newlines) into pairs.
pub fn parse_properties(raw: &str) -> Result<Vec<(String, String)>, ConfigError> {
    raw.split([';', '\n'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|kv| {
            let (k, v) = kv
                .split_once('=')
                .ok_or_else(|| ConfigError(format!("KAFKA_EXTRA_PROPERTIES entry {kv:?} is not key=value")))?;
            Ok((k.trim().to_string(), v.trim().to_string()))
        })
        .collect()
}

/// Hides the password of a URL for logs.
pub fn redact_url(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(s), Some(at)) if at > s => {
            let creds = &url[s + 3..at];
            match creds.split_once(':') {
                Some((user, _)) => format!("{}{}:***{}", &url[..s + 3], user, &url[at..]),
                None => url.to_string(),
            }
        }
        _ => url.to_string(),
    }
}

fn kafka(env: &dyn VarSource, instance_id: &str) -> Result<Option<KafkaSettings>, ConfigError> {
    let Some(brokers) = env.var("KAFKA_BOOTSTRAP_SERVERS").or_else(|| env.var("KAFKA_BROKERS")) else {
        return Ok(None);
    };
    let security_protocol = string(env, "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").to_uppercase();
    if !["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"].contains(&security_protocol.as_str()) {
        return Err(ConfigError(format!("KAFKA_SECURITY_PROTOCOL {security_protocol:?} is not supported")));
    }
    let sasl_mechanism = env.var("KAFKA_SASL_MECHANISM").map(|m| m.to_uppercase());
    let sasl_username = env.var("KAFKA_SASL_USERNAME");
    let sasl_password = env.var("KAFKA_SASL_PASSWORD");
    if security_protocol.starts_with("SASL") {
        let mech = sasl_mechanism
            .as_deref()
            .ok_or_else(|| ConfigError(format!("KAFKA_SASL_MECHANISM is required with {security_protocol}")))?;
        if !["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"].contains(&mech) {
            return Err(ConfigError(format!("KAFKA_SASL_MECHANISM {mech:?} is not supported")));
        }
        if mech != "OAUTHBEARER" && (sasl_username.is_none() || sasl_password.is_none()) {
            return Err(ConfigError(format!("KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required with {mech}")));
        }
    } else if sasl_mechanism.is_some() {
        return Err(ConfigError("KAFKA_SASL_MECHANISM needs a SASL_ security protocol".into()));
    }
    let extra = env.var("KAFKA_EXTRA_PROPERTIES").map(|r| parse_properties(&r)).transpose()?.unwrap_or_default();
    let topic_prefix = string(env, "KAFKA_TOPIC_PREFIX", "guard.");
    if !topic_prefix.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)) {
        return Err(ConfigError(format!("KAFKA_TOPIC_PREFIX {topic_prefix:?} has invalid characters")));
    }
    let partitions = parse(env, "KAFKA_PARTITIONS", 3)?;
    let replication = parse(env, "KAFKA_REPLICATION_FACTOR", 1)?;
    if !(1..=1000).contains(&partitions) || !(1..=10).contains(&replication) {
        return Err(ConfigError("KAFKA_PARTITIONS or KAFKA_REPLICATION_FACTOR out of range".into()));
    }
    Ok(Some(KafkaSettings {
        brokers,
        security_protocol,
        sasl_mechanism,
        sasl_username,
        sasl_password,
        ssl_ca_location: env.var("KAFKA_SSL_CA_LOCATION"),
        extra,
        topic_prefix,
        analytics_group: string(env, "KAFKA_ANALYTICS_GROUP", "guard-analytics"),
        partitions,
        replication,
        create_topics: flag(env, "KAFKA_CREATE_TOPICS", true)?,
        client_id: string(env, "KAFKA_CLIENT_ID", &format!("llm-guardrail-proxy-{instance_id}")),
    }))
}

impl Config {
    /// Reads the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_source(&ProcessEnv)
    }

    /// Reads and validates settings from `env`.
    pub fn from_source(env: &dyn VarSource) -> Result<Self, ConfigError> {
        let http_addr = parse(env, "HTTP_ADDR", SocketAddr::from(([0, 0, 0, 0], 8080)))?;

        let database_url = env.var("DATABASE_URL");
        if let Some(url) = &database_url {
            if !(url.starts_with("postgres://") || url.starts_with("postgresql://")) {
                return Err(ConfigError("DATABASE_URL must start with postgres:// or postgresql://".into()));
            }
            if let Some(mode) = url.split(['?', '&']).find_map(|kv| kv.strip_prefix("sslmode=")) {
                if !["disable", "prefer", "require", "verify-ca", "verify-full"].contains(&mode) {
                    return Err(ConfigError(format!("unsupported sslmode {mode:?} in DATABASE_URL")));
                }
            }
        }
        let db_schema = env.var("DB_SCHEMA");
        if let Some(s) = &db_schema {
            let ok = s.len() <= 63
                && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                && !s.starts_with(|c: char| c.is_ascii_digit());
            if !ok {
                return Err(ConfigError(format!("DB_SCHEMA {s:?} must be a lower case identifier")));
            }
        }

        let redis_url = env.var("REDIS_URL");
        if let Some(u) = &redis_url {
            if !(u.starts_with("redis://") || u.starts_with("rediss://")) {
                return Err(ConfigError("REDIS_URL must start with redis:// or rediss://".into()));
            }
            use redis::IntoConnectionInfo;
            if let Err(e) = u.as_str().into_connection_info() {
                return Err(ConfigError(format!(
                    "REDIS_URL cannot be read ({e}); percent-encode special characters of the password, / as %2F"
                )));
            }
        }
        let redis_ca_pem = match (env.var("REDIS_CA_CERT"), env.var("REDIS_CA_FILE")) {
            (Some(pem), _) => Some(pem.into_bytes()),
            (None, Some(path)) => {
                Some(std::fs::read(&path).map_err(|e| ConfigError(format!("REDIS_CA_FILE {path:?}: {e}")))?)
            }
            (None, None) => None,
        };
        if let Some(pem) = &redis_ca_pem {
            if !String::from_utf8_lossy(pem).contains("-----BEGIN CERTIFICATE-----") {
                return Err(ConfigError("REDIS_CA_CERT / REDIS_CA_FILE must hold a PEM certificate".into()));
            }
        }
        let redis_key_prefix = string(env, "REDIS_KEY_PREFIX", "guard:");
        if redis_key_prefix.contains(char::is_whitespace) {
            return Err(ConfigError("REDIS_KEY_PREFIX must not contain spaces".into()));
        }

        let instance_id = env
            .var("INSTANCE_ID")
            .or_else(|| env.var("POD_NAME"))
            .or_else(|| env.var("HOSTNAME"))
            .unwrap_or_else(|| format!("guard-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]));
        let kafka = kafka(env, &instance_id)?;

        let admin_key = env.var("GUARD_ADMIN_KEY");
        if admin_key.as_ref().is_some_and(|k| k.len() < 16) {
            return Err(ConfigError("GUARD_ADMIN_KEY must be at least 16 characters".into()));
        }
        let allow_anonymous_admin = flag(env, "GUARD_ALLOW_ANONYMOUS_ADMIN", false)?;

        let stream_holdback = parse(env, "STREAM_HOLDBACK_BYTES", crate::stream::scanner::DEFAULT_HOLDBACK)?;
        if !(16..=4096).contains(&stream_holdback) {
            return Err(ConfigError("STREAM_HOLDBACK_BYTES must be between 16 and 4096".into()));
        }
        let decisions_memory = parse(env, "DECISIONS_MEMORY", 10_000usize)?;
        if !(100..=1_000_000).contains(&decisions_memory) {
            return Err(ConfigError("DECISIONS_MEMORY must be between 100 and 1000000".into()));
        }
        let retry_base = Duration::from_millis(parse(env, "RETRY_BASE_MS", 200)?);
        let retry_cap = Duration::from_millis(parse(env, "RETRY_CAP_MS", 5_000)?);
        if retry_base.is_zero() || retry_cap < retry_base {
            return Err(ConfigError("RETRY_BASE_MS must be positive and at most RETRY_CAP_MS".into()));
        }
        let log_json = match string(env, "LOG_FORMAT", "json").to_lowercase().as_str() {
            "json" => true,
            "text" | "pretty" => false,
            other => return Err(ConfigError(format!("LOG_FORMAT {other:?}: use json or text"))),
        };

        Ok(Self {
            http_addr,
            policy_file: env.var("POLICY_FILE").map(PathBuf::from),
            policy_poll: Duration::from_secs(parse(env, "POLICY_POLL_SECS", 2)?.max(1)),
            admin_key,
            allow_anonymous_admin,
            log_prompts: flag(env, "GUARD_LOG_PROMPTS", false)?,
            stream_holdback,
            database_url,
            db_schema,
            db_pool_max: parse(env, "DB_POOL_MAX", 8)?,
            database_ca_file: env.var("DATABASE_CA_FILE"),
            migrate_on_start: flag(env, "MIGRATE_ON_START", false)?,
            redis_url,
            redis_key_prefix,
            redis_ca_pem,
            kafka,
            decisions_memory,
            max_body_bytes: parse(env, "MAX_BODY_BYTES", 4 * 1024 * 1024)?,
            request_timeout: Duration::from_secs(parse(env, "REQUEST_TIMEOUT_SECS", 300)?.max(1)),
            retry_base,
            retry_cap,
            log_json,
            cors_origin: env.var("CORS_ALLOW_ORIGIN"),
            instance_id,
        })
    }

    /// One line summary for the startup log (no secrets).
    pub fn summary(&self) -> String {
        format!(
            "policies={} store={} redis={} kafka={} admin={} instance={}",
            self.policy_file.as_ref().map_or_else(|| "builtin".to_string(), |p| p.display().to_string()),
            self.database_url.as_deref().map(redact_url).unwrap_or_else(|| "memory".into()),
            self.redis_url.as_deref().map(redact_url).unwrap_or_else(|| "off".into()),
            self.kafka
                .as_ref()
                .map(|k| format!("{} ({})", k.brokers, k.security_protocol))
                .unwrap_or_else(|| "off".into()),
            if self.admin_key.is_some() {
                "key"
            } else if self.allow_anonymous_admin {
                "anonymous"
            } else {
                "disabled"
            },
            self.instance_id,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn defaults_run_offline_in_memory() {
        let c = Config::from_source(&env(&[])).unwrap();
        assert!(c.database_url.is_none() && c.redis_url.is_none() && c.kafka.is_none());
        assert!(c.policy_file.is_none() && c.admin_key.is_none() && !c.allow_anonymous_admin && !c.log_prompts);
        assert_eq!(c.redis_key_prefix, "guard:");
        assert_eq!(c.http_addr.port(), 8080);
        assert_eq!(c.stream_holdback, 128);
        assert!(c.summary().contains("admin=disabled"));
    }

    #[test]
    fn admin_key_length_and_flags() {
        assert!(Config::from_source(&env(&[("GUARD_ADMIN_KEY", "short")])).is_err());
        let c = Config::from_source(&env(&[("GUARD_ADMIN_KEY", "admin-key-0123456789")])).unwrap();
        assert!(c.summary().contains("admin=key"));
        assert!(Config::from_source(&env(&[("GUARD_LOG_PROMPTS", "maybe")])).is_err());
        assert!(Config::from_source(&env(&[("STREAM_HOLDBACK_BYTES", "8")])).is_err());
        assert!(Config::from_source(&env(&[("LOG_FORMAT", "xml")])).is_err());
        assert!(Config::from_source(&env(&[("RETRY_BASE_MS", "900"), ("RETRY_CAP_MS", "100")])).is_err());
    }

    #[test]
    fn database_url_and_sslmode_are_checked() {
        let ok = env(&[("DATABASE_URL", "postgresql://u:p@db:5432/guardproxy?sslmode=require")]);
        let c = Config::from_source(&ok).unwrap();
        assert!(c.summary().contains("u:***@db"));
        assert!(
            Config::from_source(&env(&[(
                "DATABASE_URL",
                "postgres://u:p@db/x?application_name=a&sslmode=verify-full"
            )]))
            .is_ok()
        );
        assert!(Config::from_source(&env(&[("DATABASE_URL", "postgresql://u:p@db/x?sslmode=sometimes")])).is_err());
        assert!(Config::from_source(&env(&[("DATABASE_URL", "mysql://db/x")])).is_err());
        assert!(Config::from_source(&env(&[("DB_SCHEMA", "Bad-Schema")])).is_err());
    }

    #[test]
    fn redis_tls_urls_and_private_ca() {
        let c = Config::from_source(&env(&[("REDIS_URL", "rediss://:secret@cache.example.net:6380/13")])).unwrap();
        assert!(c.redis_url.unwrap().starts_with("rediss://"));
        assert!(Config::from_source(&env(&[("REDIS_URL", "http://cache")])).is_err());
        let e = Config::from_source(&env(&[("REDIS_URL", "rediss://:ab/cdEF=@cache.example.net:6380/0")])).unwrap_err();
        assert!(e.0.contains("%2F") && !e.0.contains("cdEF"), "{e}");
        assert!(Config::from_source(&env(&[("REDIS_URL", "rediss://:ab%2FcdEF=@cache.example.net:6380/0")])).is_ok());
        let pem = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        assert!(Config::from_source(&env(&[("REDIS_CA_CERT", pem)])).unwrap().redis_ca_pem.is_some());
        assert!(Config::from_source(&env(&[("REDIS_CA_CERT", "nope")])).is_err());
        assert!(Config::from_source(&env(&[("REDIS_CA_FILE", "/nonexistent/ca.pem")])).is_err());
        assert!(Config::from_source(&env(&[("REDIS_KEY_PREFIX", "a b")])).is_err());
    }

    #[test]
    fn kafka_plaintext_defaults_and_topic_names() {
        let c =
            Config::from_source(&env(&[("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), ("INSTANCE_ID", "a1")])).unwrap();
        let k = c.kafka.unwrap();
        assert_eq!(k.security_protocol, "PLAINTEXT");
        assert_eq!(k.decisions_topic(), "guard.decisions");
        assert_eq!(k.dlt_topic(), "guard.decisions.dlt");
        assert_eq!(k.client_id, "llm-guardrail-proxy-a1");
        let props = k.client_properties();
        assert!(props.contains(&("security.protocol".into(), "plaintext".into())));
        assert!(!props.iter().any(|(key, _)| key.starts_with("sasl") || key.starts_with("ssl")));
        let alias = Config::from_source(&env(&[("KAFKA_BROKERS", "b:9092")])).unwrap();
        assert_eq!(alias.kafka.unwrap().brokers, "b:9092");
    }

    #[test]
    fn kafka_sasl_ssl_for_event_hubs() {
        let c = Config::from_source(&env(&[
            ("KAFKA_BOOTSTRAP_SERVERS", "ns.servicebus.windows.net:9093"),
            ("KAFKA_SECURITY_PROTOCOL", "sasl_ssl"),
            ("KAFKA_SASL_MECHANISM", "plain"),
            ("KAFKA_SASL_USERNAME", "$ConnectionString"),
            ("KAFKA_SASL_PASSWORD", "Endpoint=sb://ns/;SharedAccessKey=x"),
            ("KAFKA_EXTRA_PROPERTIES", "socket.keepalive.enable=true; client.id=override"),
        ]))
        .unwrap();
        let props = c.kafka.unwrap().client_properties();
        assert!(props.contains(&("security.protocol".into(), "sasl_ssl".into())));
        assert!(props.contains(&("sasl.mechanism".into(), "PLAIN".into())));
        assert!(props.contains(&("sasl.username".into(), "$ConnectionString".into())));
        assert!(props.contains(&("ssl.ca.location".into(), "probe".into())));
        assert_eq!(props.iter().filter(|(k, _)| k == "client.id").count(), 1);
        assert!(props.contains(&("client.id".into(), "override".into())));
    }

    #[test]
    fn kafka_sasl_needs_mechanism_and_credentials() {
        let base = [("KAFKA_BOOTSTRAP_SERVERS", "b:9096"), ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")];
        assert!(Config::from_source(&env(&base)).is_err());
        let mut v = base.to_vec();
        v.push(("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"));
        assert!(Config::from_source(&env(&v)).unwrap_err().0.contains("USERNAME"));
        let mut o = base.to_vec();
        o.push(("KAFKA_SASL_MECHANISM", "OAUTHBEARER"));
        assert!(Config::from_source(&env(&o)).is_ok());
        let plain_with_mech = [("KAFKA_BOOTSTRAP_SERVERS", "b:9092"), ("KAFKA_SASL_MECHANISM", "PLAIN")];
        assert!(Config::from_source(&env(&plain_with_mech)).is_err());
        assert!(
            Config::from_source(&env(&[("KAFKA_BOOTSTRAP_SERVERS", "b"), ("KAFKA_SECURITY_PROTOCOL", "TLS")])).is_err()
        );
        assert!(
            Config::from_source(&env(&[("KAFKA_BOOTSTRAP_SERVERS", "b"), ("KAFKA_TOPIC_PREFIX", "bad prefix")]))
                .is_err()
        );
        assert!(Config::from_source(&env(&[("KAFKA_BOOTSTRAP_SERVERS", "b"), ("KAFKA_PARTITIONS", "0")])).is_err());
        assert!(parse_properties("a=1;b").is_err());
    }

    #[test]
    fn urls_are_redacted_for_logs() {
        assert_eq!(redact_url("postgresql://u:secret@h/db"), "postgresql://u:***@h/db");
        assert_eq!(redact_url("rediss://:token@h:6380/13"), "rediss://:***@h:6380/13");
        assert_eq!(redact_url("redis://h:6379"), "redis://h:6379");
    }
}
