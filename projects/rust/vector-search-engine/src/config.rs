// Author: Animesh Kumar Dubey

//! Configuration from environment variables, validated at startup.
//!
//! Every setting has a default that works on a laptop (in-memory store, offline
//! stand-in models, no Redis, no Kafka). Production settings come from the same
//! variables: `DATABASE_URL` with `sslmode`, `REDIS_URL` with `rediss://`, and the
//! `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_*` family for MSK, Event Hubs or Managed Kafka.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use crate::engine::EngineSettings;
use crate::index::HnswParams;
use crate::text::ChunkParams;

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

/// Which embedder to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmbeddingsProvider {
    /// Feature hashing, offline and deterministic (stand-in).
    Hashing,
    /// OpenAI embeddings API.
    OpenAi,
}

/// Which answer generator to use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmProvider {
    /// Extractive answerer, offline and deterministic (stand-in).
    Extractive,
    /// OpenAI chat completions.
    OpenAi,
    /// Anthropic messages.
    Anthropic,
}

/// Model provider settings.
#[derive(Debug, Clone, PartialEq)]
pub struct ModelSettings {
    /// Embedder.
    pub embeddings: EmbeddingsProvider,
    /// Generator.
    pub llm: LlmProvider,
    /// Dimension of the hashing embedder.
    pub hashing_dim: usize,
    /// OpenAI key.
    pub openai_api_key: Option<String>,
    /// OpenAI base URL.
    pub openai_base_url: String,
    /// OpenAI chat model.
    pub openai_model: String,
    /// OpenAI embedding model.
    pub openai_embed_model: String,
    /// OpenAI embedding dimension.
    pub openai_embed_dim: usize,
    /// Anthropic key.
    pub anthropic_api_key: Option<String>,
    /// Anthropic base URL.
    pub anthropic_base_url: String,
    /// Anthropic model.
    pub anthropic_model: String,
    /// Timeout of one model call.
    pub timeout: Duration,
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
    /// Topic prefix, `vse.` by default.
    pub topic_prefix: String,
    /// Group of the ingestion consumer.
    pub ingest_group: String,
    /// Run the ingestion consumer in `serve`.
    pub ingest_enabled: bool,
    /// Run the replica sync consumer in `serve`.
    pub sync_enabled: bool,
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
    /// Ingestion topic.
    pub fn upsert_topic(&self) -> String {
        format!("{}vectors.upsert", self.topic_prefix)
    }
    /// Dead-letter topic of the ingestion topic.
    pub fn dlt_topic(&self) -> String {
        format!("{}vectors.upsert.dlt", self.topic_prefix)
    }
    /// Change events topic.
    pub fn changed_topic(&self) -> String {
        format!("{}collection.changed", self.topic_prefix)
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

/// Rate limit settings.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateLimit {
    /// Tokens per second per API key.
    pub rps: f64,
    /// Bucket size.
    pub burst: u32,
}

/// All settings.
#[derive(Debug, Clone)]
pub struct Config {
    /// Listen address.
    pub http_addr: SocketAddr,
    /// Postgres URL; `None` runs in memory.
    pub database_url: Option<String>,
    /// Schema for the tables.
    pub db_schema: Option<String>,
    /// Pool size.
    pub db_pool_max: usize,
    /// Extra CA bundle for Postgres.
    pub database_ca_file: Option<String>,
    /// Run migrations in `serve` before loading.
    pub migrate_on_start: bool,
    /// Redis URL (`redis://` or `rediss://`); `None` disables cache and shared limits.
    pub redis_url: Option<String>,
    /// Redis key prefix.
    pub redis_key_prefix: String,
    /// PEM roots for `rediss://` (`REDIS_CA_CERT` text or `REDIS_CA_FILE`); web PKI roots otherwise.
    pub redis_ca_pem: Option<Vec<u8>>,
    /// Kafka; `None` without `KAFKA_BROKERS`.
    pub kafka: Option<KafkaSettings>,
    /// Accepted API keys.
    pub api_keys: Vec<String>,
    /// Serve without API keys (local development only).
    pub allow_anonymous: bool,
    /// Per key rate limit.
    pub rate_limit: RateLimit,
    /// Models.
    pub models: ModelSettings,
    /// Engine tuning.
    pub engine: EngineSettings,
    /// Snapshot interval.
    pub snapshot_interval: Duration,
    /// Reconcile interval.
    pub reconcile_interval: Duration,
    /// JSON logs (`LOG_FORMAT=json`) or text.
    pub log_json: bool,
    /// Load the bundled corpus into this collection at startup when it is empty.
    pub seed_collection: Option<String>,
    /// Largest request body.
    pub max_body_bytes: usize,
    /// Request timeout.
    pub request_timeout: Duration,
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
            let ok = !s.is_empty()
                && s.len() <= 63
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

        // KAFKA_BOOTSTRAP_SERVERS is the name the shared Terraform writes into the runtime secret.
        let kafka = match env.var("KAFKA_BROKERS").or_else(|| env.var("KAFKA_BOOTSTRAP_SERVERS")) {
            None => None,
            Some(brokers) => {
                let security_protocol = string(env, "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").to_uppercase();
                if !["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"].contains(&security_protocol.as_str()) {
                    return Err(ConfigError(format!("KAFKA_SECURITY_PROTOCOL {security_protocol:?} is not supported")));
                }
                let sasl_mechanism = env.var("KAFKA_SASL_MECHANISM").map(|m| m.to_uppercase());
                let sasl_username = env.var("KAFKA_SASL_USERNAME");
                let sasl_password = env.var("KAFKA_SASL_PASSWORD");
                if security_protocol.starts_with("SASL") {
                    let mech = sasl_mechanism.as_deref().ok_or_else(|| {
                        ConfigError(format!("KAFKA_SASL_MECHANISM is required with {security_protocol}"))
                    })?;
                    if !["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"].contains(&mech) {
                        return Err(ConfigError(format!("KAFKA_SASL_MECHANISM {mech:?} is not supported")));
                    }
                    if mech != "OAUTHBEARER" && (sasl_username.is_none() || sasl_password.is_none()) {
                        return Err(ConfigError(format!(
                            "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required with {mech}"
                        )));
                    }
                } else if sasl_mechanism.is_some() {
                    return Err(ConfigError("KAFKA_SASL_MECHANISM needs a SASL_ security protocol".into()));
                }
                let extra =
                    env.var("KAFKA_EXTRA_PROPERTIES").map(|r| parse_properties(&r)).transpose()?.unwrap_or_default();
                let topic_prefix = string(env, "KAFKA_TOPIC_PREFIX", "vse.");
                if !topic_prefix.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)) {
                    return Err(ConfigError(format!("KAFKA_TOPIC_PREFIX {topic_prefix:?} has invalid characters")));
                }
                let partitions = parse(env, "KAFKA_PARTITIONS", 3)?;
                let replication = parse(env, "KAFKA_REPLICATION_FACTOR", 1)?;
                if !(1..=1000).contains(&partitions) || !(1..=10).contains(&replication) {
                    return Err(ConfigError("KAFKA_PARTITIONS or KAFKA_REPLICATION_FACTOR out of range".into()));
                }
                Some(KafkaSettings {
                    brokers,
                    security_protocol,
                    sasl_mechanism,
                    sasl_username,
                    sasl_password,
                    ssl_ca_location: env.var("KAFKA_SSL_CA_LOCATION"),
                    extra,
                    topic_prefix,
                    ingest_group: string(env, "KAFKA_INGEST_GROUP", "vse-ingest"),
                    ingest_enabled: flag(env, "KAFKA_INGEST_ENABLED", true)?,
                    sync_enabled: flag(env, "KAFKA_SYNC_ENABLED", true)?,
                    partitions,
                    replication,
                    create_topics: flag(env, "KAFKA_CREATE_TOPICS", true)?,
                    client_id: string(env, "KAFKA_CLIENT_ID", "vector-search-engine"),
                })
            }
        };

        let api_keys: Vec<String> = env
            .var("VSE_API_KEYS")
            .map(|v| v.split(',').map(|k| k.trim().to_string()).filter(|k| !k.is_empty()).collect())
            .unwrap_or_default();
        if let Some(short) = api_keys.iter().find(|k| k.len() < 16) {
            return Err(ConfigError(format!("API keys must be at least 16 characters ({} given)", short.len())));
        }
        let allow_anonymous = flag(env, "VSE_ALLOW_ANONYMOUS", false)?;
        if api_keys.is_empty() && !allow_anonymous {
            return Err(ConfigError("set VSE_API_KEYS, or VSE_ALLOW_ANONYMOUS=true for local development".into()));
        }
        let rate_limit =
            RateLimit { rps: parse(env, "RATE_LIMIT_RPS", 20.0)?, burst: parse(env, "RATE_LIMIT_BURST", 40)? };
        if !(rate_limit.rps > 0.0 && rate_limit.rps.is_finite()) || rate_limit.burst == 0 {
            return Err(ConfigError("RATE_LIMIT_RPS and RATE_LIMIT_BURST must be positive".into()));
        }

        let embeddings = match string(env, "EMBEDDINGS_PROVIDER", "hashing").to_lowercase().as_str() {
            "hashing" | "offline" => EmbeddingsProvider::Hashing,
            "openai" => EmbeddingsProvider::OpenAi,
            other => return Err(ConfigError(format!("EMBEDDINGS_PROVIDER {other:?}: use hashing or openai"))),
        };
        let llm = match string(env, "LLM_PROVIDER", "extractive").to_lowercase().as_str() {
            "extractive" | "offline" => LlmProvider::Extractive,
            "openai" => LlmProvider::OpenAi,
            "anthropic" => LlmProvider::Anthropic,
            other => return Err(ConfigError(format!("LLM_PROVIDER {other:?}: use extractive, openai or anthropic"))),
        };
        let models = ModelSettings {
            embeddings,
            llm,
            hashing_dim: parse(env, "HASHING_DIM", 384)?,
            openai_api_key: env.var("OPENAI_API_KEY"),
            openai_base_url: string(env, "OPENAI_BASE_URL", "https://api.openai.com/v1"),
            openai_model: string(env, "OPENAI_MODEL", "gpt-4o-mini"),
            openai_embed_model: string(env, "OPENAI_EMBED_MODEL", "text-embedding-3-small"),
            openai_embed_dim: parse(env, "OPENAI_EMBED_DIM", 1536)?,
            anthropic_api_key: env.var("ANTHROPIC_API_KEY"),
            anthropic_base_url: string(env, "ANTHROPIC_BASE_URL", "https://api.anthropic.com"),
            anthropic_model: string(env, "ANTHROPIC_MODEL", "claude-sonnet-5-5"),
            timeout: Duration::from_secs(parse(env, "MODEL_TIMEOUT_SECS", 60)?),
        };
        if !(8..=8192).contains(&models.hashing_dim) || !(8..=8192).contains(&models.openai_embed_dim) {
            return Err(ConfigError("embedding dimensions must be between 8 and 8192".into()));
        }
        if (embeddings == EmbeddingsProvider::OpenAi || llm == LlmProvider::OpenAi) && models.openai_api_key.is_none() {
            return Err(ConfigError("OPENAI_API_KEY is required for the openai provider".into()));
        }
        if llm == LlmProvider::Anthropic && models.anthropic_api_key.is_none() {
            return Err(ConfigError("ANTHROPIC_API_KEY is required for the anthropic provider".into()));
        }

        let defaults = EngineSettings::default();
        let params = HnswParams {
            m: parse(env, "HNSW_M", defaults.default_params.m)?,
            ef_construction: parse(env, "HNSW_EF_CONSTRUCTION", defaults.default_params.ef_construction)?,
            ef_search: parse(env, "HNSW_EF_SEARCH", defaults.default_params.ef_search)?,
            seed: defaults.default_params.seed,
        };
        params.validate().map_err(|e| ConfigError(e.to_string()))?;
        let min_support: f64 = parse(env, "MIN_SUPPORT", defaults.min_support)?;
        if !(0.0..=1.0).contains(&min_support) {
            return Err(ConfigError("MIN_SUPPORT must be between 0 and 1".into()));
        }
        let max_tombstone_ratio: f64 = parse(env, "COMPACTION_TOMBSTONE_RATIO", defaults.max_tombstone_ratio)?;
        if !(0.01..=0.9).contains(&max_tombstone_ratio) {
            return Err(ConfigError("COMPACTION_TOMBSTONE_RATIO must be between 0.01 and 0.9".into()));
        }
        let chunk = ChunkParams {
            max_words: parse(env, "CHUNK_MAX_WORDS", defaults.chunk.max_words)?,
            overlap_sentences: parse(env, "CHUNK_OVERLAP_SENTENCES", defaults.chunk.overlap_sentences)?,
        };
        if !(20..=2000).contains(&chunk.max_words) || chunk.overlap_sentences > 5 {
            return Err(ConfigError("CHUNK_MAX_WORDS must be 20..2000 and CHUNK_OVERLAP_SENTENCES at most 5".into()));
        }
        let answer_k = parse(env, "ANSWER_K", defaults.answer_k)?;
        if !(1..=20).contains(&answer_k) {
            return Err(ConfigError("ANSWER_K must be between 1 and 20".into()));
        }
        let instance_id = env
            .var("INSTANCE_ID")
            .or_else(|| env.var("POD_NAME"))
            .or_else(|| env.var("HOSTNAME"))
            .unwrap_or_else(|| format!("vse-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]));
        let engine = EngineSettings {
            chunk,
            answer_k,
            min_support,
            answer_max_tokens: parse(env, "ANSWER_MAX_TOKENS", defaults.answer_max_tokens)?,
            max_tombstone_ratio,
            min_tombstones: parse(env, "COMPACTION_MIN_TOMBSTONES", defaults.min_tombstones)?,
            cache_ttl: Duration::from_secs(parse(env, "CACHE_TTL_SECS", defaults.cache_ttl.as_secs())?),
            max_k: defaults.max_k,
            default_params: params,
            instance_id,
        };

        let log_json = match string(env, "LOG_FORMAT", "json").to_lowercase().as_str() {
            "json" => true,
            "text" | "pretty" => false,
            other => return Err(ConfigError(format!("LOG_FORMAT {other:?}: use json or text"))),
        };

        let redis_key_prefix = string(env, "REDIS_KEY_PREFIX", "vse:");
        if redis_key_prefix.contains(char::is_whitespace) {
            return Err(ConfigError("REDIS_KEY_PREFIX must not contain spaces".into()));
        }

        Ok(Self {
            http_addr,
            database_url,
            db_schema,
            db_pool_max: parse(env, "DB_POOL_MAX", 16)?,
            database_ca_file: env.var("DATABASE_CA_FILE"),
            migrate_on_start: flag(env, "MIGRATE_ON_START", false)?,
            redis_url,
            redis_key_prefix,
            redis_ca_pem,
            kafka,
            api_keys,
            allow_anonymous,
            rate_limit,
            models,
            engine,
            snapshot_interval: Duration::from_secs(parse(env, "SNAPSHOT_INTERVAL_SECS", 60)?.max(1)),
            reconcile_interval: Duration::from_secs(parse(env, "RECONCILE_INTERVAL_SECS", 30)?.max(1)),
            log_json,
            seed_collection: env.var("SEED_COLLECTION"),
            max_body_bytes: parse(env, "MAX_BODY_BYTES", 16 * 1024 * 1024)?,
            request_timeout: Duration::from_secs(parse(env, "REQUEST_TIMEOUT_SECS", 120)?.max(1)),
        })
    }

    /// One line summary for the startup log (no secrets).
    pub fn summary(&self) -> String {
        format!(
            "store={} redis={} kafka={} embeddings={:?} llm={:?} api_keys={} instance={}",
            self.database_url.as_deref().map(redact_url).unwrap_or_else(|| "memory".into()),
            self.redis_url.as_deref().map(redact_url).unwrap_or_else(|| "off".into()),
            self.kafka
                .as_ref()
                .map(|k| format!("{} ({})", k.brokers, k.security_protocol))
                .unwrap_or_else(|| "off".into()),
            self.models.embeddings,
            self.models.llm,
            self.api_keys.len(),
            self.engine.instance_id,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        let mut m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        m.entry("VSE_ALLOW_ANONYMOUS".into()).or_insert_with(|| "true".into());
        m
    }

    #[test]
    fn defaults_run_in_memory_and_offline() {
        let c = Config::from_source(&env(&[])).unwrap();
        assert!(c.database_url.is_none() && c.redis_url.is_none() && c.kafka.is_none());
        assert_eq!(c.models.embeddings, EmbeddingsProvider::Hashing);
        assert_eq!(c.models.llm, LlmProvider::Extractive);
        assert_eq!(c.models.openai_model, "gpt-4o-mini");
        assert_eq!(c.models.openai_embed_model, "text-embedding-3-small");
        assert_eq!(c.models.anthropic_model, "claude-sonnet-5-5");
        assert_eq!(c.redis_key_prefix, "vse:");
        assert_eq!(c.http_addr.port(), 8080);
    }

    #[test]
    fn api_keys_are_required_unless_anonymous_is_allowed() {
        let mut m = HashMap::new();
        assert!(Config::from_source(&m).is_err());
        m.insert("VSE_API_KEYS".to_string(), "short".to_string());
        assert!(Config::from_source(&m).unwrap_err().0.contains("16 characters"));
        m.insert("VSE_API_KEYS".to_string(), "key-aaaaaaaaaaaaaaaa, key-bbbbbbbbbbbbbbbb".to_string());
        assert_eq!(Config::from_source(&m).unwrap().api_keys.len(), 2);
    }

    #[test]
    fn database_url_and_sslmode_are_checked() {
        let ok = env(&[("DATABASE_URL", "postgresql://u:p@db:5432/vectorsearch?sslmode=require")]);
        assert!(Config::from_source(&ok).is_ok());
        let ok = env(&[("DATABASE_URL", "postgres://u:p@db/x?application_name=a&sslmode=verify-full")]);
        assert!(Config::from_source(&ok).is_ok());
        let bad = env(&[("DATABASE_URL", "postgresql://u:p@db/x?sslmode=sometimes")]);
        assert!(Config::from_source(&bad).is_err());
        assert!(Config::from_source(&env(&[("DATABASE_URL", "mysql://db/x")])).is_err());
        assert!(Config::from_source(&env(&[("DB_SCHEMA", "Bad-Schema")])).is_err());
    }

    #[test]
    fn redis_accepts_tls_urls() {
        let c = Config::from_source(&env(&[("REDIS_URL", "rediss://:secret@cache.example.net:6380/0")])).unwrap();
        assert!(c.redis_url.unwrap().starts_with("rediss://"));
        assert!(Config::from_source(&env(&[("REDIS_URL", "http://cache")])).is_err());
    }

    #[test]
    fn redis_ca_must_be_pem_and_bootstrap_alias_is_read() {
        let pem = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        let c = Config::from_source(&env(&[("REDIS_CA_CERT", pem)])).unwrap();
        assert_eq!(c.redis_ca_pem.as_deref(), Some(pem.as_bytes()));
        assert!(Config::from_source(&env(&[("REDIS_CA_CERT", "not a certificate")])).is_err());
        assert!(Config::from_source(&env(&[("REDIS_CA_FILE", "/nonexistent/ca.pem")])).is_err());
        // The name the shared Terraform writes into the runtime secret.
        let c = Config::from_source(&env(&[("KAFKA_BOOTSTRAP_SERVERS", "b-1:9096")])).unwrap();
        assert_eq!(c.kafka.unwrap().brokers, "b-1:9096");
    }

    #[test]
    fn kafka_plaintext_defaults() {
        let c = Config::from_source(&env(&[("KAFKA_BROKERS", "localhost:9092")])).unwrap();
        let k = c.kafka.unwrap();
        assert_eq!(k.security_protocol, "PLAINTEXT");
        assert_eq!(k.upsert_topic(), "vse.vectors.upsert");
        assert_eq!(k.dlt_topic(), "vse.vectors.upsert.dlt");
        assert_eq!(k.changed_topic(), "vse.collection.changed");
        let props = k.client_properties();
        assert!(props.contains(&("security.protocol".into(), "plaintext".into())));
        assert!(!props.iter().any(|(key, _)| key.starts_with("sasl")));
        assert!(!props.iter().any(|(key, _)| key.starts_with("ssl")));
    }

    #[test]
    fn kafka_sasl_ssl_for_event_hubs() {
        let c = Config::from_source(&env(&[
            ("KAFKA_BROKERS", "ns.servicebus.windows.net:9093"),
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
        assert!(props.contains(&("socket.keepalive.enable".into(), "true".into())));
        assert_eq!(props.iter().filter(|(k, _)| k == "client.id").count(), 1);
        assert!(props.contains(&("client.id".into(), "override".into())));
        assert!(props.contains(&("ssl.ca.location".into(), "probe".into())));
    }

    #[test]
    fn kafka_sasl_needs_mechanism_and_credentials() {
        let base = [("KAFKA_BROKERS", "b:9096"), ("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")];
        assert!(Config::from_source(&env(&base)).is_err());
        let mut v = base.to_vec();
        v.push(("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"));
        assert!(Config::from_source(&env(&v)).unwrap_err().0.contains("USERNAME"));
        let mut o = base.to_vec();
        o.push(("KAFKA_SASL_MECHANISM", "OAUTHBEARER"));
        assert!(Config::from_source(&env(&o)).is_ok());
        assert!(Config::from_source(&env(&[("KAFKA_BROKERS", "b:9092"), ("KAFKA_SASL_MECHANISM", "PLAIN")])).is_err());
        assert!(Config::from_source(&env(&[("KAFKA_BROKERS", "b:9092"), ("KAFKA_SECURITY_PROTOCOL", "TLS")])).is_err());
    }

    #[test]
    fn providers_need_their_keys() {
        assert!(Config::from_source(&env(&[("LLM_PROVIDER", "anthropic")])).is_err());
        let c = Config::from_source(&env(&[
            ("LLM_PROVIDER", "anthropic"),
            ("ANTHROPIC_API_KEY", "sk-test"),
            ("ANTHROPIC_MODEL", "my-model"),
        ]))
        .unwrap();
        assert_eq!(c.models.anthropic_model, "my-model");
        assert!(Config::from_source(&env(&[("EMBEDDINGS_PROVIDER", "openai")])).is_err());
        assert!(Config::from_source(&env(&[("LLM_PROVIDER", "other")])).is_err());
    }

    #[test]
    fn engine_settings_are_validated() {
        assert!(Config::from_source(&env(&[("MIN_SUPPORT", "1.5")])).is_err());
        assert!(Config::from_source(&env(&[("HNSW_M", "1")])).is_err());
        assert!(Config::from_source(&env(&[("CHUNK_MAX_WORDS", "5")])).is_err());
        assert!(Config::from_source(&env(&[("RATE_LIMIT_RPS", "0")])).is_err());
        assert!(Config::from_source(&env(&[("HTTP_ADDR", "nope")])).is_err());
        let c = Config::from_source(&env(&[("HNSW_M", "24"), ("INSTANCE_ID", "pod-a")])).unwrap();
        assert_eq!(c.engine.default_params.m, 24);
        assert_eq!(c.engine.instance_id, "pod-a");
    }

    #[test]
    fn urls_are_redacted() {
        assert_eq!(redact_url("postgresql://user:secret@db:5432/x"), "postgresql://user:***@db:5432/x");
        assert_eq!(redact_url("rediss://:pw@cache:6380"), "rediss://:***@cache:6380");
        assert_eq!(redact_url("redis://cache:6379"), "redis://cache:6379");
    }
}
