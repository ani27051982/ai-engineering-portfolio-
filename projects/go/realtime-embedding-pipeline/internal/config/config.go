// Author: Animesh Kumar Dubey

// Package config reads the configuration of every embedpipe command from the
// environment and validates it. Every setting has a default that runs offline;
// DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS switch on PostgreSQL,
// Redis and Kafka, and the security settings reach the managed services of
// AWS, Azure and Google Cloud (sslmode in the URL, rediss://, SASL over TLS).
package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/domain"
)

// Kafka security protocols.
const (
	Plaintext     = "PLAINTEXT"
	SSL           = "SSL"
	SASLPlaintext = "SASL_PLAINTEXT"
	SASLSSL       = "SASL_SSL"
)

// Kafka holds broker, topic and security settings.
type Kafka struct {
	Brokers          []string
	ClientID         string
	SecurityProtocol string
	SASLMechanism    string // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER
	SASLUsername     string
	SASLPassword     string
	// SASLOAuthTokenFile is read for every OAUTHBEARER authentication, so a
	// sidecar can keep the token fresh (Google Managed Service for Apache Kafka).
	SASLOAuthTokenFile string
	TLSCAFile          string
	TopicPrefix        string
	ConsumerGroup      string
	Partitions         int
	ReplicationFactor  int
	PublishTimeout     time.Duration
	CreateTopics       bool
	// Compression is the producers' codec: lz4 by default; Azure Event Hubs accepts only gzip or none.
	Compression string
}

// Enabled reports whether a broker list is configured.
func (k Kafka) Enabled() bool { return len(k.Brokers) > 0 }

// TLS reports whether the protocol uses TLS.
func (k Kafka) TLS() bool { return k.SecurityProtocol == SSL || k.SecurityProtocol == SASLSSL }

// SASL reports whether the protocol uses SASL.
func (k Kafka) SASL() bool {
	return k.SecurityProtocol == SASLPlaintext || k.SecurityProtocol == SASLSSL
}

// EventsTopic carries the change events the pipeline consumes.
func (k Kafka) EventsTopic() string { return k.TopicPrefix + "cdc.events" }

// UpdatedTopic carries index.updated, published after each index write.
func (k Kafka) UpdatedTopic() string { return k.TopicPrefix + "index.updated" }

// DLTTopic is the dead-letter topic of cdc.events.
func (k Kafka) DLTTopic() string { return k.EventsTopic() + ".dlt" }

// Pipeline holds the tuning of the streaming pipeline.
type Pipeline struct {
	Lanes             int
	StageBuffer       int
	EnrichConcurrency int
	EmbedBatchSize    int
	EmbedLinger       time.Duration
	SinkBatch         int
	CommitInterval    time.Duration
	DrainTimeout      time.Duration
	RetryMaxAttempts  int
	RetryBase         time.Duration
	RetryMax          time.Duration
	DedupWindow       time.Duration
	ChunkMaxTokens    int
	ChunkOverlap      int
	EmbedTokensPerMin int
	EmbedCacheTTL     time.Duration
	EmbedCacheSize    int
	StatsInterval     time.Duration
}

// Config is the whole configuration.
type Config struct {
	HTTPAddr        string
	PipelineAddr    string
	ShutdownTimeout time.Duration
	LogLevel        string
	LogFormat       string
	// APIKeys maps the SHA-256 (hex) of each API key to its tenant id.
	APIKeys map[string]string
	// OperatorTenants may also see dead letters that could not be attributed
	// to any tenant (unparseable records).
	OperatorTenants []string
	CORSOrigins     []string

	DatabaseURL  string
	DBSchema     string
	DBMaxConns   int32
	DBMigrate    bool
	HNSWEfSearch int
	SnapshotFile string

	RedisURL       string
	RedisKeyPrefix string
	RedisCACert    string

	Kafka    Kafka
	Pipeline Pipeline

	EnrichProvider     string // standin, openai or anthropic
	LLMProvider        string // answers: standin, openai or anthropic
	EmbeddingsProvider string // hashing or openai
	EmbeddingDim       int
	OpenAIAPIKey       string
	OpenAIBaseURL      string
	OpenAIModel        string
	OpenAIEmbedModel   string
	AnthropicAPIKey    string
	AnthropicBaseURL   string
	AnthropicModel     string
	HTTPTimeout        time.Duration

	SearchCandidates int
	RateLimitRPS     float64
	RateLimitBurst   int
}

// HashKey returns the hex SHA-256 of an API key; only hashes are kept in memory.
func HashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

type reader struct {
	get  func(string) string
	errs []error
}

func (r *reader) str(key, def string) string {
	if v := strings.TrimSpace(r.get(key)); v != "" {
		return v
	}
	return def
}

func (r *reader) integer(key string, def, lo, hi int) int {
	v := strings.TrimSpace(r.get(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < lo || n > hi {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want an integer from %d to %d", key, v, lo, hi))
		return def
	}
	return n
}

func (r *reader) float(key string, def, lo, hi float64) float64 {
	v := strings.TrimSpace(r.get(key))
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < lo || f > hi {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want a number from %g to %g", key, v, lo, hi))
		return def
	}
	return f
}

func (r *reader) boolean(key string, def bool) bool {
	v := strings.TrimSpace(r.get(key))
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want true or false", key, v))
		return def
	}
	return b
}

func (r *reader) duration(key string, def time.Duration) time.Duration {
	v := strings.TrimSpace(r.get(key))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want a duration such as 500ms or 10s", key, v))
		return def
	}
	return d
}

func (r *reader) oneOf(key, def string, allowed ...string) string {
	v := r.str(key, def)
	for _, a := range allowed {
		if strings.EqualFold(v, a) {
			return a
		}
	}
	r.errs = append(r.errs, fmt.Errorf("%s=%q: want one of %s", key, v, strings.Join(allowed, ", ")))
	return def
}

// FromEnv loads the configuration from the process environment.
func FromEnv() (Config, error) { return Load(os.Getenv) }

// Load reads and validates the configuration using get to look up variables.
// All problems are reported together.
func Load(get func(string) string) (Config, error) {
	r := &reader{get: get}
	c := Config{
		HTTPAddr:        r.str("EMB_HTTP_ADDR", ":8080"),
		PipelineAddr:    r.str("EMB_PIPELINE_ADDR", ":9090"),
		ShutdownTimeout: r.duration("EMB_SHUTDOWN_TIMEOUT", 20*time.Second),
		LogLevel:        r.oneOf("LOG_LEVEL", "info", "debug", "info", "warn", "error"),
		LogFormat:       r.oneOf("LOG_FORMAT", "json", "json", "text"),
		OperatorTenants: splitList(r.get("EMB_OPERATOR_TENANTS")),
		CORSOrigins:     splitList(r.get("EMB_CORS_ORIGINS")),

		DatabaseURL:  r.str("DATABASE_URL", ""),
		DBSchema:     r.str("DB_SCHEMA", ""),
		DBMaxConns:   int32(r.integer("DB_MAX_CONNS", 10, 1, 1000)),
		DBMigrate:    r.boolean("DB_AUTO_MIGRATE", true),
		HNSWEfSearch: r.integer("HNSW_EF_SEARCH", 100, 1, 1000),
		SnapshotFile: r.str("EMB_SNAPSHOT_FILE", ""),

		RedisURL:       r.str("REDIS_URL", ""),
		RedisKeyPrefix: r.str("REDIS_KEY_PREFIX", "emb:"),
		RedisCACert:    strings.TrimSpace(get("REDIS_CA_CERT")),

		EnrichProvider:     strings.ToLower(r.str("ENRICH_PROVIDER", "")),
		LLMProvider:        strings.ToLower(r.str("LLM_PROVIDER", "")),
		EmbeddingsProvider: strings.ToLower(r.str("EMBEDDINGS_PROVIDER", "")),
		EmbeddingDim:       r.integer("EMBEDDING_DIM", 0, 0, 4096),
		OpenAIAPIKey:       r.get("OPENAI_API_KEY"),
		OpenAIBaseURL:      r.str("OPENAI_BASE_URL", "https://api.openai.com/v1"),
		OpenAIModel:        r.str("OPENAI_MODEL", "gpt-4o-mini"),
		OpenAIEmbedModel:   r.str("OPENAI_EMBED_MODEL", "text-embedding-3-small"),
		AnthropicAPIKey:    r.get("ANTHROPIC_API_KEY"),
		AnthropicBaseURL:   r.str("ANTHROPIC_BASE_URL", "https://api.anthropic.com"),
		AnthropicModel:     r.str("ANTHROPIC_MODEL", "claude-sonnet-5-5"),
		HTTPTimeout:        r.duration("HTTP_TIMEOUT", 60*time.Second),

		SearchCandidates: r.integer("SEARCH_CANDIDATES", 60, 5, 1000),
		RateLimitRPS:     r.float("RATE_LIMIT_RPS", 10, 0.01, 100000),
		RateLimitBurst:   r.integer("RATE_LIMIT_BURST", 40, 1, 1000000),
	}

	c.Kafka = Kafka{
		Brokers:            splitList(r.get("KAFKA_BOOTSTRAP_SERVERS")),
		ClientID:           r.str("KAFKA_CLIENT_ID", "embedpipe"),
		SecurityProtocol:   r.oneOf("KAFKA_SECURITY_PROTOCOL", Plaintext, Plaintext, SSL, SASLPlaintext, SASLSSL),
		SASLMechanism:      strings.ToUpper(r.str("KAFKA_SASL_MECHANISM", "")),
		SASLUsername:       r.get("KAFKA_SASL_USERNAME"),
		SASLPassword:       r.get("KAFKA_SASL_PASSWORD"),
		SASLOAuthTokenFile: r.str("KAFKA_SASL_OAUTH_TOKEN_FILE", ""),
		TLSCAFile:          r.str("KAFKA_TLS_CA_FILE", ""),
		TopicPrefix:        r.str("KAFKA_TOPIC_PREFIX", "emb."),
		ConsumerGroup:      r.str("KAFKA_CONSUMER_GROUP", "emb-indexer"),
		Partitions:         r.integer("KAFKA_PARTITIONS", 6, 1, 1000),
		ReplicationFactor:  r.integer("KAFKA_REPLICATION_FACTOR", 1, 1, 10),
		PublishTimeout:     r.duration("KAFKA_PUBLISH_TIMEOUT", 10*time.Second),
		CreateTopics:       r.boolean("KAFKA_CREATE_TOPICS", false),
		Compression:        r.oneOf("KAFKA_COMPRESSION", "lz4", "none", "gzip", "snappy", "lz4", "zstd"),
	}

	c.Pipeline = Pipeline{
		Lanes:             r.integer("PIPELINE_LANES", 4, 1, 256),
		StageBuffer:       r.integer("PIPELINE_STAGE_BUFFER", 64, 1, 100000),
		EnrichConcurrency: r.integer("ENRICH_CONCURRENCY", 4, 1, 256),
		EmbedBatchSize:    r.integer("EMBED_BATCH_SIZE", 64, 1, 2048),
		EmbedLinger:       r.duration("EMBED_LINGER", 10*time.Millisecond),
		SinkBatch:         r.integer("SINK_BATCH", 64, 1, 10000),
		CommitInterval:    r.duration("COMMIT_INTERVAL", time.Second),
		DrainTimeout:      r.duration("DRAIN_TIMEOUT", 30*time.Second),
		RetryMaxAttempts:  r.integer("RETRY_MAX_ATTEMPTS", 5, 1, 100),
		RetryBase:         r.duration("RETRY_BASE", 100*time.Millisecond),
		RetryMax:          r.duration("RETRY_MAX", 5*time.Second),
		DedupWindow:       r.duration("DEDUP_WINDOW", time.Hour),
		ChunkMaxTokens:    r.integer("CHUNK_MAX_TOKENS", 120, 16, 8000),
		ChunkOverlap:      r.integer("CHUNK_OVERLAP_TOKENS", 20, 0, 4000),
		EmbedTokensPerMin: r.integer("EMBED_TOKENS_PER_MINUTE", 1_000_000, 1000, 1_000_000_000),
		EmbedCacheTTL:     r.duration("EMBED_CACHE_TTL", 24*time.Hour),
		EmbedCacheSize:    r.integer("EMBED_CACHE_SIZE", 50_000, 0, 10_000_000),
		StatsInterval:     r.duration("STATS_INTERVAL", 2*time.Second),
	}

	keys, err := ParseAPIKeys(r.str("EMB_API_KEYS", ""))
	if err != nil {
		r.errs = append(r.errs, err)
	}
	c.APIKeys = keys

	// Providers default from the keys that are present.
	if c.EmbeddingsProvider == "" {
		c.EmbeddingsProvider = "hashing"
		if c.OpenAIAPIKey != "" {
			c.EmbeddingsProvider = "openai"
		}
	}
	defLLM := "standin"
	switch {
	case c.AnthropicAPIKey != "":
		defLLM = "anthropic"
	case c.OpenAIAPIKey != "":
		defLLM = "openai"
	}
	if c.EnrichProvider == "" {
		c.EnrichProvider = defLLM
	}
	if c.LLMProvider == "" {
		c.LLMProvider = defLLM
	}
	if c.EmbeddingDim == 0 {
		c.EmbeddingDim = 384
		if c.EmbeddingsProvider == "openai" {
			c.EmbeddingDim = 1536
		}
	}

	r.errs = append(r.errs, c.validate()...)
	return c, errors.Join(r.errs...)
}

func (c *Config) validate() []error {
	var errs []error
	switch c.EmbeddingsProvider {
	case "hashing":
	case "openai":
		if c.OpenAIAPIKey == "" {
			errs = append(errs, errors.New("EMBEDDINGS_PROVIDER=openai needs OPENAI_API_KEY"))
		}
	default:
		errs = append(errs, fmt.Errorf("EMBEDDINGS_PROVIDER=%q: want hashing or openai", c.EmbeddingsProvider))
	}
	for _, p := range []struct{ name, val string }{{"ENRICH_PROVIDER", c.EnrichProvider}, {"LLM_PROVIDER", c.LLMProvider}} {
		switch p.val {
		case "standin":
		case "openai":
			if c.OpenAIAPIKey == "" {
				errs = append(errs, fmt.Errorf("%s=openai needs OPENAI_API_KEY", p.name))
			}
		case "anthropic":
			if c.AnthropicAPIKey == "" {
				errs = append(errs, fmt.Errorf("%s=anthropic needs ANTHROPIC_API_KEY", p.name))
			}
		default:
			errs = append(errs, fmt.Errorf("%s=%q: want standin, openai or anthropic", p.name, p.val))
		}
	}
	if c.Pipeline.ChunkOverlap*2 >= c.Pipeline.ChunkMaxTokens {
		errs = append(errs, fmt.Errorf("CHUNK_OVERLAP_TOKENS=%d must be less than half of CHUNK_MAX_TOKENS=%d",
			c.Pipeline.ChunkOverlap, c.Pipeline.ChunkMaxTokens))
	}
	if c.Pipeline.RetryMax < c.Pipeline.RetryBase {
		errs = append(errs, errors.New("RETRY_MAX must be at least RETRY_BASE"))
	}
	if c.DatabaseURL != "" {
		if _, err := DBSSLMode(c.DatabaseURL); err != nil {
			errs = append(errs, err)
		}
	}
	if c.RedisURL != "" {
		if err := validateRedisURL(c.RedisURL); err != nil {
			errs = append(errs, err)
		}
	}
	if c.RedisCACert != "" && !strings.HasPrefix(c.RedisURL, "rediss://") {
		errs = append(errs, errors.New("REDIS_CA_CERT is set but REDIS_URL does not use rediss://"))
	}
	for _, t := range c.OperatorTenants {
		if !domain.ValidTenantID(t) {
			errs = append(errs, fmt.Errorf("EMB_OPERATOR_TENANTS: %q is not a lower case slug", t))
		}
	}
	for _, o := range c.CORSOrigins {
		if u, err := url.Parse(o); o != "*" && (err != nil || u.Scheme == "" || u.Host == "") {
			errs = append(errs, fmt.Errorf("EMB_CORS_ORIGINS: %q is not an origin such as http://localhost:5173", o))
		}
	}
	errs = append(errs, c.Kafka.validate()...)
	return errs
}

func (k Kafka) validate() []error {
	var errs []error
	if !k.SASL() {
		if k.SASLMechanism != "" {
			errs = append(errs, fmt.Errorf("KAFKA_SASL_MECHANISM is set but KAFKA_SECURITY_PROTOCOL=%s has no SASL", k.SecurityProtocol))
		}
	} else {
		switch k.SASLMechanism {
		case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
			if k.SASLUsername == "" || k.SASLPassword == "" {
				errs = append(errs, fmt.Errorf("KAFKA_SASL_MECHANISM=%s needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD", k.SASLMechanism))
			}
		case "OAUTHBEARER":
			if k.SASLOAuthTokenFile == "" {
				errs = append(errs, errors.New("KAFKA_SASL_MECHANISM=OAUTHBEARER needs KAFKA_SASL_OAUTH_TOKEN_FILE"))
			}
		case "":
			errs = append(errs, fmt.Errorf("KAFKA_SECURITY_PROTOCOL=%s needs KAFKA_SASL_MECHANISM", k.SecurityProtocol))
		default:
			errs = append(errs, fmt.Errorf("KAFKA_SASL_MECHANISM=%q: want PLAIN, SCRAM-SHA-256, SCRAM-SHA-512 or OAUTHBEARER", k.SASLMechanism))
		}
	}
	if k.TLSCAFile != "" && !k.TLS() {
		errs = append(errs, fmt.Errorf("KAFKA_TLS_CA_FILE is set but KAFKA_SECURITY_PROTOCOL=%s has no TLS", k.SecurityProtocol))
	}
	return errs
}

// ParseAPIKeys parses "key1=tenant-a,key2=tenant-b". Keys are hashed; tenant ids
// must be lower case slugs. An empty string yields an empty map.
func ParseAPIKeys(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, pair := range splitList(s) {
		key, tenant, ok := strings.Cut(pair, "=")
		key, tenant = strings.TrimSpace(key), strings.TrimSpace(tenant)
		if !ok || key == "" {
			return nil, errors.New("EMB_API_KEYS: want key=tenant pairs separated by commas")
		}
		if len(key) < 8 {
			return nil, fmt.Errorf("EMB_API_KEYS: the key for tenant %q is shorter than 8 characters", tenant)
		}
		if !domain.ValidTenantID(tenant) {
			return nil, fmt.Errorf("EMB_API_KEYS: tenant id %q must be a lower case slug", tenant)
		}
		h := HashKey(key)
		if prev, dup := out[h]; dup && prev != tenant {
			return nil, errors.New("EMB_API_KEYS: one key is mapped to two tenants")
		}
		out[h] = tenant
	}
	return out, nil
}

// DBSSLMode returns the sslmode of a Postgres URL ("prefer" when absent, as libpq).
func DBSSLMode(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return "", errors.New("DATABASE_URL: want a postgres:// or postgresql:// URL, for example postgres://user:password@host:5432/db?sslmode=require")
	}
	mode := u.Query().Get("sslmode")
	if mode == "" {
		return "prefer", nil
	}
	switch mode {
	case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
		return mode, nil
	}
	return "", fmt.Errorf("DATABASE_URL: unknown sslmode %q", mode)
}

func validateRedisURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") || u.Host == "" {
		return errors.New("REDIS_URL: want redis://host:6379/12 or rediss://host:6380/12 (TLS)")
	}
	return nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
