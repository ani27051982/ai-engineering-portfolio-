// Author: Animesh Kumar Dubey

// Package config reads the service configuration from environment variables and
// validates it. Every setting has a default that runs offline; DATABASE_URL,
// REDIS_URL and KAFKA_BOOTSTRAP_SERVERS switch on PostgreSQL, Redis and Kafka.
package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/domain"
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
	// sidecar or workload identity agent can keep it fresh.
	SASLOAuthTokenFile string
	TLSCAFile          string
	TopicPrefix        string
	ConsumerGroup      string
	Partitions         int
	ReplicationFactor  int
	MaxAttempts        int
	RetryBackoff       time.Duration
	RetryBackoffMax    time.Duration
	PublishTimeout     time.Duration
	// Compression is lz4, gzip or none; Azure Event Hubs accepts only the last two.
	Compression  string
	DLTRetention time.Duration
	CreateTopics bool
}

// Enabled reports whether a broker list is configured.
func (k Kafka) Enabled() bool { return len(k.Brokers) > 0 }

// TLS reports whether the protocol uses TLS.
func (k Kafka) TLS() bool { return k.SecurityProtocol == SSL || k.SecurityProtocol == SASLSSL }

// SASL reports whether the protocol uses SASL.
func (k Kafka) SASL() bool {
	return k.SecurityProtocol == SASLPlaintext || k.SecurityProtocol == SASLSSL
}

// SubmittedTopic is the topic of document submissions.
func (k Kafka) SubmittedTopic() string { return k.TopicPrefix + "document.submitted" }

// IndexedTopic is the topic for indexing results.
func (k Kafka) IndexedTopic() string { return k.TopicPrefix + "document.indexed" }

// DLTTopic is the dead-letter topic of document.submitted.
func (k Kafka) DLTTopic() string { return k.SubmittedTopic() + ".dlt" }

// Config is the whole service configuration.
type Config struct {
	HTTPAddr        string
	ShutdownTimeout time.Duration
	LogLevel        string
	LogFormat       string
	// APIKeys maps the SHA-256 (hex) of each API key to its tenant id.
	APIKeys map[string]string

	DatabaseURL  string
	DBSchema     string
	DBMaxConns   int32
	DBMigrate    bool
	HNSWEfSearch int
	SnapshotFile string

	RedisURL       string
	RedisKeyPrefix string
	// RedisCACert is a PEM CA bundle for rediss:// servers with a private CA
	// (Memorystore); empty means the system roots.
	RedisCACert string

	Kafka      Kafka
	IngestMode string // sync or kafka

	EmbeddingsProvider string // hashing or openai
	EmbeddingDim       int
	EmbedBatchSize     int
	EmbedWorkers       int
	LLMProvider        string // standin, openai or anthropic
	OpenAIAPIKey       string
	OpenAIBaseURL      string
	OpenAIModel        string
	OpenAIEmbedModel   string
	AnthropicAPIKey    string
	AnthropicBaseURL   string
	AnthropicModel     string
	AnthropicEffort    string // auto, off, low, medium, high, xhigh or max
	HTTPTimeout        time.Duration
	StandinTokenDelay  time.Duration

	ChunkMaxTokens     int
	ChunkOverlapTokens int

	RetrievalMode       string
	RetrievalCandidates int
	RRFK                float64
	KeywordWeight       float64
	VectorWeight        float64
	MMR                 bool
	MMRLambda           float64
	AnswerK             int
	MinSupport          float64
	ContextTokenBudget  int
	MaxAnswerTokens     int
	QueryRewrite        string // off, standin or llm
	GlossaryFile        string
	InjectionPolicy     string // quote or drop

	CacheEnabled    bool
	CacheSimilarity float64
	CacheTTL        time.Duration
	CacheMaxEntries int

	RateLimitRPS   float64
	RateLimitBurst int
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
	v := r.get(key)
	if strings.TrimSpace(v) == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil || n < lo || n > hi {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want an integer from %d to %d", key, v, lo, hi))
		return def
	}
	return n
}

func (r *reader) float(key string, def, lo, hi float64) float64 {
	v := r.get(key)
	if strings.TrimSpace(v) == "" {
		return def
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil || math.IsNaN(f) || f < lo || f > hi {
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

// positive is a duration for which 0 would mean "at once" in one place and "never"
// in another.
func (r *reader) positive(key string, def time.Duration) time.Duration {
	d := r.duration(key, def)
	if d == 0 {
		r.errs = append(r.errs, fmt.Errorf("%s=%q: want a duration above 0", key, strings.TrimSpace(r.get(key))))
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
		HTTPAddr:        r.str("RAG_HTTP_ADDR", ":8080"),
		ShutdownTimeout: r.duration("RAG_SHUTDOWN_TIMEOUT", 20*time.Second),
		LogLevel:        r.oneOf("LOG_LEVEL", "info", "debug", "info", "warn", "error"),
		LogFormat:       r.oneOf("LOG_FORMAT", "json", "json", "text"),

		DatabaseURL:  r.str("DATABASE_URL", ""),
		DBSchema:     r.str("DB_SCHEMA", ""),
		DBMaxConns:   int32(r.integer("DB_MAX_CONNS", 10, 1, 1000)),
		DBMigrate:    r.boolean("DB_AUTO_MIGRATE", true),
		HNSWEfSearch: r.integer("HNSW_EF_SEARCH", 100, 1, 1000),
		SnapshotFile: r.str("RAG_SNAPSHOT_FILE", ""),

		RedisURL:       r.str("REDIS_URL", ""),
		RedisKeyPrefix: r.str("REDIS_KEY_PREFIX", "rag:"),
		RedisCACert:    strings.TrimSpace(get("REDIS_CA_CERT")),

		IngestMode: r.oneOf("INGEST_MODE", "sync", "sync", "kafka"),

		EmbeddingsProvider: strings.ToLower(r.str("EMBEDDINGS_PROVIDER", "")),
		EmbeddingDim:       r.integer("EMBEDDING_DIM", 0, 0, 4096),
		EmbedBatchSize:     r.integer("EMBED_BATCH_SIZE", 32, 1, 2048),
		EmbedWorkers:       r.integer("EMBED_WORKERS", 4, 1, 64),
		LLMProvider:        strings.ToLower(r.str("LLM_PROVIDER", "")),
		OpenAIAPIKey:       r.get("OPENAI_API_KEY"),
		OpenAIBaseURL:      r.str("OPENAI_BASE_URL", "https://api.openai.com/v1"),
		OpenAIModel:        r.str("OPENAI_MODEL", "gpt-4o-mini"),
		OpenAIEmbedModel:   r.str("OPENAI_EMBED_MODEL", "text-embedding-3-small"),
		AnthropicAPIKey:    r.get("ANTHROPIC_API_KEY"),
		AnthropicBaseURL:   r.str("ANTHROPIC_BASE_URL", "https://api.anthropic.com"),
		AnthropicModel:     r.str("ANTHROPIC_MODEL", "claude-sonnet-5-5"),
		AnthropicEffort:    r.oneOf("ANTHROPIC_EFFORT", "auto", "auto", "off", "low", "medium", "high", "xhigh", "max"),
		HTTPTimeout:        r.positive("HTTP_TIMEOUT", 60*time.Second),
		StandinTokenDelay:  r.duration("STANDIN_TOKEN_DELAY", 0),

		ChunkMaxTokens:     r.integer("CHUNK_MAX_TOKENS", 180, 16, 8000),
		ChunkOverlapTokens: r.integer("CHUNK_OVERLAP_TOKENS", 30, 0, 4000),

		RetrievalMode:       r.oneOf("RETRIEVAL_MODE", "hybrid", "hybrid", "keyword", "vector"),
		RetrievalCandidates: r.integer("RETRIEVAL_CANDIDATES", 40, 1, 1000),
		RRFK:                r.float("RRF_K", 60, 1, 1000),
		KeywordWeight:       r.float("KEYWORD_WEIGHT", 1, 0, 10),
		VectorWeight:        r.float("VECTOR_WEIGHT", 1, 0, 10),
		MMR:                 r.boolean("MMR", false),
		MMRLambda:           r.float("MMR_LAMBDA", 0.7, 0, 1),
		AnswerK:             r.integer("ANSWER_K", 5, 1, 50),
		MinSupport:          r.float("MIN_SUPPORT", 0.45, 0, 1),
		ContextTokenBudget:  r.integer("CONTEXT_TOKEN_BUDGET", 2000, 100, 200000),
		MaxAnswerTokens:     r.integer("MAX_ANSWER_TOKENS", 400, 16, 32000),
		QueryRewrite:        r.oneOf("QUERY_REWRITE", "off", "off", "standin", "llm"),
		GlossaryFile:        r.str("GLOSSARY_FILE", "data/glossary.json"),
		InjectionPolicy:     r.oneOf("INJECTION_POLICY", "quote", "quote", "drop"),

		CacheEnabled:    r.boolean("CACHE_ENABLED", true),
		CacheSimilarity: r.float("CACHE_SIMILARITY", 0.95, 0.5, 1),
		CacheTTL:        r.positive("CACHE_TTL", 10*time.Minute),
		CacheMaxEntries: r.integer("CACHE_MAX_ENTRIES", 200, 1, 100000),

		RateLimitRPS:   r.float("RATE_LIMIT_RPS", 5, 0.01, 100000),
		RateLimitBurst: r.integer("RATE_LIMIT_BURST", 20, 1, 1000000),
	}

	c.Kafka = Kafka{
		Brokers:            splitList(r.get("KAFKA_BOOTSTRAP_SERVERS")),
		ClientID:           r.str("KAFKA_CLIENT_ID", "ragsvc"),
		SecurityProtocol:   strings.ToUpper(r.oneOf("KAFKA_SECURITY_PROTOCOL", Plaintext, Plaintext, SSL, SASLPlaintext, SASLSSL)),
		SASLMechanism:      strings.ToUpper(r.str("KAFKA_SASL_MECHANISM", "")),
		SASLUsername:       r.get("KAFKA_SASL_USERNAME"),
		SASLPassword:       r.get("KAFKA_SASL_PASSWORD"),
		SASLOAuthTokenFile: r.str("KAFKA_SASL_OAUTH_TOKEN_FILE", ""),
		TLSCAFile:          r.str("KAFKA_TLS_CA_FILE", ""),
		TopicPrefix:        r.str("KAFKA_TOPIC_PREFIX", "rag."),
		ConsumerGroup:      r.str("KAFKA_CONSUMER_GROUP", "rag-indexer"),
		Partitions:         r.integer("KAFKA_PARTITIONS", 3, 1, 1000),
		ReplicationFactor:  r.integer("KAFKA_REPLICATION_FACTOR", 1, 1, 10),
		MaxAttempts:        r.integer("KAFKA_MAX_ATTEMPTS", 4, 1, 100),
		RetryBackoff:       r.duration("KAFKA_RETRY_BACKOFF", 250*time.Millisecond),
		RetryBackoffMax:    r.duration("KAFKA_RETRY_BACKOFF_MAX", 5*time.Second),
		PublishTimeout:     r.positive("KAFKA_PUBLISH_TIMEOUT", 10*time.Second),
		Compression:        r.oneOf("KAFKA_COMPRESSION", "lz4", "lz4", "gzip", "none"),
		DLTRetention:       r.positive("KAFKA_DLT_RETENTION", 28*24*time.Hour),
		CreateTopics:       r.boolean("KAFKA_CREATE_TOPICS", false),
	}

	keys, err := ParseAPIKeys(r.str("RAG_API_KEYS", ""))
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
	if c.LLMProvider == "" {
		switch {
		case c.AnthropicAPIKey != "":
			c.LLMProvider = "anthropic"
		case c.OpenAIAPIKey != "":
			c.LLMProvider = "openai"
		default:
			c.LLMProvider = "standin"
		}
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
	switch c.LLMProvider {
	case "standin":
	case "openai":
		if c.OpenAIAPIKey == "" {
			errs = append(errs, errors.New("LLM_PROVIDER=openai needs OPENAI_API_KEY"))
		}
	case "anthropic":
		if c.AnthropicAPIKey == "" {
			errs = append(errs, errors.New("LLM_PROVIDER=anthropic needs ANTHROPIC_API_KEY"))
		}
	default:
		errs = append(errs, fmt.Errorf("LLM_PROVIDER=%q: want standin, openai or anthropic", c.LLMProvider))
	}
	if c.ChunkOverlapTokens*2 >= c.ChunkMaxTokens {
		errs = append(errs, fmt.Errorf("CHUNK_OVERLAP_TOKENS=%d must be less than half of CHUNK_MAX_TOKENS=%d",
			c.ChunkOverlapTokens, c.ChunkMaxTokens))
	}
	if c.DatabaseURL != "" {
		if _, err := DBSSLMode(c.DatabaseURL); err != nil {
			errs = append(errs, err)
		}
	}
	if c.RedisCACert != "" && !strings.HasPrefix(c.RedisURL, "rediss://") {
		errs = append(errs, errors.New("REDIS_CA_CERT is set but REDIS_URL does not use rediss://"))
	}
	if c.RedisURL != "" {
		if err := validateRedisURL(c.RedisURL); err != nil {
			errs = append(errs, err)
		}
	}
	if c.IngestMode == "kafka" && !c.Kafka.Enabled() {
		errs = append(errs, errors.New("INGEST_MODE=kafka needs KAFKA_BOOTSTRAP_SERVERS"))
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
	if k.RetryBackoffMax < k.RetryBackoff {
		errs = append(errs, errors.New("KAFKA_RETRY_BACKOFF_MAX must be at least KAFKA_RETRY_BACKOFF"))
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
			return nil, errors.New("RAG_API_KEYS: want key=tenant pairs separated by commas")
		}
		if len(key) < 8 {
			return nil, fmt.Errorf("RAG_API_KEYS: the key for tenant %q is shorter than 8 characters", tenant)
		}
		if !domain.ValidTenantID(tenant) {
			return nil, fmt.Errorf("RAG_API_KEYS: tenant id %q must be a lower case slug", tenant)
		}
		h := HashKey(key)
		if prev, dup := out[h]; dup && prev != tenant {
			return nil, errors.New("RAG_API_KEYS: one key is mapped to two tenants")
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
		return errors.New("REDIS_URL: want redis://host:6379/8 or rediss://host:6380/8 (TLS)")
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
