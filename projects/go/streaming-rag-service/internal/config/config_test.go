// Tests for config loading: offline defaults, providers, SSL mode, Redis URLs,
// Kafka security and API keys.
//
// Author: Animesh Kumar Dubey

package config

import (
	"strings"
	"testing"
	"time"
)

func env(kv map[string]string) func(string) string {
	return func(k string) string { return kv[k] }
}

func TestDefaultsRunFullyOffline(t *testing.T) {
	c, err := Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.EmbeddingsProvider != "hashing" || c.EmbeddingDim != 384 || c.LLMProvider != "standin" || c.IngestMode != "sync" {
		t.Fatalf("providers %+v", c)
	}
	if c.Kafka.Enabled() || c.Kafka.SecurityProtocol != Plaintext || c.Kafka.TopicPrefix != "rag." || c.RedisKeyPrefix != "rag:" {
		t.Fatalf("kafka/redis defaults %+v", c.Kafka)
	}
	if c.Kafka.SubmittedTopic() != "rag.document.submitted" || c.Kafka.IndexedTopic() != "rag.document.indexed" ||
		c.Kafka.DLTTopic() != "rag.document.submitted.dlt" {
		t.Fatal("topic names")
	}
	if c.OpenAIModel != "gpt-4o-mini" || c.OpenAIEmbedModel != "text-embedding-3-small" || c.AnthropicModel != "claude-sonnet-5-5" {
		t.Fatal("model defaults")
	}
	if c.ShutdownTimeout != 20*time.Second || c.MinSupport != 0.45 || len(c.APIKeys) != 0 {
		t.Fatalf("defaults %+v", c)
	}
}

func TestProvidersFollowTheKeysPresent(t *testing.T) {
	c, err := Load(env(map[string]string{"OPENAI_API_KEY": "sk-1", "ANTHROPIC_API_KEY": "ak-1"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.LLMProvider != "anthropic" || c.EmbeddingsProvider != "openai" || c.EmbeddingDim != 1536 {
		t.Fatalf("got llm=%s embed=%s dim=%d", c.LLMProvider, c.EmbeddingsProvider, c.EmbeddingDim)
	}
	c, _ = Load(env(map[string]string{"OPENAI_API_KEY": "sk-1", "EMBEDDING_DIM": "512", "LLM_PROVIDER": "standin"}))
	if c.LLMProvider != "standin" || c.EmbeddingDim != 512 {
		t.Fatal("explicit settings must win")
	}
	if _, err := Load(env(map[string]string{"LLM_PROVIDER": "anthropic"})); err == nil || !strings.Contains(err.Error(), "ANTHROPIC_API_KEY") {
		t.Fatalf("missing key: %v", err)
	}
}

func TestDatabaseSSLMode(t *testing.T) {
	cases := map[string]string{
		"postgresql://u:p@db:5432/rag":                           "prefer",
		"postgres://u:p@db.example.com:5432/rag?sslmode=require": "require",
		"postgresql://u:p@db/rag?sslmode=verify-full":            "verify-full",
	}
	for url, want := range cases {
		if got, err := DBSSLMode(url); err != nil || got != want {
			t.Errorf("%s: %q %v", url, got, err)
		}
	}
	for _, bad := range []string{"mysql://x/y", "postgresql://u:p@db/rag?sslmode=sometimes"} {
		if _, err := DBSSLMode(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	if _, err := Load(env(map[string]string{"DATABASE_URL": "postgresql://u:p@db/rag?sslmode=bogus"})); err == nil {
		t.Fatal("Load accepted a bad sslmode")
	}
}

func TestRedisURLs(t *testing.T) {
	for _, ok := range []string{"redis://localhost:6379/8", "rediss://:secret@cache.example.com:6380/0"} {
		if _, err := Load(env(map[string]string{"REDIS_URL": ok})); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"http://localhost:6379", "localhost:6379", "rediss://"} {
		if _, err := Load(env(map[string]string{"REDIS_URL": bad})); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

func TestKafkaSecurity(t *testing.T) {
	base := map[string]string{"KAFKA_BOOTSTRAP_SERVERS": "b1:9092, b2:9092"}
	c, err := Load(env(base))
	if err != nil || len(c.Kafka.Brokers) != 2 || c.Kafka.Brokers[1] != "b2:9092" || c.Kafka.TLS() || c.Kafka.SASL() {
		t.Fatalf("plaintext: %+v %v", c.Kafka, err)
	}
	ok := []map[string]string{
		{"KAFKA_SECURITY_PROTOCOL": "SSL"},
		{"KAFKA_SECURITY_PROTOCOL": "sasl_ssl", "KAFKA_SASL_MECHANISM": "plain", "KAFKA_SASL_USERNAME": "$ConnectionString", "KAFKA_SASL_PASSWORD": "x"},
		{"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512", "KAFKA_SASL_USERNAME": "u", "KAFKA_SASL_PASSWORD": "p"},
		{"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "OAUTHBEARER", "KAFKA_SASL_OAUTH_TOKEN_FILE": "/var/run/token"},
	}
	for _, extra := range ok {
		m := map[string]string{"KAFKA_BOOTSTRAP_SERVERS": "b:9093"}
		for k, v := range extra {
			m[k] = v
		}
		c, err := Load(env(m))
		if err != nil {
			t.Errorf("%v: %v", extra, err)
			continue
		}
		if !c.Kafka.TLS() {
			t.Errorf("%v: TLS expected", extra)
		}
	}
	bad := []map[string]string{
		{"KAFKA_SECURITY_PROTOCOL": "SASL_SSL"},
		{"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN"},
		{"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "OAUTHBEARER"},
		{"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "GSSAPI", "KAFKA_SASL_USERNAME": "u", "KAFKA_SASL_PASSWORD": "p"},
		{"KAFKA_SASL_MECHANISM": "PLAIN"},
		{"KAFKA_TLS_CA_FILE": "/ca.pem"},
		{"KAFKA_SECURITY_PROTOCOL": "TLS"},
		{"KAFKA_RETRY_BACKOFF": "5s", "KAFKA_RETRY_BACKOFF_MAX": "1s"},
	}
	for _, extra := range bad {
		m := map[string]string{"KAFKA_BOOTSTRAP_SERVERS": "b:9092"}
		for k, v := range extra {
			m[k] = v
		}
		if _, err := Load(env(m)); err == nil {
			t.Errorf("%v accepted", extra)
		}
	}
	if _, err := Load(env(map[string]string{"INGEST_MODE": "kafka"})); err == nil {
		t.Fatal("kafka mode without brokers accepted")
	}
}

func TestAPIKeys(t *testing.T) {
	keys, err := ParseAPIKeys("demo-key-0001=acme, other-key-0002=globex")
	if err != nil || len(keys) != 2 || keys[HashKey("demo-key-0001")] != "acme" {
		t.Fatalf("%v %v", keys, err)
	}
	for k := range keys {
		if strings.Contains(k, "demo") {
			t.Fatal("raw key kept in memory")
		}
	}
	for _, bad := range []string{"nokey", "short=acme", "long-enough-key=Acme Corp", "k1-long-enough=a,k1-long-enough=b"} {
		if _, err := ParseAPIKeys(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestAllProblemsAreReportedTogether(t *testing.T) {
	_, err := Load(env(map[string]string{
		"CHUNK_MAX_TOKENS": "100", "CHUNK_OVERLAP_TOKENS": "60", "MIN_SUPPORT": "2", "RAG_SHUTDOWN_TIMEOUT": "soon", "RETRIEVAL_MODE": "magic",
	}))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"CHUNK_OVERLAP_TOKENS", "MIN_SUPPORT", "RAG_SHUTDOWN_TIMEOUT", "RETRIEVAL_MODE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
}

func TestNumbersAndDurationsThatWouldSwitchSomethingOff(t *testing.T) {
	for key, val := range map[string]string{
		"MIN_SUPPORT": "NaN", "CACHE_SIMILARITY": "nan", "RATE_LIMIT_RPS": "Inf",
		"HTTP_TIMEOUT": "0", "CACHE_TTL": "0s", "KAFKA_PUBLISH_TIMEOUT": "0", "KAFKA_DLT_RETENTION": "0",
		"KAFKA_COMPRESSION": "snappy", "ANTHROPIC_EFFORT": "huge",
	} {
		if _, err := Load(env(map[string]string{key: val})); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=%s: %v", key, val, err)
		}
	}
	c, err := Load(env(map[string]string{"KAFKA_COMPRESSION": "GZIP", "KAFKA_DLT_RETENTION": "168h", "ANTHROPIC_EFFORT": "off"}))
	if err != nil || c.Kafka.Compression != "gzip" || c.Kafka.DLTRetention != 168*time.Hour || c.AnthropicEffort != "off" {
		t.Fatalf("%+v %v", c.Kafka, err)
	}
	c, _ = Load(env(nil))
	if c.Kafka.Compression != "lz4" || c.Kafka.DLTRetention != 672*time.Hour || c.AnthropicEffort != "auto" {
		t.Fatalf("defaults: %+v effort %s", c.Kafka, c.AnthropicEffort)
	}
}
