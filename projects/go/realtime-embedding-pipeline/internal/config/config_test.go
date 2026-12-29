// Tests for config loading: offline defaults, provider selection, API key
// hashing and Kafka security.
//
// Author: Animesh Kumar Dubey

package config

import (
	"strings"
	"testing"
)

func load(vars map[string]string) (Config, error) {
	return Load(func(k string) string { return vars[k] })
}

func TestDefaultsRunOffline(t *testing.T) {
	c, err := load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.EmbeddingsProvider != "hashing" || c.EmbeddingDim != 384 || c.EnrichProvider != "standin" || c.LLMProvider != "standin" {
		t.Fatalf("providers %+v", c)
	}
	if c.RedisKeyPrefix != "emb:" || c.Kafka.EventsTopic() != "emb.cdc.events" || c.Kafka.DLTTopic() != "emb.cdc.events.dlt" ||
		c.Kafka.UpdatedTopic() != "emb.index.updated" || c.Kafka.Enabled() {
		t.Fatalf("namespaces %+v", c.Kafka)
	}
	if c.OpenAIModel != "gpt-4o-mini" || c.OpenAIEmbedModel != "text-embedding-3-small" || c.AnthropicModel != "claude-sonnet-5-5" {
		t.Fatal("model defaults")
	}
}

func TestProvidersFollowTheKeys(t *testing.T) {
	c, err := load(map[string]string{"OPENAI_API_KEY": "sk-x", "ANTHROPIC_API_KEY": "ak-x"})
	if err != nil {
		t.Fatal(err)
	}
	if c.EmbeddingsProvider != "openai" || c.EmbeddingDim != 1536 || c.EnrichProvider != "anthropic" || c.LLMProvider != "anthropic" {
		t.Fatalf("%s %d %s %s", c.EmbeddingsProvider, c.EmbeddingDim, c.EnrichProvider, c.LLMProvider)
	}
	if _, err := load(map[string]string{"EMBEDDINGS_PROVIDER": "openai"}); err == nil {
		t.Fatal("openai embeddings without a key accepted")
	}
}

func TestAPIKeysAreHashedAndValidated(t *testing.T) {
	c, err := load(map[string]string{"EMB_API_KEYS": "dev-key-0001=demo, dev-key-0002=other"})
	if err != nil {
		t.Fatal(err)
	}
	if c.APIKeys[HashKey("dev-key-0001")] != "demo" || len(c.APIKeys) != 2 {
		t.Fatalf("keys %v", c.APIKeys)
	}
	for k := range c.APIKeys {
		if strings.Contains(k, "dev-key") {
			t.Fatal("a plain key is kept in memory")
		}
	}
	for _, bad := range []string{"short=demo", "nokey", "dev-key-0001=Not A Slug"} {
		if _, err := load(map[string]string{"EMB_API_KEYS": bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestKafkaSecurityCombinations(t *testing.T) {
	ok := map[string]string{"KAFKA_BOOTSTRAP_SERVERS": "b-1:9096", "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
		"KAFKA_SASL_MECHANISM": "SCRAM-SHA-512", "KAFKA_SASL_USERNAME": "u", "KAFKA_SASL_PASSWORD": "p"}
	c, err := load(ok)
	if err != nil || !c.Kafka.TLS() || !c.Kafka.SASL() {
		t.Fatalf("%v %+v", err, c.Kafka)
	}
	bad := map[string]string{"KAFKA_BOOTSTRAP_SERVERS": "b:9092", "KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "PLAIN"}
	if _, err := load(bad); err == nil {
		t.Fatal("SASL PLAIN without credentials accepted")
	}
	if _, err := load(map[string]string{"KAFKA_SECURITY_PROTOCOL": "TLS"}); err == nil {
		t.Fatal("unknown protocol accepted")
	}
}

func TestOtherValidation(t *testing.T) {
	for _, vars := range []map[string]string{
		{"REDIS_URL": "http://x"},
		{"REDIS_URL": "redis://x:6379/12", "REDIS_CA_CERT": "/ca.pem"},
		{"CHUNK_MAX_TOKENS": "100", "CHUNK_OVERLAP_TOKENS": "60"},
		{"RETRY_BASE": "2s", "RETRY_MAX": "1s"},
		{"EMB_CORS_ORIGINS": "localhost"},
		{"DATABASE_URL": "postgres://u@h/db?sslmode=bogus"},
	} {
		if _, err := load(vars); err == nil {
			t.Errorf("%v accepted", vars)
		}
	}
	if m, err := DBSSLMode("postgres://u@h/db?sslmode=require"); err != nil || m != "require" {
		t.Fatalf("%q %v", m, err)
	}
}

func TestTypedSettingsReportBadValues(t *testing.T) {
	for key, val := range map[string]string{
		"RATE_LIMIT_RPS":      "fast",
		"KAFKA_CREATE_TOPICS": "maybe",
		"DB_AUTO_MIGRATE":     "sometimes",
		"DRAIN_TIMEOUT":       "-1s",
		"DB_MAX_CONNS":        "0",
	} {
		_, err := load(map[string]string{key: val})
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=%s: %v", key, val, err)
		}
	}
	c, err := load(map[string]string{"RATE_LIMIT_RPS": "2.5", "KAFKA_CREATE_TOPICS": "true"})
	if err != nil || c.RateLimitRPS != 2.5 || !c.Kafka.CreateTopics {
		t.Fatalf("%v %+v", err, c)
	}
}

func TestKafkaCompression(t *testing.T) {
	load := func(v string) (Config, error) {
		return Load(func(k string) string { return map[string]string{"KAFKA_COMPRESSION": v}[k] })
	}
	if c, err := load(""); err != nil || c.Kafka.Compression != "lz4" {
		t.Fatalf("default %q %v", c.Kafka.Compression, err)
	}
	if c, err := load("gzip"); err != nil || c.Kafka.Compression != "gzip" {
		t.Fatalf("gzip: %q %v", c.Kafka.Compression, err)
	}
	if _, err := load("brotli"); err == nil {
		t.Fatal("unknown codec accepted")
	}
}
