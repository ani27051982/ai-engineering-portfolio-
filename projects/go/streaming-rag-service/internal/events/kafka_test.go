// Tests for the Kafka client options (plaintext, TLS, SASL, CA file) and the
// topic names.
//
// Author: Animesh Kumar Dubey

package events

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
)

func clientWith(t *testing.T, k config.Kafka) *kgo.Client {
	t.Helper()
	opts, err := ClientOpts(k, "test")
	if err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func TestClientOptsPlaintext(t *testing.T) {
	cl := clientWith(t, config.Kafka{Brokers: []string{"b1:9092"}, ClientID: "ragsvc", SecurityProtocol: config.Plaintext})
	if got := cl.OptValue(kgo.SeedBrokers).([]string); len(got) != 1 || got[0] != "b1:9092" {
		t.Fatalf("seeds %v", got)
	}
	if cl.OptValue(kgo.ClientID) != "ragsvc-test" {
		t.Fatalf("client id %v", cl.OptValue(kgo.ClientID))
	}
	if tc, _ := cl.OptValue(kgo.DialTLSConfig).(*tls.Config); tc != nil {
		t.Fatal("TLS configured for PLAINTEXT")
	}
	if len(cl.OptValue(kgo.SASL).([]sasl.Mechanism)) != 0 {
		t.Fatal("SASL configured for PLAINTEXT")
	}
}

func TestClientOptsTLS(t *testing.T) {
	cl := clientWith(t, config.Kafka{Brokers: []string{"b:9094"}, SecurityProtocol: config.SSL})
	tc, _ := cl.OptValue(kgo.DialTLSConfig).(*tls.Config)
	if tc == nil || tc.MinVersion != tls.VersionTLS12 {
		t.Fatalf("tls config %+v", tc)
	}
}

func TestClientOptsSASLMechanisms(t *testing.T) {
	for mech, want := range map[string]string{"PLAIN": "PLAIN", "SCRAM-SHA-256": "SCRAM-SHA-256", "SCRAM-SHA-512": "SCRAM-SHA-512", "OAUTHBEARER": "OAUTHBEARER"} {
		cl := clientWith(t, config.Kafka{Brokers: []string{"b:9093"}, SecurityProtocol: config.SASLSSL, SASLMechanism: mech,
			SASLUsername: "u", SASLPassword: "p", SASLOAuthTokenFile: "/token"})
		ms := cl.OptValue(kgo.SASL).([]sasl.Mechanism)
		if len(ms) != 1 || ms[0].Name() != want {
			t.Errorf("%s: mechanisms %v", mech, ms)
		}
	}
}

func TestClientOptsCAFile(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.pem")
	_ = os.WriteFile(bad, []byte("not a certificate"), 0o600)
	k := config.Kafka{Brokers: []string{"b:9094"}, SecurityProtocol: config.SSL, TLSCAFile: bad}
	if _, err := ClientOpts(k, "x"); err == nil {
		t.Fatal("a CA file without certificates was accepted")
	}
	k.TLSCAFile = filepath.Join(dir, "missing.pem")
	if _, err := ClientOpts(k, "x"); err == nil {
		t.Fatal("a missing CA file was accepted")
	}
	if _, err := ClientOpts(config.Kafka{}, "x"); err == nil {
		t.Fatal("empty broker list accepted")
	}
}

func TestClientOptsCompression(t *testing.T) {
	// Azure Event Hubs accepts gzip or nothing.
	for name, want := range map[string]kgo.CompressionCodec{"": kgo.Lz4Compression(), "lz4": kgo.Lz4Compression(), "gzip": kgo.GzipCompression(), "none": kgo.NoCompression()} {
		cl := clientWith(t, config.Kafka{Brokers: []string{"b:9092"}, SecurityProtocol: config.Plaintext, Compression: name})
		if got := cl.OptValue(kgo.ProducerBatchCompression).([]kgo.CompressionCodec); got[0] != want {
			t.Errorf("KAFKA_COMPRESSION=%s: %v", name, got)
		}
	}
}

func TestTopics(t *testing.T) {
	ts := Topics(config.Kafka{TopicPrefix: "rag.", Partitions: 6})
	if len(ts) != 3 || ts[0].Name != "rag.document.submitted" || ts[0].Partitions != 6 || ts[2].Name != "rag.document.submitted.dlt" || ts[2].Partitions != 1 {
		t.Fatalf("%+v", ts)
	}
	if ts[2].Retention != 28*24*time.Hour {
		t.Fatalf("DLT retention %s", ts[2].Retention)
	}
	// Event Hubs keeps at most 7 days in its standard tier.
	if ts := Topics(config.Kafka{DLTRetention: 7 * 24 * time.Hour}); ts[2].Retention != 7*24*time.Hour {
		t.Fatalf("KAFKA_DLT_RETENTION ignored: %s", ts[2].Retention)
	}
}
