// Unit tests for the Kafka client options and the in-memory log.
//
// Author: Animesh Kumar Dubey

package stream

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
)

func TestClientOptsSecurityProtocols(t *testing.T) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.pem")
	notPEM := filepath.Join(dir, "not.pem")
	_ = os.WriteFile(ca, []byte(testCA), 0o600)
	_ = os.WriteFile(notPEM, []byte("hello"), 0o600)
	base := config.Kafka{Brokers: []string{"localhost:9092"}, ClientID: "embedpipe", PublishTimeout: time.Second}

	if _, err := ClientOpts(config.Kafka{}, "x"); err == nil {
		t.Fatal("no brokers")
	}
	ok := []config.Kafka{base}
	for _, mech := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"} {
		k := base
		k.SecurityProtocol, k.SASLMechanism, k.SASLUsername, k.SASLPassword = config.SASLSSL, mech, "u", "p"
		k.SASLOAuthTokenFile = filepath.Join(dir, "token")
		ok = append(ok, k)
	}
	k := base
	k.SecurityProtocol, k.TLSCAFile = config.SSL, ca
	ok = append(ok, k)
	for _, k := range ok {
		opts, err := ClientOpts(k, "test")
		if err != nil || len(opts) < 5 {
			t.Errorf("%s %s: %v", k.SecurityProtocol, k.SASLMechanism, err)
		}
	}

	bad := []struct {
		k    config.Kafka
		want string
	}{
		{config.Kafka{Brokers: base.Brokers, SecurityProtocol: config.SSL, TLSCAFile: filepath.Join(dir, "missing.pem")}, "read KAFKA_TLS_CA_FILE"},
		{config.Kafka{Brokers: base.Brokers, SecurityProtocol: config.SSL, TLSCAFile: notPEM}, "no PEM certificates"},
		{config.Kafka{Brokers: base.Brokers, SecurityProtocol: config.SASLPlaintext, SASLMechanism: "GSSAPI"}, "unsupported SASL mechanism"},
	}
	for _, c := range bad {
		if _, err := ClientOpts(c.k, "test"); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("want %q, got %v", c.want, err)
		}
	}
	if _, err := NewKafkaProducer(config.Kafka{}, "x"); err == nil {
		t.Fatal("producer without brokers")
	}
	if _, err := NewKafkaSource(config.Kafka{}, "g", []string{"t"}); err == nil {
		t.Fatal("source without brokers")
	}
}

func TestMemLogLagAndClose(t *testing.T) {
	m := NewMemLog(2)
	m.CreateTopic("events", 2)
	p := m.Producer()
	defer p.Close()
	ctx := context.Background()
	if err := p.Produce(ctx, Record{Topic: "events", Key: []byte("a")}, Record{Topic: "events", Key: []byte("b")},
		Record{Topic: "events", Key: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	if lag := m.Lag("g", "events"); lag != 3 {
		t.Fatalf("lag %d", lag)
	}
	c := m.Consumer("g", "events")
	c.PollWait = 50 * time.Millisecond
	recs, err := c.Poll(ctx)
	if err != nil || len(recs) != 3 {
		t.Fatalf("%v %d", err, len(recs))
	}
	offs := map[TP]Offset{}
	for _, r := range recs {
		offs[r.TP()] = Offset{Next: r.Offset + 1}
	}
	if err := c.Commit(ctx, offs); err != nil {
		t.Fatal(err)
	}
	if lag := m.Lag("g", "events"); lag != 0 {
		t.Fatalf("lag after commit %d", lag)
	}
	c.Close()
	if _, err := c.Poll(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("poll after close: %v", err)
	}
	m.FailProduce = func(Record) error { return errors.New("broker down") }
	if err := p.Produce(ctx, Record{Topic: "events"}); err == nil {
		t.Fatal("produce should fail")
	}
}

// testCA is a self-signed certificate used only to fill the CA pool.
const testCA = `-----BEGIN CERTIFICATE-----
MIIBhTCCASugAwIBAgIQIRi6zePL6mKjOipn+dNuaTAKBggqhkjOPQQDAjASMRAw
DgYDVQQKEwdBY21lIENvMB4XDTE3MTAyMDE5NDMwNloXDTE4MTAyMDE5NDMwNlow
EjEQMA4GA1UEChMHQWNtZSBDbzBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABD0d
7VNhbWvZLWPuj/RtHFjvtJBEwOkhbN/BnnE8rnZR8+sbwnc/KhCk3FhnpHZnQz7B
5aETbbIgmuvewdjvSBSjYzBhMA4GA1UdDwEB/wQEAwICpDATBgNVHSUEDDAKBggr
BgEFBQcDATAPBgNVHRMBAf8EBTADAQH/MCkGA1UdEQQiMCCCDmxvY2FsaG9zdDo1
NDUzgg4xMjcuMC4wLjE6NTQ1MzAKBggqhkjOPQQDAgNIADBFAiEA2zpJEPQyz6/l
Wf86aX6PepsntZv2GYlA5UpabfT2EZICICpJ5h/iI+i341gBmLiAFQOyTDT+/wQc
6MF9+Yw1Yy0t
-----END CERTIFICATE-----`
