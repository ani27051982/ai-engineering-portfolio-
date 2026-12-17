// Author: Animesh Kumar Dubey

// Package testenv gives integration tests their connection settings and
// isolated namespaces (Redis key prefixes, Kafka topic names) so test runs never
// collide with each other or with other projects sharing the same servers.
package testenv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/streaming-rag-service/internal/events"
)

// Getenv returns the variable or a default.
func Getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// DatabaseURL is the Postgres used by integration tests.
func DatabaseURL() string {
	return Getenv("DATABASE_URL", "postgresql://portfolio:portfolio@localhost:5432/ragsearch")
}

// RedisURL is the Redis used by integration tests (database 8).
func RedisURL() string { return Getenv("REDIS_URL", "redis://localhost:6379/8") }

// KafkaBrokers is the Kafka bootstrap list.
func KafkaBrokers() []string {
	return strings.Split(Getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), ",")
}

// Suffix returns a short random hex string.
func Suffix() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Redis connects and registers cleanup of every key under a fresh prefix
// ("rag:it-<random>:"). It never flushes the database.
func Redis(t *testing.T) (redis.UniversalClient, string) {
	t.Helper()
	opts, err := redis.ParseURL(RedisURL())
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis at %s: %v", RedisURL(), err)
	}
	prefix := "rag:it-" + Suffix() + ":"
	t.Cleanup(func() {
		ctx := context.Background()
		for key := range c.Scan(ctx, 0, prefix+"*", 200).Iterator().Vals(ctx) {
			c.Del(ctx, key)
		}
		_ = c.Close()
	})
	return c, prefix
}

// Schema creates a uniquely named Postgres schema ("it_<random>") that is
// dropped with everything in it when the test ends, so tests never touch each
// other's tables or anything else in the shared database.
func Schema(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, DatabaseURL())
	if err != nil {
		t.Fatalf("postgres: %v", err)
	}
	defer conn.Close(ctx)
	name := "it_" + Suffix() + Suffix()[:4]
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, err := pgx.Connect(ctx, DatabaseURL())
		if err != nil {
			t.Logf("cleanup: %v", err)
			return
		}
		defer c.Close(ctx)
		if _, err := c.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", name, err)
		}
	})
	return name
}

// Kafka returns settings with a fresh topic prefix ("rag.it-<random>.") and
// consumer group, creates the service's topics explicitly (3 partitions) and
// waits for their leaders. The topics are deleted when the test ends.
func Kafka(t *testing.T) config.Kafka {
	t.Helper()
	sfx := Suffix()
	k := config.Kafka{
		Brokers: KafkaBrokers(), ClientID: "ragsvc-it", SecurityProtocol: config.Plaintext,
		TopicPrefix: "rag.it-" + sfx + ".", ConsumerGroup: "rag-it-" + sfx,
		Partitions: 3, ReplicationFactor: 1, MaxAttempts: 3,
		RetryBackoff: 20 * time.Millisecond, RetryBackoffMax: 100 * time.Millisecond, PublishTimeout: 10 * time.Second,
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	specs := events.Topics(k)
	if err := events.EnsureTopics(ctx, cl, 1, specs); err != nil {
		cl.Close()
		t.Fatalf("kafka at %v: %v", k.Brokers, err)
	}
	t.Cleanup(func() {
		defer cl.Close()
		names := make([]string, len(specs))
		for i, s := range specs {
			names[i] = s.Name
		}
		adm := kadm.NewClient(cl)
		// The group goes first: the broker refuses to delete a group whose
		// members have not finished leaving, so retry briefly. Per topic and per
		// group failures come back in the responses, not in err.
		retry(t, "delete group "+k.ConsumerGroup, func(ctx context.Context) error {
			rs, err := adm.DeleteGroups(ctx, k.ConsumerGroup)
			if err == nil {
				err = rs.Error()
			}
			if errors.Is(err, kerr.GroupIDNotFound) {
				return nil
			}
			return err
		})
		retry(t, "delete topics", func(ctx context.Context) error {
			rs, err := adm.DeleteTopics(ctx, names...)
			if err == nil {
				err = rs.Error()
			}
			if errors.Is(err, kerr.UnknownTopicOrPartition) {
				return nil
			}
			return err
		})
	})
	return k
}

// retry runs a cleanup step up to ten times, 300ms apart, and logs (rather than
// fails on) a step that never succeeds.
func retry(t *testing.T, what string, step func(context.Context) error) {
	var err error
	for range 10 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = step(ctx)
		cancel()
		if err == nil {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Logf("cleanup: %s: %v", what, err)
}

// Eventually polls cond every 50ms until it is true or the timeout passes.
func Eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
