// Author: Animesh Kumar Dubey

// Package testenv gives the integration tests their connection settings and
// isolated namespaces (a Postgres schema, a Redis key prefix, Kafka topic
// names and consumer groups per test), so runs never collide with each other
// or with other projects on the same servers.
package testenv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/stream"
)

// Getenv returns the variable or a default.
func Getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// DatabaseURL is the Postgres of the integration tests.
func DatabaseURL() string {
	return Getenv("DATABASE_URL", "postgresql://portfolio:portfolio@localhost:5432/embedpipe")
}

// RedisURL is the Redis of the integration tests (database 12).
func RedisURL() string { return Getenv("REDIS_URL", "redis://localhost:6379/12") }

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

// Schema creates a schema "emb_it_<random>" that is dropped with its contents
// when the test ends.
func Schema(t testing.TB) string {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, DatabaseURL())
	if err != nil {
		t.Fatalf("postgres at %s: %v", DatabaseURL(), err)
	}
	name := "emb_it_" + Suffix()
	if _, err := conn.Exec(ctx, "CREATE EXTENSION IF NOT EXISTS vector"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close(ctx)
	t.Cleanup(func() {
		conn, err := pgx.Connect(context.Background(), DatabaseURL())
		if err != nil {
			return
		}
		_, _ = conn.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE")
		_ = conn.Close(context.Background())
	})
	return name
}

// Redis connects and removes every key under a fresh prefix "emb:it-<random>:"
// when the test ends. It never flushes the database.
func Redis(t testing.TB) (redis.UniversalClient, string) {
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
	prefix := "emb:it-" + Suffix() + ":"
	t.Cleanup(func() {
		ctx := context.Background()
		for key := range c.Scan(ctx, 0, prefix+"*", 200).Iterator().Vals(ctx) {
			c.Del(ctx, key)
		}
		_ = c.Close()
	})
	return c, prefix
}

// Kafka returns a configuration with a unique topic prefix "emb.it-<random>."
// and consumer group, creates the topics, waits for their leaders, and
// deletes them when the test ends.
func Kafka(t testing.TB, partitions int) config.Kafka {
	t.Helper()
	s := Suffix()
	k := config.Kafka{Brokers: KafkaBrokers(), ClientID: "embedpipe-it", SecurityProtocol: config.Plaintext,
		TopicPrefix: "emb.it-" + s + ".", ConsumerGroup: "emb-it-" + s, Partitions: partitions, ReplicationFactor: 1,
		PublishTimeout: 10 * time.Second}
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := stream.EnsureTopics(ctx, cl, 1, stream.Topics(k)); err != nil {
		cl.Close()
		t.Fatalf("kafka at %v: %v", k.Brokers, err)
	}
	t.Cleanup(func() {
		adm := kadm.NewClient(cl)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		var names []string
		for _, ts := range stream.Topics(k) {
			names = append(names, ts.Name)
		}
		_, _ = adm.DeleteTopics(ctx, names...)
		_, _ = adm.DeleteGroups(ctx, k.ConsumerGroup)
		cl.Close()
	})
	return k
}
