// Tests for what the service commands check before they touch Postgres or
// Kafka: missing settings, bad settings and bad flags.
//
// Author: Animesh Kumar Dubey

package main

import (
	"strings"
	"testing"
)

func TestServiceCommandsNeedTheirServices(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{"migrate without a database", nil, []string{"migrate"}, "ragsvc migrate: DATABASE_URL is not set"},
		{"topics without kafka", nil, []string{"topics"}, "ragsvc topics: KAFKA_BOOTSTRAP_SERVERS is not set"},
		{"worker without kafka", nil, []string{"worker"}, "ragsvc worker: KAFKA_BOOTSTRAP_SERVERS is not set"},
		{"worker without a database", map[string]string{"KAFKA_BOOTSTRAP_SERVERS": "localhost:1"}, []string{"worker"},
			"ragsvc worker: DATABASE_URL is not set: the worker writes to the shared store"},
		{"migrate with a bad setting", map[string]string{"MIN_SUPPORT": "2"}, []string{"migrate"}, "MIN_SUPPORT"},
		{"topics with a bad setting", map[string]string{"MIN_SUPPORT": "2"}, []string{"topics"}, "MIN_SUPPORT"},
		{"worker with a bad setting", map[string]string{"MIN_SUPPORT": "2"}, []string{"worker"}, "MIN_SUPPORT"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			offline(t)
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			code, _, errOut := runCmd(t, c.args...)
			if code != 1 || !strings.Contains(errOut, c.want) {
				t.Fatalf("got %d %q, want exit 1 with %q", code, errOut, c.want)
			}
		})
	}
}

func TestServiceCommandsRejectUnknownFlags(t *testing.T) {
	offline(t)
	for _, cmd := range []string{"migrate", "topics", "worker"} {
		if code, _, _ := runCmd(t, cmd, "--no-such-flag"); code != 2 {
			t.Fatalf("%s with a bad flag: exit %d, want 2", cmd, code)
		}
		if code, _, _ := runCmd(t, cmd, "-h"); code != 0 {
			t.Fatalf("%s -h: exit %d, want 0", cmd, code)
		}
	}
}

func TestEnvOr(t *testing.T) {
	t.Setenv("RAGSVC_TEST_ENV_OR", "")
	if got := envOr("RAGSVC_TEST_ENV_OR", "fallback"); got != "fallback" {
		t.Fatalf("unset: %q", got)
	}
	t.Setenv("RAGSVC_TEST_ENV_OR", "set")
	if got := envOr("RAGSVC_TEST_ENV_OR", "fallback"); got != "set" {
		t.Fatalf("set: %q", got)
	}
}
