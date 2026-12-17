// Author: Animesh Kumar Dubey

// Command embedpipe is the real-time embedding and enrichment pipeline: a
// Kafka consumer that keeps a pgvector index fresh, the query API, and tools
// to generate, replay, benchmark and evaluate.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/internal/config"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `embedpipe: real-time embedding and enrichment pipeline for a support desk

Usage:
  embedpipe <command> [flags]

Commands:
  serve        run the query API (--demo streams synthetic events through an in-process pipeline)
  pipeline     consume change events from Kafka and keep the index fresh
  generate     write the synthetic change stream to a file or to Kafka
  replay       run a stream file through the pipeline in memory, or produce it to Kafka
  search       run one semantic search against the configured index
  migrate      apply the embedded Postgres migrations
  topics       create the Kafka topics and wait for partition leaders
  bench        measure throughput and event-to-searchable lag in memory
  eval         score similar tickets and article suggestions on the labelled stream
  healthcheck  probe a running server (for container health checks)
  version      print the version

Configuration is read from the environment; see README.md. Run
"embedpipe <command> -h" for the flags of a command.
`

type command func(ctx context.Context, args []string, stdout, stderr io.Writer) error

var commands = map[string]command{
	"serve":       cmdServe,
	"pipeline":    cmdPipeline,
	"generate":    cmdGenerate,
	"replay":      cmdReplay,
	"search":      cmdSearch,
	"migrate":     cmdMigrate,
	"topics":      cmdTopics,
	"bench":       cmdBench,
	"eval":        cmdEval,
	"healthcheck": cmdHealthcheck,
	"version": func(_ context.Context, _ []string, stdout, _ io.Writer) error {
		_, err := fmt.Fprintln(stdout, "embedpipe", version)
		return err
	},
}

// errUsage marks a usage error (exit status 2).
var errUsage = errors.New("usage error")

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) < 1 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(stdout, usage)
		if len(args) < 1 {
			return 2
		}
		return 0
	}
	cmd, ok := commands[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "embedpipe: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
	if err := cmd(ctx, args[1:], stdout, stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "embedpipe %s: %v\n", args[0], err)
		if errors.Is(err, errUsage) {
			return 2
		}
		return 1
	}
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("embedpipe "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%w: unexpected arguments %v", errUsage, fs.Args())
	}
	return nil
}

func loadConfig() (config.Config, error) { return config.FromEnv() }

func newLogger(cfg config.Config, w io.Writer) *slog.Logger {
	var level slog.Level
	_ = level.UnmarshalText([]byte(cfg.LogLevel))
	opts := &slog.HandlerOptions{Level: level}
	if strings.EqualFold(cfg.LogFormat, "text") {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}
