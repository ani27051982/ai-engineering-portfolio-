// Author: Animesh Kumar Dubey

// Command ragsvc is the streaming RAG service: an HTTP API, a Kafka indexing
// worker, and command-line tools to migrate, ingest, ask and evaluate.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const usage = `ragsvc: streaming retrieval-augmented answers over a multi-tenant knowledge base

Usage:
  ragsvc <command> [flags]

Commands:
  serve        run the HTTP API (add --with-worker to index Kafka submissions in-process)
  worker       consume document.submitted from Kafka and index documents
  migrate      apply the embedded Postgres migrations
  topics       create the Kafka topics and wait for partition leaders
  ingest       load a directory of markdown documents into a tenant
  ask          answer one question from the command line
  eval         score retrieval and answers against the labelled question set
  healthcheck  probe a running server or worker (for container health checks)
  version      print the version

Configuration is read from the environment; see README.md. Run
"ragsvc <command> -h" for the flags of a command.
`

type command func(ctx context.Context, args []string, stdout, stderr io.Writer) error

var commands = map[string]command{
	"serve":       cmdServe,
	"worker":      cmdWorker,
	"migrate":     cmdMigrate,
	"topics":      cmdTopics,
	"ingest":      cmdIngest,
	"ask":         cmdAsk,
	"eval":        cmdEval,
	"healthcheck": cmdHealthcheck,
	"version": func(_ context.Context, _ []string, stdout, _ io.Writer) error {
		_, err := fmt.Fprintln(stdout, "ragsvc", version)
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
		fmt.Fprintf(stderr, "ragsvc: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
	if err := cmd(ctx, args[1:], stdout, stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "ragsvc %s: %v\n", args[0], err)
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

// newFlags returns a flag set that reports errors instead of exiting.
func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("ragsvc "+name, flag.ContinueOnError)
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
	return nil
}
