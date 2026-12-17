// Flag set wrapper shared by the generate, bench and eval subcommands, plus a
// CPU count helper.
//
// Author: Animesh Kumar Dubey

package main

import (
	"flag"
	"runtime"
)

// flagSet lets the generator flags be shared by generate, bench and eval.
type flagSet struct{ *flag.FlagSet }

func numCPU() int { return runtime.NumCPU() }
