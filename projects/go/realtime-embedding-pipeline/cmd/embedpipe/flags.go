package main

import (
	"flag"
	"runtime"
)

// flagSet lets the generator flags be shared by generate, bench and eval.
type flagSet struct{ *flag.FlagSet }

func numCPU() int { return runtime.NumCPU() }
