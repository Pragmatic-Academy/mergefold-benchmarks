// Command bench is the Temporal chain4 benchmark's one binary:
//
//	bench worker    the SDK worker, in the engine container (engine/start.sh)
//	bench scenario  the load generator, samplers and checks, in the tools container
//	bench report    prints result files as Markdown tables
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: bench worker|scenario|report [options]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "worker":
		err = workerMain(os.Args[2:])
	case "scenario":
		err = scenarioMain(os.Args[2:])
	case "report":
		err = reportMain(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}
