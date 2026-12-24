// Command generate writes the clients of the registry (design B40): the OpenAPI document, the
// Go client and the CLI's commands. Run it from the module's directory after a change to the
// API (`just generate`) and commit what it writes; the tests fail while a committed file is not
// current.
//
// It also writes the patch of the example database's probe (probe.go) from its script.
package main

import (
	"fmt"
	"os"

	"github.com/govengers/livewire/generate"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/generated"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if err := writeDatabaseProbePatch("."); err != nil {
		return err
	}
	registry, err := controller.Contract()
	if err != nil {
		return err
	}
	return generate.Write(registry, generated.Options("."))
}
