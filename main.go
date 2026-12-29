// Command cmotion runs one planned handoff at a time. It has no network listener.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"os"

	"github.com/Blueteam-au/cMotion/internal/migration"
)

func main() {
	if err := migration.Run(os.Args[1:], os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
		_ = json.NewEncoder(os.Stderr).Encode(map[string]string{"error": err.Error()})
		os.Exit(1)
	}
}
