// Command client asks a running relay for flag values over OFREP, using only the standard library.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/blackbirdworks/semaphore/examples/full/client/ofrep"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := ofrep.Run(ctx, os.Args[1:], os.Stdout)

	stop()

	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
