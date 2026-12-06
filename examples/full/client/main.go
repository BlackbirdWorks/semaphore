// Command client asks a running relay for flag values over OFREP, using only the standard library.
package main

import (
	"context"
	"os"
	"os/signal"

	"github.com/blackbirdworks/semaphore/examples/full/client/ofrep"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := ofrep.Main(ctx, os.Args[1:], os.Stdout, os.Stderr)

	stop()
	os.Exit(code)
}
