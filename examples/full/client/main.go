// Command client asks a running relay for flag values through the OpenFeature Go SDK and its OFREP provider.
package main

import (
	"context"
	"os"
	"os/signal"

	"github.com/blackbirdworks/semaphore/examples/full/client/demo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := demo.Main(ctx, os.Args[1:], os.Stdout, os.Stderr)

	stop()
	os.Exit(code)
}
