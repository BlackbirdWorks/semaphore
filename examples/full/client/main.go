// Command client asks a running relay for flag values through the OpenFeature Go SDK and its OFREP provider.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/open-feature/go-sdk-contrib/providers/ofrep"
	"github.com/open-feature/go-sdk/openfeature"

	"github.com/blackbirdworks/semaphore/examples/full/client/demo"
)

const (
	// exitNoMessage is the exit code when even the error message could not be written.
	exitNoMessage = 2

	requestTimeout  = 10 * time.Second
	shutdownTimeout = 5 * time.Second
)

func main() {
	url := flag.String("url", "http://127.0.0.1:1031", "client address of the relay")
	key := flag.String("key", "<your-api-key>", "API key of the flag set")

	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	err := run(ctx, *url, *key)

	stop()

	if err != nil {
		_, writeErr := fmt.Fprintln(os.Stderr, "client:", err)
		if writeErr != nil {
			os.Exit(exitNoMessage)
		}

		os.Exit(1)
	}
}

// run is the program: register the OFREP provider with the OpenFeature SDK, evaluate the flags, shut the SDK down.
func run(ctx context.Context, url, key string) (runErr error) {
	provider := ofrep.NewProvider(url, ofrep.WithApiKeyAuth(key), ofrep.WithTimeout(requestTimeout))

	err := openfeature.SetProviderWithContextAndWait(ctx, provider)
	if err != nil {
		return fmt.Errorf("register provider: %w", err)
	}

	// a fresh context: the one of the program may be cancelled already
	defer func() {
		down, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()

		runErr = errors.Join(runErr, openfeature.ShutdownWithContext(down))
	}()

	err = demo.Print(ctx, openfeature.NewDefaultClient(), os.Stdout)
	if err != nil {
		return fmt.Errorf("print: %w", err)
	}

	return nil
}
