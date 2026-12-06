// Package demo is the body of the example client: it evaluates the flags of the full example through the OpenFeature
// Go SDK, with the OFREP provider pointed at a running relay. The command in the parent directory only passes it the
// process arguments and streams.
package demo

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/open-feature/go-sdk-contrib/providers/ofrep"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
)

const (
	// DefaultURL is the client address of the relay that bootstrap.example.yaml starts.
	DefaultURL = "http://127.0.0.1:1031"
	// DefaultKey is the placeholder API key of bootstrap.example.yaml. Change it before real use.
	DefaultKey = "example-api-key-change-me"

	requestTimeout  = 10 * time.Second
	setupTimeout    = 10 * time.Second
	shutdownTimeout = 5 * time.Second

	exitFailed = 1
	exitUsage  = 2
)

// Config says where the relay is and which API key it expects.
type Config struct {
	URL string
	Key string
}

// visitor is one user of the application: the evaluation context holds who it is.
type visitor struct {
	id      string
	country string
}

func (v visitor) context() openfeature.EvaluationContext {
	return openfeature.NewEvaluationContext(v.id, map[string]any{"country": v.country})
}

// Run registers the OFREP provider, prints four evaluations to stdout and shuts the provider down. It returns an error
// when the relay cannot be reached, refuses the key, or does not know one of the flags.
func Run(ctx context.Context, cfg Config, stdout io.Writer) (err error) {
	api := isolated.NewAPI()
	provider := ofrep.NewProvider(cfg.URL, ofrep.WithApiKeyAuth(cfg.Key), ofrep.WithTimeout(requestTimeout))

	setupCtx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()

	err = api.SetProviderAndWait(setupCtx, provider)
	if err != nil {
		return fmt.Errorf("register provider: %w", err)
	}

	defer func() {
		// a fresh context: the one of the program may be cancelled already
		down, stop := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer stop()

		shutErr := api.Shutdown(down)
		if shutErr != nil {
			err = errors.Join(err, fmt.Errorf("shut down provider: %w", shutErr))
		}
	}()

	client := api.NewClient()

	for _, user := range []visitor{{id: "user-1", country: "US"}, {id: "user-2", country: "FR"}} {
		banner, bannerErr := client.StringValueDetails(ctx, "banner-text", "", user.context())
		if bannerErr != nil {
			return fmt.Errorf("evaluate banner-text: %w", bannerErr)
		}

		_, err = fmt.Fprintf(stdout, "banner-text for %s (country %s): %s (variant %s)\n",
			user.id, user.country, banner.Value, banner.Variant)
		if err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}

	first := visitor{id: "user-1", country: "US"}

	checkout, err := client.BooleanValueDetails(ctx, "new-checkout", false, first.context())
	if err != nil {
		return fmt.Errorf("evaluate new-checkout: %w", err)
	}

	limits, err := client.ObjectValueDetails(ctx, "checkout-limits", map[string]any{}, first.context())
	if err != nil {
		return fmt.Errorf("evaluate checkout-limits: %w", err)
	}

	_, err = fmt.Fprintf(stdout, "new-checkout for %s: %t (variant %s)\ncheckout-limits for %s: %v (variant %s)\n",
		first.id, checkout.Value, checkout.Variant, first.id, limits.Value, limits.Variant)
	if err != nil {
		return fmt.Errorf("write output: %w", err)
	}

	return nil
}

// Main parses the arguments, runs the client and returns the exit status: 0 on success, 1 when a call fails, 2 for a
// wrong argument. Problems go to stderr.
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg := Config{}

	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.URL, "url", DefaultURL, "client address of the relay")
	fs.StringVar(&cfg.Key, "key", DefaultKey, "API key of the flag set")

	err := fs.Parse(args)
	if err != nil {
		return exitUsage
	}

	err = Run(ctx, cfg, stdout)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "client:", err)

		return exitFailed
	}

	return 0
}
