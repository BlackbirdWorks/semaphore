// Package demo evaluates the flags of the full example with an OpenFeature client and prints the answers. The client
// comes from the caller, so a program uses the global OpenFeature API (see main.go in the parent directory) and a test
// uses a client of its own.
package demo

import (
	"context"
	"fmt"
	"io"

	"github.com/open-feature/go-sdk/openfeature"
)

// visitor is one user of the application: the evaluation context holds who it is.
type visitor struct {
	id      string
	country string
}

func (v visitor) context() openfeature.EvaluationContext {
	return openfeature.NewEvaluationContext(v.id, map[string]any{"country": v.country})
}

// Print evaluates four flags and writes one line per answer to stdout. It returns an error when the relay cannot be
// reached, refuses the key or does not know a flag, with a hint for the user, or when stdout cannot be written.
func Print(ctx context.Context, client openfeature.IClient, stdout io.Writer) error {
	first := visitor{id: "user-1", country: "US"}

	for _, user := range []visitor{first, {id: "user-2", country: "FR"}} {
		banner, err := client.StringValueDetails(ctx, "banner-text", "", user.context())
		if err != nil {
			return failure("banner-text", banner.ErrorCode, err)
		}

		_, err = fmt.Fprintf(stdout, "banner-text for %s (country %s): %s (variant %s)\n",
			user.id, user.country, banner.Value, banner.Variant)
		if err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}

	checkout, err := client.BooleanValueDetails(ctx, "new-checkout", false, first.context())
	if err != nil {
		return failure("new-checkout", checkout.ErrorCode, err)
	}

	limits, err := client.ObjectValueDetails(ctx, "checkout-limits", map[string]any{}, first.context())
	if err != nil {
		return failure("checkout-limits", limits.ErrorCode, err)
	}

	_, err = fmt.Fprintf(stdout, "new-checkout for %s: %t (variant %s)\ncheckout-limits for %s: %v (variant %s)\n",
		first.id, checkout.Value, checkout.Variant, first.id, limits.Value, limits.Variant)
	if err != nil {
		return fmt.Errorf("write output: %w", err)
	}

	return nil
}
