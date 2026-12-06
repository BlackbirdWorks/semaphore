// Command client asks a running relay for flag values over OFREP, using only the standard library.
package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	requestTimeout = 10 * time.Second
	maxAnswerBytes = 1 << 20
)

var (
	errStatus     = errors.New("unexpected status")
	errFlagFailed = errors.New("flag failed")
)

// evalRequest is the body of an OFREP call: the context says who asks.
type evalRequest struct {
	Context map[string]any `json:"context"`
}

// evalResult is one evaluated flag. A flag that failed carries an error code instead of a value.
type evalResult struct {
	Key       string `json:"key"`
	Value     any    `json:"value"`
	Variant   string `json:"variant"`
	Reason    string `json:"reason"`
	ErrorCode string `json:"errorCode"`
}

// bulkResponse is the answer of the call that evaluates every flag.
type bulkResponse struct {
	Flags []evalResult `json:"flags"`
}

// call sends one OFREP request and decodes the JSON answer into out.
func call(ctx context.Context, base, path, key string, body evalRequest, out any) error {
	payload, err := json.Marshal(body, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", key)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("call %s: %w", path, err)
	}
	defer resp.Body.Close()

	data, err := boundedio.Read(resp.Body, maxAnswerBytes)
	if err != nil {
		return fmt.Errorf("read answer of %s: %w", path, err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("call %s: %w %d: %s", path, errStatus, resp.StatusCode, data)
	}

	err = json.Unmarshal(data, out, jsonkit.Lenient())
	if err != nil {
		return fmt.Errorf("decode answer of %s: %w", path, err)
	}

	return nil
}

// run evaluates banner-text for a free user and a pro user, then every flag in one call, and prints the answers.
func run(ctx context.Context, args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("client", flag.ContinueOnError)
	url := fs.String("url", "http://127.0.0.1:1031", "address of the relay client API")
	key := fs.String("key", "example-api-key-change-me", "API key of the flag set")

	err := fs.Parse(args)
	if err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}

	users := []struct{ id, plan string }{{"user-1", "free"}, {"user-2", "pro"}}
	for _, user := range users {
		var result evalResult

		body := evalRequest{Context: map[string]any{"targetingKey": user.id, "plan": user.plan}}

		err = call(ctx, *url, "/ofrep/v1/evaluate/flags/banner-text", *key, body, &result)
		if err != nil {
			return err
		}

		fmt.Fprintf(stdout, "banner-text for %s (%s plan): %v (variant %s)\n",
			user.id, user.plan, result.Value, result.Variant)
	}

	var bulk bulkResponse

	body := evalRequest{Context: map[string]any{"targetingKey": "user-1", "plan": "free"}}

	err = call(ctx, *url, "/ofrep/v1/evaluate/flags", *key, body, &bulk)
	if err != nil {
		return err
	}

	fmt.Fprintf(stdout, "all flags for user-1: %d\n", len(bulk.Flags))

	for _, result := range bulk.Flags {
		if result.ErrorCode != "" {
			return fmt.Errorf("%w: %s: %s", errFlagFailed, result.Key, result.ErrorCode)
		}

		fmt.Fprintf(stdout, "  %s = %v (%s)\n", result.Key, result.Value, result.Reason)
	}

	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)

	stop()

	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
