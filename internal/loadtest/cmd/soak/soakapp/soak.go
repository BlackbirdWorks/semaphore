package soakapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"runtime/pprof"
	"time"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
)

const (
	// Exit codes of the command, besides 0 and 1.
	exitUsage       = 2
	exitInterrupted = 130
)

var (
	errUnknownProtocol = errors.New("unknown protocol")
	errUnknownTarget   = errors.New("unknown target")
)

// Runner executes the soak loop against target and returns its report. [Main] uses [loadtest.Run]; a test can
// pass a deterministic sampler to [Run] instead of the one that waits for the clock.
type Runner func(
	ctx context.Context,
	target loadtest.Target,
	opts *loadtest.Options,
	out io.Writer,
) loadtest.Report

// soakTarget wraps [loadtest.Target] so newTarget returns a concrete type: it embeds the target, so every method,
// FlagsPerCall included, is the one of the wrapped target.
type soakTarget struct {
	loadtest.Target
}

// Main parses args and runs the soak harness until ctx is cancelled, returning the process exit code
// (0 PASS, 1 FAIL or stopped by the memory safety limit, 2 usage or setup error, 130 interrupted).
func Main(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return Run(ctx, args, stdout, stderr, loadtest.Run)
}

// Run is [Main] with the soak loop that execute stands for.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, execute Runner) int {
	opts, err := ParseCommandLine(args)
	if err != nil {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprintf(stderr, "soak: %v\n\n%s", err, UsageText())

		return exitUsage
	}

	if opts.Help {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprint(stdout, UsageText())

		return 0
	}

	slog.SetLogLoggerLevel(slog.LevelError)

	if opts.CPUProfile != "" {
		stop, startCPUProfileErr := startCPUProfile(opts.CPUProfile)
		if startCPUProfileErr != nil {
			//nolint:errcheck // best-effort CLI/report output write
			_, _ = fmt.Fprintln(stderr, "error:", startCPUProfileErr)

			return exitUsage
		}
		defer stop()
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}

	target, err := newTarget(ctx, &opts, workers)
	if err != nil {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprintln(stderr, "error:", err)

		return exitUsage
	}
	defer target.Close()

	name := fmt.Sprintf("target=%s exporter=%s workers=%d", opts.Target, opts.Exporter, workers)
	if opts.Target == "relay" {
		name += " endpoint=" + opts.Endpoint + " protocol=" + opts.Protocol
	}

	//nolint:errcheck // best-effort CLI/report output write
	_, _ = fmt.Fprintf(stdout, "# %s GOMAXPROCS=%d %s duration=%s\n",
		name, runtime.GOMAXPROCS(0), runtime.Version(), opts.Duration)

	rep := execute(ctx, target, &loadtest.Options{
		Name: name, Duration: opts.Duration, Interval: opts.Interval, Workers: workers,
		WarmupIntervals: opts.Warmup,
	}, stdout)
	if ctx.Err() != nil {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprintln(stderr, "interrupted: no verdict")

		return exitInterrupted
	}

	rep.Summary(stdout)

	if rep.Stopped || !rep.Pass {
		return 1
	}

	return 0
}

// newTarget builds the target selected by the options.
func newTarget(ctx context.Context, opts *Command, workers int) (soakTarget, error) {
	mode, err := loadtest.ParseExporterMode(opts.Exporter)
	if err != nil {
		return soakTarget{}, fmt.Errorf("parse exporter mode: %w", err)
	}

	switch opts.Target {
	case "library":
		libTarget, libErr := loadtest.NewLibraryTarget(ctx, loadtest.LibraryOptions{
			FlagKey: opts.FlagKey, ExporterMode: mode,
			FlushInterval: time.Duration(opts.FlushMs) * time.Millisecond, MaxEventInMemory: opts.MaxEvents,
		})
		if libErr != nil {
			return soakTarget{}, fmt.Errorf("create library soak target: %w", libErr)
		}

		return soakTarget{Target: libTarget}, nil
	case "relay":
		endpoint, parseEndpointErr := relay.ParseEndpoint(opts.Endpoint)
		if parseEndpointErr != nil {
			return soakTarget{}, fmt.Errorf("parse relay endpoint: %w", parseEndpointErr)
		}

		if opts.Protocol != "http1" && opts.Protocol != "h2c" {
			return soakTarget{}, fmt.Errorf("%w %q (want http1 or h2c)", errUnknownProtocol, opts.Protocol)
		}

		//nolint:contextcheck // the loopback relay is stopped by Target.Close, which takes no context, not by ctx
		relayTarget, relayErr := relay.NewTarget(relay.Options{
			FlagsYAML: loadtest.FlagsYAML(), ExporterMode: mode, H2C: opts.Protocol == "h2c",
			FlushIntervalMs: opts.FlushMs, MaxEventInMemory: opts.MaxEvents,
		}, endpoint, opts.FlagKey, workers)
		if relayErr != nil {
			return soakTarget{}, fmt.Errorf("create relay soak target: %w", relayErr)
		}

		return soakTarget{Target: relayTarget}, nil
	default:
		return soakTarget{}, fmt.Errorf("%w %q", errUnknownTarget, opts.Target)
	}
}

// startCPUProfile starts a CPU profile written to path and returns the function that stops it.
func startCPUProfile(path string) (func(), error) {
	file, err := os.Create(path) //nolint:gosec // operator-configured path
	if err != nil {
		return nil, fmt.Errorf("create CPU profile file: %w", err)
	}

	startCPUProfileErr := pprof.StartCPUProfile(file)
	if startCPUProfileErr != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = file.Close()

		return nil, fmt.Errorf("start CPU profile: %w", startCPUProfileErr)
	}

	return func() {
		pprof.StopCPUProfile()

		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = file.Close()
	}, nil
}
