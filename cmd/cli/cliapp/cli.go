package cliapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/alecthomas/kong"

	"github.com/blackbirdworks/semaphore/cmd/cli/config"
	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/cmd/cli/usage"
	"github.com/blackbirdworks/semaphore/internal/errlog"
)

type runOptions struct {
	Stdout    io.Writer
	Stderr    io.Writer
	LookupEnv func(string) (string, bool)
	ReadFile  func(string) ([]byte, error)
	Build     Build
	Args      []string
}

// Main runs the semaphore-cli command line with injected arguments, streams, environment lookup, and build metadata,
// returning the process exit code.
func Main(
	ctx context.Context,
	args []string,
	stdout, stderr io.Writer,
	lookupEnv func(string) (string, bool),
	build Build,
) int {
	return run(ctx, &runOptions{
		Args:      args,
		Stdout:    stdout,
		Stderr:    stderr,
		LookupEnv: lookupEnv,
		ReadFile:  os.ReadFile,
		Build:     build,
	})
}

// deps are the dependencies of the commands, with the environment and the file reader of the process.
func (opts *runOptions) deps() (config.Deps, segment.Deps, usage.Deps) {
	segDeps := segment.DefaultDeps()
	segDeps.LookupEnv = opts.LookupEnv
	segDeps.ReadFile = opts.ReadFile

	return config.Deps{LookupEnv: opts.LookupEnv, ReadFile: opts.ReadFile}, segDeps,
		usage.Deps{LookupEnv: opts.LookupEnv, ReadFile: opts.ReadFile}
}

func run(ctx context.Context, opts *runOptions) int {
	code, err := execute(ctx, opts)
	if err == nil {
		return code
	}

	helper.PrintFatal(helper.FatalPrinter(opts.Stderr), func(int) {}, err)

	return helper.ExitCodeOf(err)
}

func execute(ctx context.Context, opts *runOptions) (int, error) {
	var command cli

	parser, err := newParser(&command, opts.Stdout, opts.Stderr, opts.Build)
	if err != nil {
		return helper.ExitFailure, err
	}

	if len(opts.Args) == 0 {
		traceCtx, traceErr := kong.Trace(parser, nil)
		if traceErr != nil {
			return helper.ExitFailure, fmt.Errorf("trace root help: %w", traceErr)
		}

		printErr := traceCtx.PrintUsage(false)
		if printErr != nil {
			return helper.ExitFailure, fmt.Errorf("print root help: %w", printErr)
		}

		return 0, nil
	}

	kctx, exited, err := helper.Parse(parser, opts.Args)
	if exited {
		return 0, nil
	}

	if err != nil {
		return handleParseError(err, opts)
	}

	streams := helper.Streams{Stdout: opts.Stdout, Stderr: opts.Stderr}
	cfgDeps, segDeps, usageDeps := opts.deps()

	kctx.BindTo(ctx, (*context.Context)(nil))

	err = kctx.Run(&command.Config, &command.Segment, &command.Usage, &streams, &cfgDeps, &segDeps, &usageDeps)
	if err != nil {
		return helper.ExitCodeOf(err), err
	}

	return 0, nil
}

func handleParseError(err error, opts *runOptions) (int, error) {
	parseErr, ok := errors.AsType[*kong.ParseError](err)
	if !ok {
		return helper.ExitFailure, fmt.Errorf("%w: %w", helper.ErrUsage, err)
	}

	group := jsonErrorGroup(parseErr.Context)
	if group == configCmdKey {
		sel := parseErr.Context.Selected()
		if sel != nil && sel.Name == configCmdKey && helper.IsMissingSubcommand(parseErr) {
			printErr := parseErr.Context.PrintUsage(false)
			if printErr != nil {
				return helper.ExitFailure, fmt.Errorf("print config help: %w", printErr)
			}

			return 0, nil
		}
	}

	if group != "" {
		val, found := helper.ScanOutputFlag(parseErr.Context.Flags(), opts.Args)
		reportedErr := helper.ReportJSONError(
			opts.Stdout,
			found && val == "json",
			nil,
			fmt.Errorf("%w: %w", helper.ErrUsage, err),
		)

		return helper.ExitCodeOf(reportedErr), reportedErr
	}

	if parseErr.Context.Selected() == nil {
		prevStdout := parseErr.Context.Kong.Stdout
		parseErr.Context.Kong.Stdout = opts.Stderr
		errlog.Warn(context.Background(), "PrintUsage", parseErr.Context.PrintUsage(false))
		parseErr.Context.Kong.Stdout = prevStdout
	}

	return helper.ExitFailure, fmt.Errorf("%w: %w", helper.ErrUsage, err)
}

func jsonErrorGroup(kctx *kong.Context) string {
	if kctx == nil {
		return ""
	}

	for _, item := range kctx.Path {
		if item.Command == nil {
			continue
		}

		if item.Command.Name == configCmdKey {
			return item.Command.Name
		}
	}

	return ""
}
