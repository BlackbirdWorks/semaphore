package helper

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/blackbirdworks/semaphore/modules/core/legacy"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	// WarnLevel is the severity of a warning line of command output.
	WarnLevel Level = "WARNING"
	// InfoLevel is the severity of an informational diagnostic (progress, notes): it goes to stderr.
	InfoLevel Level = "INFO"
	// StatusLevel is the severity of a line that is the result of the command (for example "Valid Semaphore
	// configuration"): it is printed like an info line, on stdout.
	StatusLevel Level = "STATUS"
	// ErrorLevel is the severity of an error line of command output.
	ErrorLevel Level = "ERROR"
	// DefaultLevel is the severity of an output line when none is given.
	DefaultLevel Level = "DEFAULT"
)

// Level is the severity of a line of command output.
type Level = string

// OutputLine is a line of command output with its severity.
type OutputLine struct {
	Text  string
	Level Level
}

// Output collects the lines printed by a command.
type Output struct {
	Lines []OutputLine
}

// PrefixPrinter writes error lines with the label of [ErrorLevel] to its writer.
type PrefixPrinter struct {
	writer io.Writer
	color  bool
}

// Add appends a line with the given level to the output and returns it.
func (o *Output) Add(line string, level Level) Output {
	o.Lines = append(o.Lines, OutputLine{Text: line, Level: level})

	return *o
}

// PrintLines writes the collected lines to stdout and stderr. stdout carries results only: [StatusLevel] and
// [DefaultLevel] lines go to stdout; every diagnostic ([InfoLevel], [WarnLevel], [ErrorLevel]) goes to stderr.
// Diagnostic lines carry a coloured label unless the environment opts out of colour (see [ColorEnabled]).
func (o *Output) PrintLines(stdout, stderr io.Writer) error {
	withColor := ColorEnabled(os.Getenv)

	for _, line := range o.Lines {
		writer := stdout

		switch line.Level {
		case InfoLevel, WarnLevel, ErrorLevel:
			writer = stderr
		}

		_, err := fmt.Fprintln(writer, RenderLine(line.Level, line.Text, withColor))
		if err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}

	return nil
}

// FatalPrinter returns the printer of the final error line of every command: it writes to stderr, so that stdout
// carries results only.
func FatalPrinter(stderr io.Writer) *PrefixPrinter {
	return &PrefixPrinter{writer: stderr, color: ColorEnabled(os.Getenv)}
}

// Printf formats like [fmt.Sprintf] and writes the result as an [ErrorLevel] line. A trailing newline of the text
// ends the line: no second one is added.
func (p *PrefixPrinter) Printf(format string, a ...any) {
	//nolint:errcheck // best-effort CLI error/warning write
	_, _ = io.WriteString(p.writer, renderPrefixed(ErrorLevel, fmt.Sprintf(format, a...), p.color))
}

// PrintFatal prints err with printer, then calls exit with the code of the error ([ExitCodeOf]). The printer and
// the exit function are parameters so that the callers that must not stop the process (tests) can pass their own.
func PrintFatal(printer *PrefixPrinter, exit func(int), err error) {
	printer.Printf("error executing command: %s\n", urlredact.ErrorText(err))
	exit(ExitCodeOf(err))
}

// LegacyWarner returns the Warner of a CLI command: the use of a legacy name is logged once, through
// the logger of ctx (the default logger of the process when it carries none).
func LegacyWarner(ctx context.Context) *legacy.Warner {
	return LegacyWarnerTo(ctx, func() *slog.Logger { return logctx.From(ctx) })
}

// LegacyWarnerTo is LegacyWarner with the logger it writes to: logger is called for every warning, so a
// default logger replaced after the warner was built is still honoured.
func LegacyWarnerTo(ctx context.Context, logger func() *slog.Logger) *legacy.Warner {
	return legacy.NewWarner(func(kind, message string) {
		logger().LogAttrs(
			ctx,
			slog.LevelWarn,
			"legacy name used",
			slog.String("legacyName", kind),
			slog.String("detail", message),
		)
	})
}
