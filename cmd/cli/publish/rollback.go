package publish

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
)

// RollbackCmd restores the objects of an older generation as a new, higher generation.
type RollbackCmd struct {
	To uint64 `help:"${helpPubTo}" name:"to" placeholder:"GENERATION" required:"true"`

	SignUnverified bool `help:"${helpSignUnverified}" name:"sign-unverified-content"`
}

// Help returns the detailed description of publish rollback for kong's help output.
func (RollbackCmd) Help() string {
	return `Reads the history copy of generation --to, checks that every object it lists still exists with the listed
size and checksum, and writes a new generation, higher than the one in the bucket, with the same objects. Nothing is
uploaded: objects are immutable. The manifest is written with the same conditional write as publish. Nothing is
written when the bucket already lists these objects ("no change"). Exit codes as publish; 5 when the history copy
or an object is missing or corrupted, or when signing is on and the history copy has no valid signature by a
trusted key (the signer's own, or one given with --trusted-key; --sign-unverified-content overrides, after you
inspected the content). --dry-run and --generation apply; --replace-invalid-manifest does not.`
}

// Run executes the rollback.
func (r RollbackCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	var err error
	if parent.Replace {
		err = fmt.Errorf("%w: --replace-invalid-manifest does not apply to rollback", helper.ErrUsage)
	} else {
		err = runRollback(ctx, streams, &r, parent, deps)
	}

	repErr := helper.ReportJSONError(streams.Stdout, parent.Output == outputJSON, errorDetails, err)
	if repErr != nil {
		return fmt.Errorf("%w", repErr)
	}

	return nil
}

func runRollback(ctx context.Context, streams *helper.Streams, cmd *RollbackCmd, opts *Cmd, deps *Deps) error {
	err := checkOutput(opts.Output)
	if err != nil {
		return err
	}

	tf := opts.targetFlags()

	tgt, err := resolveTarget(&tf, deps)
	if err != nil {
		return withCode(err)
	}

	pub, err := newPublisher(ctx, tgt, deps, func(msg string) { _, _ = fmt.Fprintln(streams.Stderr, msg) })
	if err != nil {
		return withCode(err)
	}

	created := deps.Now().UTC().Truncate(time.Second)

	res, err := pub.Rollback(ctx, s3publish.RollbackRequest{
		To: cmd.To, Generation: opts.Generation, CreatedAt: &created, DryRun: opts.DryRun,
		SignUnverified: cmd.SignUnverified,
	})
	if err != nil {
		noteLive(streams.Stderr, res)

		return withCode(hintUnverified(err))
	}

	warnSkipped(streams.Stderr, res)

	return printRollback(streams.Stdout, opts.Output, res)
}

// jsonRollback is the JSON output of publish rollback.
type jsonRollback struct { //nolint:govet // field order is the order of the JSON output
	Channel            string       `json:"channel"`
	ManifestKey        string       `json:"manifestKey"`
	ManifestETag       string       `json:"manifestETag"`
	HistoryKey         string       `json:"historyKey"`
	Generation         uint64       `json:"generation"`
	PreviousGeneration uint64       `json:"previousGeneration"`
	RolledBackTo       uint64       `json:"rolledBackTo"`
	Changed            bool         `json:"changed"`
	Written            bool         `json:"written"`
	DryRun             bool         `json:"dryRun"`
	Checked            int          `json:"checked"`
	Skipped            []string     `json:"skipped"`
	Requests           jsonRequests `json:"requests"`
	Objects            []jsonObject `json:"objects"`
	Warnings           []string     `json:"warnings"`
}

// printRollback writes the outcome of Rollback.
func printRollback(w io.Writer, format string, res *s3publish.Result) error {
	if format == outputJSON {
		out := jsonRollback{
			Channel: res.Channel, ManifestKey: res.ManifestKey, ManifestETag: res.ManifestETag,
			HistoryKey: res.HistoryKey, Generation: res.Generation, PreviousGeneration: res.Previous,
			RolledBackTo: res.RolledBackTo, Changed: res.Changed, Written: res.Written, DryRun: res.DryRun,
			Checked: res.Present, Skipped: append([]string{}, res.Skipped...), Requests: requestsOf(res.Requests),
			Objects: jsonObjects(res), Warnings: append([]string{}, res.Warnings...),
		}

		return writeJSON(w, out)
	}

	out := &lineWriter{out: w}
	line := out.printf

	switch {
	case !res.Changed:
		line("no change: %s already lists the objects of generation %d; nothing written",
			res.ManifestKey, res.RolledBackTo)
	case res.DryRun:
		line("dry run: would write generation %d (the bucket holds %d) with the objects of generation %d to %s, "+
			"channel %s; nothing written",
			res.Generation, res.Previous, res.RolledBackTo, res.ManifestKey, res.Channel)
	default:
		line("rolled back to generation %d: wrote generation %d (was %d) to %s, channel %s",
			res.RolledBackTo, res.Generation, res.Previous, res.ManifestKey, res.Channel)
	}

	line("checked %d objects, skipped %d (other connections)", res.Present, len(res.Skipped))
	line("requests: %d get, %d head, %d put", res.Requests.Get, res.Requests.Head, res.Requests.Put)

	if res.ManifestETag != "" {
		line("manifest etag: %s", res.ManifestETag)
	}

	if res.HistoryKey != "" {
		line("history copy: %s", res.HistoryKey)
	}

	for _, o := range res.Objects {
		line("  %-12s  %s  %s (%d bytes)", o.Status, o.Name, o.Key, o.Size)
	}

	for _, name := range res.Skipped {
		line("note: object %s belongs to another connection and was not checked", name)
	}

	for _, warning := range res.Warnings {
		line("warning: %s", warning)
	}

	return out.err
}
