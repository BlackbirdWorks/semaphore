package publish

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
)

// PromoteCmd copies the live objects of one channel to a new generation of another channel.
type PromoteCmd struct {
	From         string `help:"${helpPromFrom}"   name:"from"          placeholder:"CHANNEL" required:"true"`
	To           string `help:"${helpPromTo}"     name:"to"            placeholder:"CHANNEL" required:"true"`
	CreateTarget bool   `help:"${helpPromCreate}" name:"create-target"`

	SignUnverified bool `help:"${helpSignUnverified}" name:"sign-unverified-content"`
}

// Help returns the detailed description of publish promote for kong's help output.
func (PromoteCmd) Help() string {
	return `Reads the live manifest of channel --from, checks that every object it lists still exists with the listed
size and checksum, and writes a new generation of channel --to with the same objects. The new generation is the one
of --to plus one, whatever the generation of --from is. Nothing is uploaded: objects are immutable. The manifest is
written with the same conditional write as publish, followed by its history copy. Nothing is written when --to
already lists these objects ("no change"). A missing manifest of --from or of --to is an error (exit 5); only
--create-target lets promote write the first manifest of --to (generation 1). The manifest key of a channel is
<prefix>manifests/<channel>.yaml, or the key of the bootstrap file for the channel of that file. Exit codes as
publish. With signing on, the live manifest of --from must carry a valid signature by a trusted key (the
signer's own, or one given with --trusted-key), else exit 5; --sign-unverified-content overrides, after you
inspected the content. --dry-run and --generation apply; --channel, --manifest-key and
--replace-invalid-manifest do not.`
}

// Run executes the promotion.
func (c PromoteCmd) Run(ctx context.Context, parent *Cmd, streams *helper.Streams, deps *Deps) error {
	var err error

	switch {
	case parent.Replace:
		err = fmt.Errorf("%w: --replace-invalid-manifest does not apply to promote", helper.ErrUsage)
	case parent.Channel != "" || parent.ManifestKey != "":
		err = fmt.Errorf(
			"%w: --channel and --manifest-key do not apply to promote (use --from and --to)",
			helper.ErrUsage,
		)
	default:
		err = runPromote(ctx, streams, &c, parent, deps)
	}

	repErr := helper.ReportJSONError(streams.Stdout, parent.Output == outputJSON, errorDetails, err)
	if repErr != nil {
		return fmt.Errorf("%w", repErr)
	}

	return nil
}

func runPromote(ctx context.Context, streams *helper.Streams, cmd *PromoteCmd, opts *Cmd, deps *Deps) error {
	err := checkOutput(opts.Output)
	if err != nil {
		return err
	}

	err = s3publish.CheckChannel(cmd.To)
	if err != nil {
		return withCode(fmt.Errorf("--to: %w", err))
	}

	tf := opts.targetFlags()
	tf.channel = cmd.To

	tgt, err := resolveTarget(&tf, deps)
	if err != nil {
		return withCode(err)
	}

	pub, err := newPublisher(ctx, tgt, deps, func(msg string) { _, _ = fmt.Fprintln(streams.Stderr, msg) })
	if err != nil {
		return withCode(err)
	}

	created := deps.Now().UTC().Truncate(time.Second)

	res, err := pub.Promote(ctx, s3publish.PromoteRequest{
		From: cmd.From, FromManifestKey: tgt.keyFor(cmd.From), Generation: opts.Generation, CreatedAt: &created,
		CreateTarget: cmd.CreateTarget, DryRun: opts.DryRun, SignUnverified: cmd.SignUnverified,
	})
	if err != nil {
		noteLive(streams.Stderr, res)

		return withCode(hintUnverified(err))
	}

	warnSkipped(streams.Stderr, res)

	return printPromote(streams.Stdout, opts.Output, res)
}

// warnSkipped says on w which objects were not checked because they belong to other connections.
func warnSkipped(w io.Writer, res *s3publish.Result) {
	if len(res.Skipped) > 0 {
		_, _ = fmt.Fprintf(w, "warning: %d object(s) belong to other connections and were NOT checked "+
			"(this client reads one bucket): %s\n", len(res.Skipped), strings.Join(res.Skipped, ", "))
	}
}

// hintUnverified adds the flags to the error of a source manifest that no trusted key signed.
func hintUnverified(err error) error {
	if errors.Is(err, s3publish.ErrUnverified) {
		return fmt.Errorf("%w (--sign-unverified-content signs it after you inspected it; "+
			"--trusted-key ID=FILE trusts the key of an older signature)", err)
	}

	return err
}

// jsonPromote is the JSON output of publish promote.
type jsonPromote struct { //nolint:govet // field order is the order of the JSON output
	From               string       `json:"from"`
	To                 string       `json:"to"`
	ManifestKey        string       `json:"manifestKey"`
	ManifestETag       string       `json:"manifestETag"`
	HistoryKey         string       `json:"historyKey"`
	Generation         uint64       `json:"generation"`
	PreviousGeneration uint64       `json:"previousGeneration"`
	SourceGeneration   uint64       `json:"sourceGeneration"`
	Changed            bool         `json:"changed"`
	Written            bool         `json:"written"`
	DryRun             bool         `json:"dryRun"`
	Checked            int          `json:"checked"`
	Skipped            []string     `json:"skipped"`
	Requests           jsonRequests `json:"requests"`
	Objects            []jsonObject `json:"objects"`
	Warnings           []string     `json:"warnings"`
}

// printPromote writes the outcome of Promote.
func printPromote(w io.Writer, format string, res *s3publish.Result) error {
	if format == outputJSON {
		out := jsonPromote{
			From: res.PromotedFrom, To: res.Channel, ManifestKey: res.ManifestKey, ManifestETag: res.ManifestETag,
			HistoryKey: res.HistoryKey, Generation: res.Generation, PreviousGeneration: res.Previous,
			SourceGeneration: res.SourceGeneration, Changed: res.Changed, Written: res.Written, DryRun: res.DryRun,
			Checked: res.Present, Skipped: append([]string{}, res.Skipped...), Requests: requestsOf(res.Requests),
			Objects: jsonObjects(res), Warnings: append([]string{}, res.Warnings...),
		}

		return writeJSON(w, out)
	}

	out := &lineWriter{out: w}
	line := out.printf

	switch {
	case !res.Changed:
		line("no change: channel %s already lists the objects of channel %s (generation %d); nothing written",
			res.Channel, res.PromotedFrom, res.SourceGeneration)
	case res.DryRun:
		line("dry run: would write generation %d of channel %s (it holds %d) with the objects of channel %s "+
			"generation %d to %s; nothing written",
			res.Generation, res.Channel, res.Previous, res.PromotedFrom, res.SourceGeneration, res.ManifestKey)
	default:
		line("promoted channel %s generation %d to channel %s: wrote generation %d (was %d) to %s",
			res.PromotedFrom, res.SourceGeneration, res.Channel, res.Generation, res.Previous, res.ManifestKey)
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

	for _, warning := range res.Warnings {
		line("warning: %s", warning)
	}

	return out.err
}

// jsonObjects lists the objects of a result for the JSON output.
func jsonObjects(res *s3publish.Result) []jsonObject {
	out := make([]jsonObject, 0, len(res.Objects))
	for _, o := range res.Objects {
		out = append(out, jsonObject{Name: o.Name, Status: string(o.Status), Key: o.Key, Size: o.Size})
	}

	return out
}
