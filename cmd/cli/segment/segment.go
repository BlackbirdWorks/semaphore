package segment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"reflect"
	"strings"
	"time"

	"github.com/alecthomas/kong"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const (
	verbAdd    = "add"
	verbRemove = "remove"
	verbImport = "import"
)

// ErrNoInput is the failure of add or remove without an id and without --from.
var ErrNoInput = errors.New("give at least one id, or --from <file|->")

// Cmd is the segment command group.
type Cmd struct {
	Add    AddCmd    `cmd:""                 help:"${helpSegAdd}"`
	Remove RemoveCmd `cmd:""                 help:"${helpSegRemove}"`
	Stat   StatCmd   `cmd:""                 help:"${helpSegStat}"`
	Bump   BumpCmd   `cmd:""                 help:"${helpSegBump}"`
	Import ImportCmd `cmd:""                 help:"${helpSegImport}"`
	Sync   SyncCmd   `cmd:""                 help:"${helpSegSync}"`
	Debug  bool      `help:"${helpSegDebug}" name:"debug"`
}

// Common are the flags that name the segment and the store.
type Common struct {
	Config   string `help:"${helpSegConfig}" name:"config"   short:"c"`
	Segments string `help:"${helpSegDoc}"    name:"segments"`
	Segment  string `help:"${helpSegName}"   name:"segment"  required:"true"`
}

// session is a resolved segment and its connected store.
type session struct {
	store   segmentadmin.Store // nil on a store with no admin port: then plain is set
	plain   Plain
	seg     store.Store
	res     *resolved
	target  *segmentadmin.Target
	com     *Common
	log     *slog.Logger
	out     io.Writer
	warn    io.Writer
	closers []func()
	// lockTTL is the life of the writer lock; zero means the default of the writer.
	lockTTL time.Duration
	// concurrency is how many batches of a streamed call run at once; zero means the default of the writer.
	concurrency int
}

// inputSource is the ids of one command: a file, standard input or the arguments.
type inputSource struct {
	segmentadmin.Source
}

// readOnlyError is the failure of a write against a read-only endpoint, in one line for the operator. The cause stays
// in the chain, so [errors.Is] still finds it.
type readOnlyError struct{ err error }

// HelpVars returns the kong interpolation variables used by [Cmd] help tags.
func HelpVars() kong.Vars {
	return kong.Vars{
		"helpSegment": "Load and edit the members of a dynamic segment in its Valkey, Redis or DynamoDB store",
		"helpSegImport": "Make the members of a segment the ids of a file, standard input or S3. A set layout segment is " +
			"replaced with an atomic swap (a temporary key, then RENAME); with --diff, and for the keys layout, only the " +
			"difference is written",
		"helpSegAdd":    "Add ids to the segment; a snapshot segment announces the change, a lookup segment does not",
		"helpSegRemove": "Remove ids from the segment; a snapshot segment announces the change, a lookup segment does not",
		"helpSegBump": "Announce the segment again (write its version key, also for a lookup segment) and count its " +
			"metadata up",
		"helpSegStat": "Show whether the segment exists, how many members it has, its version, its ttl and the " +
			"metadata of the writer",
		"helpSegDiff": "Write only the difference between the store and the input: the planned counts are the " +
			"added, removed and unchanged ids. The store decides in place or swap; a lookup segment is always in place",
		"helpSegFrom": "File of ids, - for standard input, or s3://bucket/key " +
			"(s3://bucket/prefix/ for every object under it)",
		"helpSegConfig":      "Bootstrap file with the connections (or SEMAPHORE_CONFIG)",
		"helpSegDoc":         "Segments file (YAML or JSON) that defines the segment; required",
		"helpSegName":        "Name of the segment in the document",
		"helpSegDebug":       "Log each step to stderr (counts only, never an id)",
		"helpSegFormat":      "Input format: lines or csv",
		"helpSegColumn":      "CSV column of the id, from 1",
		"helpSegBatch":       "Ids of one SADD",
		"helpSegConcurrency": "Batches written at once (add and remove, not DynamoDB)",
		"helpSegVerbose":     "Print one line group for each batch (add and remove, not DynamoDB)",
		"helpSegMaxLine":     "Longest line; a longer one is rejected",
		"helpSegTTL":         "Life of the temporary key, refreshed by each batch",
		"helpSegLockTTL": "Life of the writer lock, renewed while the command works; " +
			"a command that dies holds the segment this long (one second or more)",
		"helpSegEmpty": "Accept an input with no id: the segment is emptied",
		"helpSegDry": "Read and validate the input, write nothing; with --diff or a keys layout segment, print the " +
			"planned counts",
		"helpSegIDs":  "Ids to add or remove",
		"helpSegScan": "Most keys that a keys layout segment is counted to",
		"helpSegSrc": "Name of the s3 connection of the bootstrap file that holds the source (needed when it has " +
			"more than one)",
		"helpSegMaxObj":   "Most objects of an s3 prefix; more is an error, never a partial read",
		"helpSegSegment":  "Segment to keep in step with the source",
		"helpSegInterval": "Pause between two checks of the source",
		"helpSegOnce":     "Check once and exit (0 when the source is unchanged or imported)",
		"helpSegSync":     "Keep the segment in step with an s3 object or prefix: import it when its fingerprint changes",
	}
}

func open(ctx context.Context, com *Common, debug bool, streams *helper.Streams, deps *Deps) (*session, error) {
	res, err := resolve(ctx, com, deps)
	if err != nil {
		return nil, err
	}

	logger := nilguard.Discard()
	if debug {
		logger = slogkit.NewTextLogger(streams.Stderr, slog.LevelDebug)
	}

	backend, err := deps.Connect(ctx, res.conn, res.secrets)
	if err != nil {
		return nil, fmt.Errorf("connection %q: %w", res.connName, err)
	}

	sess := &session{
		store: backend.Admin, plain: backend.Plain, seg: backend.Segments, res: res, target: res.target, com: com,
		log: logger, out: streams.Stdout, warn: streams.Stderr,
	}

	err = sess.ping(ctx)
	if err != nil {
		sess.close()

		return nil, fmt.Errorf("connection %q: %w", res.connName, err)
	}

	logger.LogAttrs(ctx, slog.LevelDebug, "segment resolved", slog.String("segment", com.Segment),
		slog.String("connection", res.connName), slog.String("layout", string(res.target.Layout)))

	return sess, nil
}

// ping checks the connection of whichever port the backend has.
func (s *session) ping(ctx context.Context) error {
	if s.store != nil {
		err := s.store.Ping(ctx)
		if err != nil {
			return fmt.Errorf("ping: %w", err)
		}

		return nil
	}

	err := s.plain.Ping(ctx)
	if err != nil {
		return fmt.Errorf("ping: %w", err)
	}

	return nil
}

// close releases the client and any source connections opened during the session.
func (s *session) close() {
	for _, fn := range s.closers {
		fn()
	}

	if s.store != nil {
		s.store.Close()

		return
	}

	s.plain.Close()
}

// forgetFingerprint removes the fingerprint of the source that the members were written from.
func (s *session) forgetFingerprint(ctx context.Context) error {
	if s.plain != nil {
		err := s.plain.ForgetFingerprint(ctx, s.target.Name)
		if err != nil {
			return fmt.Errorf("forget: %w", err)
		}

		return nil
	}

	keys, err := segmentadmin.ImportKeys(s.target.Key, "")
	if err != nil {
		return fmt.Errorf("fingerprint key: %w", err)
	}

	_, _, err = s.store.Unlink(ctx, keys.Source)
	if err != nil {
		return fmt.Errorf("unlink: %w", err)
	}

	return nil
}

// putFingerprint stores the stamp of the fingerprint of a source.
func (s *session) putFingerprint(ctx context.Context, stamp string) error {
	if s.plain != nil {
		err := s.plain.SetFingerprint(ctx, s.target.Name, stamp)
		if err != nil {
			return fmt.Errorf("store: %w", err)
		}

		return nil
	}

	keys, err := segmentadmin.ImportKeys(s.target.Key, "")
	if err != nil {
		return fmt.Errorf("fingerprint key: %w", err)
	}

	err = s.store.SetValue(ctx, keys.Source, stamp)
	if err != nil {
		return fmt.Errorf("set value: %w", err)
	}

	return nil
}

// plainRounds is what a sync round reads on a store with no admin port.
func (s *session) plainRounds() *plainRounds {
	return &plainRounds{plain: s.plain, name: s.target.Name, seg: s.seg}
}

// idStream gives the records of a source as the stream that the writer takes: a line with no id is a
// [segments.Reject].
func idStream(src segmentadmin.Source) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for {
			rec, err := src.Next()
			if errors.Is(err, io.EOF) {
				return
			}

			switch {
			case err != nil:
				yield("", err)

				return
			case rec.Reason != "":
				err = segments.Reject(segments.Reason(rec.Reason))
			}

			if !yield(rec.ID, err) {
				return
			}
		}
	}
}

// input opens the ids of --from, or the ids of the arguments. A read of standard input ends with the context.
func input(
	ctx context.Context, from string, ids []string, deps *Deps, opts segmentadmin.ReaderOptions,
) (*inputSource, func(), error) {
	closer := func() {}

	if from != "" && len(ids) > 0 {
		return nil, closer, fmt.Errorf("%w: give the ids as arguments or with --from, not both", helper.ErrUsage)
	}

	switch {
	case from == "-":
		return newReader(segmentadmin.WithContext(ctx, deps.Stdin), opts, closer)
	case from != "":
		file, err := deps.Open(from)
		if err != nil {
			return nil, closer, fmt.Errorf("open the input: %w", err)
		}

		//nolint:errcheck // best-effort close during teardown or error rollback
		return newReader(segmentadmin.WithContext(ctx, file), opts, func() { _ = file.Close() })
	case len(ids) > 0:
		return &inputSource{Source: segmentadmin.NewSliceSource(ids)}, closer, nil
	}

	return nil, closer, fmt.Errorf("%w: %w", helper.ErrUsage, ErrNoInput)
}

func newReader(
	src io.Reader, opts segmentadmin.ReaderOptions, closer func(),
) (*inputSource, func(), error) {
	reader, err := segmentadmin.NewReader(src, opts)
	if err != nil {
		closer()

		return nil, func() {}, fmt.Errorf("input: %w", wrapErr(err))
	}

	return &inputSource{Source: reader}, closer, nil
}

// wrapErr gives an invalid input the exit code of invalid input, and a failure of the store the one of a transport.
func wrapErr(err error) error {
	var code int

	switch {
	case err == nil:
		return nil
	case errors.Is(err, segments.ErrMetaKeyType):
		return err // a key that holds the wrong type is not cured by a repeat, and a real store wraps ErrStore too: exit 1
	case errors.Is(err, segmentadmin.ErrEmptyInput), errors.Is(err, segmentadmin.ErrKeysLayout),
		errors.Is(err, segmentadmin.ErrBadOptions), errors.Is(err, segmentadmin.ErrKeyOverlap),
		errors.Is(err, segmentadmin.ErrObjectURL), errors.Is(err, segmentadmin.ErrTooManyObjects),
		errors.Is(err, ErrSourceConnection), errors.Is(err, ErrNoSegmentsFile),
		errors.Is(err, segments.ErrBadDefinition), errors.Is(err, segments.ErrUnknownSegment),
		errors.Is(err, dynamoproto.ErrSetTooLarge) && !errors.Is(err, segments.ErrPartial):
		code = helper.ExitInvalid // a set refused before any write; one that fit in part is a partial result below
	case errors.Is(err, segmentadmin.ErrImportRunning), errors.Is(err, segmentadmin.ErrLockLost),
		errors.Is(err, segmentadmin.ErrTempGone), errors.Is(err, segmentadmin.ErrIncomplete),
		errors.Is(err, segmentadmin.ErrSourceChanged), errors.Is(err, segmentadmin.ErrObjectChanged),
		errors.Is(err, segments.ErrWriterRunning), errors.Is(err, segments.ErrLockLost):
		code = helper.ExitConflict
	case errors.Is(err, segmentadmin.ErrSwapUnknown):
		code = helper.ExitUnknown
	case errors.Is(err, segmentadmin.ErrReadOnly) && !changed(err) && !hasHint(err):
		return &helper.ExitError{Err: &readOnlyError{err: err}, Code: helper.ExitTransport}
	case errors.Is(err, segmentadmin.ErrStore), errors.Is(err, segments.ErrNotAnnounced),
		errors.Is(err, segments.ErrMetaNotWritten), errors.Is(err, segments.ErrMetaUnreadable),
		errors.Is(err, segments.ErrNotMarked),
		errors.Is(err, segments.ErrPartial):
		code = helper.ExitTransport
	default:
		return err
	}

	return &helper.ExitError{Err: err, Code: code}
}

func (*readOnlyError) Error() string {
	return "the store is read-only (a replica): point the segment at the writable endpoint; " +
		"on a global datastore that is the primary region's endpoint"
}

func (e *readOnlyError) Unwrap() error { return e.err }

// changed tells that a failure may come after a write: the members may be changed, so the operator's hints stay.
func changed(err error) bool {
	return errors.Is(err, segments.ErrPartial) || errors.Is(err, segmentadmin.ErrSwapped) ||
		errors.Is(err, segmentadmin.ErrSwapUnknown) || errors.Is(err, segmentadmin.ErrNotBumped)
}

// report prints the counts of a swap import.
func (s *session) report(ctx context.Context, name string, rep *segmentadmin.Report) error {
	var lines strings.Builder

	fmt.Fprintf(&lines, "segment: %s\noperation: import\nread: %d\naccepted: %d\n", name, rep.Read, rep.Accepted)

	switch {
	case rep.DryRun:
		_, _ = lines.WriteString("dry run: nothing written\n")
	default:
		fmt.Fprintf(&lines, "added: %d\n", rep.Added)

		if rep.DuplicatesUnknown {
			_, _ = lines.WriteString("duplicates: unknown (a batch was sent again after a lost reply)\n")
		} else {
			fmt.Fprintf(&lines, "duplicates: %d\n", rep.Duplicates)
		}

		fmt.Fprintf(&lines, "swapped: %t\n", rep.Swapped)
	}

	_, _ = lines.WriteString(rejectedLines(&rep.Rejected))

	if rep.Version != "" {
		fmt.Fprintf(&lines, "version: %s\n", rep.Version)
	}

	if rep.FellBackToDel {
		_, _ = lines.WriteString("note: the server has no UNLINK, DEL was used\n")
	}

	if rep.FallbackLarge {
		_, _ = lines.WriteString(
			"warning: DEL removed a large set and may have blocked the server; upgrade to a server with UNLINK\n",
		)
	}

	if rep.CleanupFailed {
		_, _ = lines.WriteString("note: the temporary key was not removed, it expires\n")
	}

	if rep.LockLeft {
		_, _ = lines.WriteString("note: the lock was not released, it expires")

		if errors.Is(rep.LockLeftErr, segments.ErrNoPermission) {
			_, _ = lines.WriteString(
				" (the ACL user lacks a command of the unlock script: " + rep.LockLeftErr.Error() + ")",
			)
		}

		_, _ = lines.WriteString("\n")
	}

	return s.write(ctx, "import", lines.String(), rep.Read, rep.Accepted, rep.Added)
}

// reportWrite prints the counts of a change through the writer: an import with --diff (verb import), an add or a
// remove.
func (s *session) reportWrite(ctx context.Context, name, verb string, rep *segments.Report) error {
	var lines strings.Builder

	fmt.Fprintf(&lines, "segment: %s\noperation: %s\nread: %d\naccepted: %d\n", name, verb, rep.Read, rep.Accepted)

	switch verb {
	case verbAdd:
		fmt.Fprintf(&lines, "added: %d\nunchanged: %d\n", rep.Added, rep.Unchanged)
	case verbRemove:
		fmt.Fprintf(&lines, "removed: %d\nunchanged: %d\n", rep.Removed, rep.Unchanged)
	default:
		fmt.Fprintf(&lines, "added: %d\nremoved: %d\nunchanged: %d\nduplicates: %d\n", rep.Added, rep.Removed,
			rep.Unchanged, rep.Duplicates)

		if !rep.DryRun {
			fmt.Fprintf(&lines, "swapped: %t\n", rep.Swapped)
		}
	}

	if rep.DryRun {
		_, _ = lines.WriteString("dry run: nothing written\n")
	}

	_, _ = lines.WriteString(rejectedLines((*segmentadmin.Rejections)(&rep.Rejected)))

	if rep.Announced != "" {
		fmt.Fprintf(&lines, "version: %s\n", rep.Announced)
	}

	return s.write(ctx, verb, lines.String(), rep.Read, rep.Accepted, rep.Added)
}

// rejectedLines is one line for each reason of rejection that happened, never an id.
func rejectedLines(rej *segmentadmin.Rejections) string {
	var lines strings.Builder

	for _, one := range []struct {
		reason segmentadmin.Reason
		count  int64
	}{
		{segmentadmin.ReasonEmpty, rej.Empty}, {segmentadmin.ReasonTooLong, rej.TooLong},
		{segmentadmin.ReasonInvalid, rej.Invalid}, {segmentadmin.ReasonColumn, rej.Column},
	} {
		if one.count > 0 {
			fmt.Fprintf(&lines, "rejected %s: %d\n", one.reason, one.count)
		}
	}

	return lines.String()
}

func (s *session) write(ctx context.Context, verb, text string, read, accepted, added int64) error {
	_, err := io.WriteString(s.out, text)

	s.log.LogAttrs(ctx, slog.LevelDebug, "done", slog.String("operation", verb), slog.Int64("read", read),
		slog.Int64("accepted", accepted), slog.Int64("added", added))

	if err != nil {
		return fmt.Errorf("write the result: %w", err)
	}

	return nil
}

// writer is the writer of the segments of the connection, with the settings of the relay for the segment.
func (s *session) writer(batch int) (*segments.Writer, error) {
	opts := []segments.Option{
		segments.WithKeyPrefix(s.res.prefix), segments.WithNormalize(segments.Normalization(s.target.Normalize)),
		segments.WithMaxIDBytes(s.target.MaxIDBytes),
	}
	if batch != 0 { // zero is the default; a negative size is refused by the writer
		opts = append(opts, segments.WithBatchSize(batch))
	}

	if s.concurrency != 0 {
		opts = append(opts, segments.WithConcurrency(s.concurrency)) // a bad number is refused by the writer
	}

	if s.lockTTL != 0 {
		opts = append(opts, segments.WithLockTTL(s.lockTTL)) // a ttl that is too small is refused by the writer
	}

	writer, err := segments.NewFromDocument(s.seg, s.res.doc, s.res.connName, opts...)
	if err != nil {
		return nil, fmt.Errorf("writer: %w", err)
	}

	return writer, nil
}

// Run parses args against the segment command tree and runs the selected subcommand. It is for tests and embedders;
// the semaphore-cli binary mounts [Cmd] in its own tree.
func Run(ctx context.Context, args []string, streams *helper.Streams, deps *Deps) error {
	var runner struct {
		Cmd

		Help helper.HelpFlag `help:"Show context-sensitive help." name:"help" short:"h"`
	}

	parser, err := kong.New(&runner,
		kong.Name("segment"),
		kong.NoDefaultHelp(),
		kong.KindMapper(reflect.String, kong.MapperFunc(helper.DecodeString)),
		kong.Writers(streams.Stdout, streams.Stderr),
		kong.ConfigureHelp(kong.HelpOptions{WrapUpperBound: helper.HelpWidth}),
		HelpVars(),
	)
	if err != nil {
		return fmt.Errorf("build segment parser: %w", err)
	}

	kctx, exited, err := helper.Parse(parser, args)
	if err != nil {
		return fmt.Errorf("%w: %w", helper.ErrUsage, err)
	}

	if exited {
		return nil
	}

	kctx.BindTo(ctx, (*context.Context)(nil))

	err = kctx.Run(&runner.Cmd, streams, deps)
	if err != nil {
		return fmt.Errorf("segment: %w", err)
	}

	return nil
}

// hasHint tells whether the error carries a hint.
func hasHint(err error) bool {
	_, ok := errors.AsType[*hinted](err)

	return ok
}
