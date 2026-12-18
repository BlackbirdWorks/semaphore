// Package segmentpending is the pending-mark protocol of the segment writer, for the relay's own tools: a change of the
// members that is made outside the writer (the swap import of the segment CLI) sets a mark before it writes, and
// records the change once it is made. An SDK user does not need it: [segments.Writer.Set] and the others do the same
// under their own lock. The code is in the writer (see package segbridge): this package only calls it.
package segmentpending

import (
	"context"

	"github.com/blackbirdworks/semaphore/internal/segbridge"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

// Mark is the pending mark that [MarkPending] set.
type Mark = segbridge.Mark

// ErrNoPendingMark is returned by [Record] and [Unmark] for the zero [Mark].
var ErrNoPendingMark = segbridge.ErrNoPendingMark

type access = segbridge.Access[segments.Report, segments.CallOption]

func use(w *segments.Writer, fn func(a access)) {
	w.Bridge(segbridge.Func[segments.Report, segments.CallOption](fn))
}

// MarkPending sets a pending mark of its own on a segment whose members are about to be changed outside the writer,
// under the lock that token holds. It returns [segments.ErrUnknownSegment] for a name that is not defined,
// [segments.ErrBadOptions] for an empty token, and for a mark that cannot be set an error that wraps
// [segments.ErrNotMarked] (it also wraps [segments.ErrLockLost] when the lock is not the token's). Nothing is written
// then.
func MarkPending(ctx context.Context, w *segments.Writer, name, token string) (Mark, error) {
	var (
		mark Mark
		err  error
	)

	use(w, func(a access) { mark, err = a.MarkPending(ctx, name, token) })

	if err != nil {
		return mark, callError{err}
	}

	return mark, nil
}

// RecordOption changes one call of [Record].
type RecordOption func(*bool)

// WithKeyWritten tells [Record] that the change itself wrote the version key (the atomic swap of the CLI import does),
// so that Record does not write it a second time: one change, one signal.
func WithKeyWritten() RecordOption { return func(keyWritten *bool) { *keyWritten = true } }

// Record writes the metadata of a segment whose members were changed outside the writer: the version counts up, the
// member count is the true one and the mark is cleared. See [segments.Writer.Bump] for the lock rules. It returns
// [ErrNoPendingMark] for the zero mark. The record may find the mark of another writer in place of its own and end it
// (see [RecordAdopted]): the members that the record covers may then include that writer's change, so a caller that
// stamps a source fingerprint on the record must not.
func Record(
	ctx context.Context, w *segments.Writer, name string, mark Mark, opts ...RecordOption,
) (*segments.Report, error) {
	rep, _, err := RecordAdopted(ctx, w, name, mark, opts...)

	return rep, err
}

// RecordAdopted is [Record] that also tells whether the record adopted the mark of another writer.
func RecordAdopted(
	ctx context.Context, w *segments.Writer, name string, mark Mark, opts ...RecordOption,
) (*segments.Report, bool, error) {
	var (
		keyWritten bool
		rep        *segments.Report
		adopted    bool
		err        error
	)

	for _, opt := range opts {
		if opt != nil {
			opt(&keyWritten)
		}
	}

	use(w, func(a access) { rep, adopted, err = a.Record(ctx, name, mark, keyWritten) })

	if err != nil {
		return rep, adopted, callError{err}
	}

	return rep, adopted, nil
}

// Unmark removes the mark of a change that provably did not happen, by comparison of the id: a mark of another writer
// stays.
func Unmark(ctx context.Context, w *segments.Writer, name string, mark Mark) error {
	var err error

	use(w, func(a access) { err = a.Unmark(ctx, name, mark) })

	if err != nil {
		return callError{err}
	}

	return nil
}

// BeforeWrite is the call option of a step that [segments.Writer.Set] and [segments.Writer.SetFrom] run once, under the
// lock, after the whole input was read and accepted and before the first write of the call. A dry run runs none, and
// neither does a call whose input equals the members. The step is how a caller keeps a record of its own (the
// fingerprint of the source) from outliving a change that is about to be made: an error of the step ends the call with
// nothing written. Add, Remove and their From forms ignore it.
func BeforeWrite(w *segments.Writer, step func(ctx context.Context) error) segments.CallOption {
	var opt segments.CallOption

	use(w, func(a access) { opt = a.BeforeWrite(step) })

	return opt
}

// callError is the error of a call of the writer. Its text is the text of the writer error, which the command line
// prints and its output fixtures pin, so it is not prefixed; the writer error stays reachable for [errors.Is] and
// [errors.As].
type callError struct{ err error }

func (e callError) Error() string { return e.err.Error() }

func (e callError) Unwrap() error { return e.err }
