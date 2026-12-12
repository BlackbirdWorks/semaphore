// Package segbridge is the narrow door through which the relay's own tools (the segment CLI, its end-to-end tests and
// the contract suites) reach the parts of the segment writer that an SDK user never needs: the pending mark of a
// change that is made outside the writer, and the step that runs before a write.
//
// The writer offers [Access] to an [Op] through one method, and only a package of this module can build an Op (the
// types of the signature are internal), so the public surface of the SDK stays the one of a plain user. There is one
// implementation: the one in the writer. Use the package segmentpending, which wraps this door with plain functions.
package segbridge

import (
	"context"
	"errors"
)

// ErrNoPendingMark is returned for the zero [Mark]: the mark must be the one that MarkPending returned.
var ErrNoPendingMark = errors.New("segments: no pending mark: pass the mark that MarkPending returned")

// Mark is the pending mark that MarkPending set: the id of one change that is not yet announced. The zero value is no
// mark and is refused by Record and Unmark. Only the call that holds it ends it.
type Mark struct {
	// ID is the id of the mark in the store.
	ID string
	// Replaced tells that the mark replaced another one that was not announced.
	Replaced bool
}

// Access is what the writer offers: R is its Report, O its CallOption.
type Access[R, O any] interface {
	// MarkPending sets a pending mark on a segment whose members are about to be changed by code that does not go
	// through the writer, under the lock that token holds (the store checks it). It takes no lock.
	MarkPending(ctx context.Context, name, token string) (Mark, error)
	// Record writes the metadata of a segment whose members were changed outside the writer, announces it and clears
	// the mark. keyWritten tells that the change wrote the version key itself. adopted tells that the record found the
	// mark of another writer in place of its own and ended it.
	Record(ctx context.Context, name string, mark Mark, keyWritten bool) (rep *R, adopted bool, err error)
	// Unmark removes the mark of a change that provably did not happen.
	Unmark(ctx context.Context, name string, mark Mark) error
	// BeforeWrite is the call option of a step that Set and SetFrom run once, under the lock, after the whole input was
	// read and before the first write: an error of the step ends the call with nothing written.
	BeforeWrite(step func(ctx context.Context) error) O
}

// Op is a use of [Access]. Only this module can implement it.
type Op[R, O any] interface {
	// Run is called with the access of the writer.
	Run(access Access[R, O])
}

// Func makes an [Op] of a function.
type Func[R, O any] func(access Access[R, O])

// Run calls the function.
func (f Func[R, O]) Run(access Access[R, O]) { f(access) }
