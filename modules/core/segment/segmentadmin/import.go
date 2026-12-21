package segmentadmin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/internal/segseam"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// The bounds of an import.
const (
	// DefaultBatchSize is the members of one SADD when ImportOptions.BatchSize is zero.
	DefaultBatchSize = 1000
	// MaxBatchSize is the most members of one SADD: a batch is one command that the server runs alone.
	MaxBatchSize = 100_000
	// DefaultLockTTL is the life of the import lock when ImportOptions.LockTTL is zero: one minute, as the lock of the
	// SDK writer. Every batch (and every long wait for the input) renews it, so it only bounds how long a run that died
	// holds the segment.
	DefaultLockTTL = time.Minute
	// DefaultTempTTL is the life of the temporary key when ImportOptions.TempTTL is zero.
	DefaultTempTTL = time.Hour
	// cleanupTimeout bounds the removal of the temporary key and the release of the lock after a failure.
	cleanupTimeout = 10 * time.Second
	// minTempTTL is the shortest ttl of the temporary key: PEXPIRE with 0 deletes the key.
	minTempTTL = time.Second
	// tries is how many times a step whose reply may be lost is sent.
	tries = 3
	// retryDelay is the pause before the second try; each next one doubles it.
	retryDelay = 100 * time.Millisecond
	// DelWarnMembers is the size of a replaced set above which a DEL (the fallback of a server without UNLINK) may
	// block the server for a noticeable time, and the report says so.
	DelWarnMembers = 100_000
	tokenBytes     = 16
	// versionSuffixBytes is the random bytes of a version value (16 hex characters).
	versionSuffixBytes = 8
)

// Target is a segment as its definition and the bootstrap file say it: the operator does not retype any of it.
type Target struct {
	// Name is the name of the segment (for messages).
	Name string
	// Key is the key of the set, or the prefix of the member keys.
	Key string
	// Layout is segment.LayoutSet (or empty) or segment.LayoutKeys.
	Layout segment.Layout
	// MetaKey is the key of the metadata hash of the segment (see [redisproto.MetaKey]). The fingerprint of a source
	// counts only for the version that the hash had when it was recorded (see [FingerprintStamp]); empty means that the
	// segment has no metadata (the version is then zero for ever).
	MetaKey string
	// VersionKey is the key that the relay polls for a change, empty for none.
	VersionKey string
	// Normalize is the normalization of the ids that the relay applies before a lookup.
	Normalize resolver.Normalization
	// MaxIDBytes is the longest id that the relay looks up; a longer one is rejected. Zero means no bound.
	MaxIDBytes int
}

// ImportOptions set how an import runs.
type ImportOptions struct {
	// AfterLock runs once, when the run holds the lock and before it reads the input or writes a member. A
	// caller that records a change of its own (a pending mark) sets it here, so that no other writer, which the same
	// lock keeps out, can end the record before the swap has happened. An error ends the run with nothing changed and
	// is returned as it is. A dry run takes no lock and runs none. Nil runs nothing.
	AfterLock func(ctx context.Context, token string) error
	// Token identifies the run in the lock and in the name of its temporary key. Empty means a random token.
	Token string
	// Fingerprint identifies the input (see [ObjectSource.Fingerprint]). The swap records it in the key
	// [RunKeys.Source] in the same step, so the record is there exactly when the set is live. Empty means an input
	// without one (a file, standard input): the swap removes the record of an older input.
	Fingerprint string
	// BatchSize is the members of one batch. Zero means [DefaultBatchSize].
	BatchSize int
	// TempTTL is the life of the temporary key, refreshed by every batch. Zero means [DefaultTempTTL]; the least is
	// one second. It does not set the life of the lock: see LockTTL.
	TempTTL time.Duration
	// LockTTL is the life of the lock, renewed every third of it by a [Keeper] while the run reads and writes, and
	// extended by every batch. A run that dies holds the segment this long. Zero means [DefaultLockTTL]; the least is
	// one second.
	LockTTL time.Duration
	// AllowEmpty lets an input without a valid id empty the segment.
	AllowEmpty bool
	// Held says that the caller already holds the lock with Token and has read what its list is based on (the swap of
	// the SDK writer): the run does not take the lock but renews it by token, strictly, and a lock that is not the
	// token's, or has ended, is [ErrLockLost] with nothing written. False takes the lock at the start of the run, which
	// is safe only for a caller that has read nothing yet (the CLI import).
	Held bool
	// DryRun reads and validates the input and writes nothing.
	DryRun bool
}

// Report is what an import did. It holds counts only, never an id.
type Report struct {
	// LockLeftErr is why the lock could not be released (nil unless LockLeft). An error that matches [ErrNoPermission]
	// means that the ACL user lacks the command of the unlock script: until the lock expires, the next import of the
	// segment fails with [ErrImportRunning].
	LockLeftErr error
	// Version is the value written to the version key, empty when none was.
	Version string
	// Rejected counts the lines that are not an id, by reason.
	Rejected Rejections
	// Removed is the ids that a remove took out of the segment.
	Removed int64
	// Renewed is the renewals that the keeper of the lock made (zero for a dry run and for a caller that holds the lock).
	Renewed int64
	// Accepted is the lines that are an id.
	Accepted int64
	// Batches is the staging commands that ran (zero for a dry run).
	Batches int64
	// Added is the distinct ids written (zero for a dry run).
	Added int64
	// Read is the lines read.
	Read int64
	// Duplicates is the accepted ids that were already in the input (zero for a dry run, and not exact when
	// DuplicatesUnknown).
	Duplicates int64
	// Applied is the ids that an add or a remove sent to the store, whatever they changed.
	Applied int64
	// Swapped tells that the new set is live.
	Swapped bool
	// FallbackLarge tells that DEL (no UNLINK on the server) removed a set above [DelWarnMembers]: it may have blocked.
	FallbackLarge bool
	// CleanupFailed tells that the temporary key could not be removed after a failure: it expires. A run that sent no
	// batch made no key, so it never sets this.
	CleanupFailed bool
	// LockLeft tells that the lock could not be released after the run: it expires by its ttl.
	LockLeft bool
	// DuplicatesUnknown tells that a batch was sent again after a lost reply, so that the count of new members, and
	// the duplicates that follow from it, are not exact.
	DuplicatesUnknown bool
	// FellBackToDel tells that the server has no UNLINK and DEL removed the old set.
	FellBackToDel bool
	// DryRun tells that nothing was written.
	DryRun bool
}

// importRun is the state of one import.
type importRun struct {
	store  Store
	target *Target
	rep    *Report
	keys   RunKeys
	token  string
	batch  []string
	opts   ImportOptions
	locked bool
	staged bool
	// lockUncertain is set when a try of the lock got no clear answer: a later refusal does not prove it was not taken
	lockUncertain bool
	// stageSent is set before the first batch goes out: from then on a temporary key may exist, whatever the reply.
	stageSent bool
}

func (opts *ImportOptions) fill() error {
	if opts.BatchSize == 0 {
		opts.BatchSize = DefaultBatchSize
	}

	if opts.BatchSize < 0 || opts.BatchSize > MaxBatchSize {
		return fmt.Errorf("%w: batch size must be 1 to %d", ErrBadOptions, MaxBatchSize)
	}

	if opts.TempTTL == 0 {
		opts.TempTTL = DefaultTempTTL
	}

	if opts.TempTTL < minTempTTL {
		return fmt.Errorf("%w: the ttl of the temporary key must be %s or more", ErrBadOptions, minTempTTL)
	}

	if opts.LockTTL == 0 {
		opts.LockTTL = DefaultLockTTL
	}

	if opts.LockTTL < minTempTTL {
		return fmt.Errorf("%w: the ttl of the lock must be %s or more", ErrBadOptions, minTempTTL)
	}

	return nil
}

// Import loads the ids of src into the set of the segment and swaps it in. It is safe by construction:
//
//   - One import of a segment runs at a time: a lock key takes the token of the run (SET NX PX). A second run fails at
//     once with [ErrImportRunning]. The lock and the temporary key are refreshed by every batch, in a script that
//     checks the token, and removed at the end only if the token is still the run's.
//   - The temporary key has the token in its name, so nothing else can share or recreate it. The key records its name
//     in a last key, so that the next run removes exactly the key of a dead run, without a scan.
//   - The swap is one script on the server: it moves the live key only if the lock holds the token, the temporary
//     key exists and holds exactly the number of members that the run wrote. Otherwise nothing changes.
//
// The order is: fill, swap, bump the version key, remove the old set without blocking.
func Import(ctx context.Context, store Store, target *Target, src Source, opts *ImportOptions) (*Report, error) {
	own := ImportOptions{
		AfterLock:   nil,
		Token:       "",
		Fingerprint: "",
		BatchSize:   0,
		TempTTL:     0,
		LockTTL:     0,
		AllowEmpty:  false,
		Held:        false,
		DryRun:      false,
	}
	if opts != nil {
		own = *opts // the run fills its own copy: the caller's options stay as they were
	}

	err := own.fill()
	if err != nil {
		return nil, err
	}

	if target.Layout == segment.LayoutKeys {
		return nil, ErrKeysLayout
	}

	run := &importRun{
		store: store, target: target, opts: own, rep: &Report{DryRun: own.DryRun}, token: own.Token,
	}

	if run.token == "" {
		run.token, err = newToken()
		if err != nil {
			return nil, err
		}
	}

	run.keys, err = ImportKeys(target.Key, run.token)
	if err != nil {
		return nil, err
	}

	if !own.DryRun {
		err = run.claim(ctx)
		if err != nil {
			return run.rep, err
		}
	}

	err = run.read(ctx, src)
	if err == nil {
		err = run.finish(ctx)
	}

	run.release(ctx, err)

	return run.rep, err
}

func newToken() (string, error) { return randomHex(tokenBytes) }

// randomHex is n random bytes as hex.
func randomHex(n int) (string, error) {
	raw := make([]byte, n)

	_, err := rand.Read(raw)
	if err != nil {
		return "", fmt.Errorf("make a random value: %w", err)
	}

	return hex.EncodeToString(raw), nil
}

// claim takes the lock and removes the temporary key that the previous holder named, if it left one.
func (run *importRun) claim(ctx context.Context) error {
	held, err := run.lock(ctx)
	if (errors.Is(err, ErrReadOnly) || errors.Is(err, ErrNoPermission)) && !run.lockUncertain {
		// the server refused the script at the first try: no lock was taken, nothing to release
		return fmt.Errorf("take the lock: %w", err)
	}

	if err != nil {
		run.locked = true // it may have been taken: release it by token
		run.release(ctx, err)

		return fmt.Errorf("take the lock: %w", err)
	}

	if !held && run.opts.Held {
		return ErrLockLost // the lock of the caller ended or was taken over: nothing is staged
	}

	if !held {
		return ErrImportRunning
	}

	run.locked = true

	return run.record(ctx)
}

// record names the temporary key of this run in the last key, removing the one that a dead run left, then runs the
// hook of the caller. It runs with the lock held.
func (run *importRun) record(ctx context.Context) error {
	prev, found, err := run.store.Value(ctx, run.keys.Last)
	if err != nil {
		return run.fail(ctx, fmt.Errorf("read the last temporary key: %w", err))
	}

	stale := ""
	if found && run.keys.Owns(prev) && prev != run.keys.Tmp {
		stale = prev
	}

	// the removal and the record are one script that checks that the lock is still the run's
	owned, err := run.store.Claim(ctx, run.keys.Lock, run.keys.Last, stale, run.keys.Tmp, run.token)
	if err != nil {
		return run.fail(ctx, fmt.Errorf("record the temporary key: %w", err))
	}

	if !owned {
		return run.fail(ctx, ErrLockLost)
	}

	if run.opts.AfterLock != nil {
		err = run.opts.AfterLock(ctx, run.token)
		if err != nil {
			return run.fail(ctx, err)
		}
	}

	return nil
}

// lock takes the lock, or for a caller that holds it ([ImportOptions.Held]) renews it by token without taking it. The
// call is idempotent by the token, so it is sent again when its reply is lost.
func (run *importRun) lock(ctx context.Context) (bool, error) {
	var (
		held bool
		err  error
	)

	for try := range tries {
		if run.opts.Held {
			held, err = run.store.Renew(ctx, run.keys.Lock, run.token, run.opts.LockTTL)
		} else {
			held, err = run.store.Lock(ctx, run.keys.Lock, run.token, run.opts.LockTTL)
		}

		if err != nil && !errors.Is(err, ErrReadOnly) && !errors.Is(err, ErrNoPermission) {
			run.lockUncertain = true // the lock may have been taken by this try, whatever the reply
		}

		if err == nil || ctx.Err() != nil || try == tries-1 ||
			errors.Is(err, ErrReadOnly) || errors.Is(err, ErrNoPermission) {
			break // a read-only endpoint does not become writable in a moment: sending it again changes nothing
		}

		if segseam.Wait(ctx, retryPause(try)) != nil {
			break
		}
	}

	if err != nil {
		return held, fmt.Errorf("lock: %w", err)
	}

	return held, nil
}

func (run *importRun) fail(ctx context.Context, err error) error {
	run.release(ctx, err)

	return err
}

// release removes the temporary key after a failure (its name is the run's own, so it is never another run's key) and
// the lock if the token is still the run's, on a context of its own: the one of the run may be the failure.
func (run *importRun) release(ctx context.Context, failure error) {
	if !run.locked {
		return
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	if failure != nil && !errors.Is(failure, ErrSwapped) {
		_, _, err := run.store.Unlink(cctx, run.keys.Tmp)
		run.rep.CleanupFailed = err != nil && run.stageSent // the ttl removes the key
	}

	run.locked = false

	if run.opts.Held {
		return // the caller owns the lock: it records the change under it and releases it
	}

	err := run.store.Unlock(cctx, run.keys.Lock, run.keys.Last, run.keys.Committed, run.token)
	run.rep.LockLeft = err != nil // the ttl removes the lock
	run.rep.LockLeftErr = err
}

// fill reads the input and writes its ids to the temporary key in batches.
func (run *importRun) fill(ctx context.Context, src Source) error {
	for {
		err := ctx.Err()
		if err != nil {
			return fmt.Errorf("import stopped: %w", err)
		}

		rec, err := src.Next()
		if errors.Is(err, io.EOF) {
			return run.flush(ctx)
		}

		if err != nil {
			return fmt.Errorf("read the input: %w", err)
		}

		run.rep.Read++

		id, reason := run.accept(&rec)
		if reason != "" {
			run.rep.Rejected.Add(reason)

			continue
		}

		run.rep.Accepted++
		run.batch = append(run.batch, id)

		if len(run.batch) >= run.opts.BatchSize {
			err = run.flush(ctx)
			if err != nil {
				return err
			}
		}
	}
}

// accept normalises a record as the relay does before a lookup. An id with a control character (a line break, for one)
// is rejected, whether it came from a file or from the command line.
func (run *importRun) accept(rec *Record) (string, Reason) {
	if rec.Reason != "" {
		return "", rec.Reason
	}

	id, ok, tooLong := resolver.KeyWithin(run.target.Normalize, rec.ID, run.target.MaxIDBytes)
	if !ok {
		return "", ReasonInvalid
	}

	switch {
	case tooLong:
		return "", ReasonTooLong
	case id == "":
		return "", ReasonEmpty
	case strings.ContainsFunc(id, unicode.IsControl):
		return "", ReasonInvalid
	}

	return id, ""
}

// read reads the input into the temporary key while a keeper renews the lock, whatever blocks (a slow input). A lock
// that the keeper finds lost cancels the read and the run ends with [ErrLockLost]; nothing is swapped. The keeper
// stops before the swap and before the release. A dry run holds no lock, and a caller that holds it
// ([ImportOptions.Held]) keeps it itself.
func (run *importRun) read(ctx context.Context, src Source) error {
	if run.opts.DryRun || run.opts.Held {
		return run.fill(ctx, src)
	}

	keeper, kctx := StartKeeper(ctx, &KeeperConfig{
		LockTTL: run.opts.LockTTL,
		Renew: func(rctx context.Context) (bool, error) {
			return run.store.Renew(rctx, run.keys.Lock, run.token, run.opts.LockTTL)
		},
	})

	defer keeper.Stop() // also when the source panics and the caller recovers: the lock is not kept for ever

	err := run.fill(kctx, src)

	keeper.Stop() // before the counts are read, and before the swap

	run.rep.Renewed = keeper.Renewals()

	if keeper.Lost() {
		return ErrLockLost
	}

	return err
}

func (run *importRun) flush(ctx context.Context) error {
	if len(run.batch) == 0 || run.opts.DryRun {
		run.batch = run.batch[:0]

		return nil
	}

	added, result, err := run.stage(ctx)
	if err != nil {
		return fmt.Errorf("write a batch: %w", err)
	}

	switch result {
	case Staged:
	case StageLockLost:
		return ErrLockLost
	case StageTempGone:
		return ErrTempGone
	}

	run.staged = true
	run.rep.Batches++
	run.rep.Added += added
	run.batch = run.batch[:0]

	return nil
}

// stage sends the batch. A batch is a set insertion, so it can be sent again when its reply is lost: the members that
// the first send added are not counted again (Added may be low), and the swap asks for at least that many.
func (run *importRun) stage(ctx context.Context) (int64, StageResult, error) {
	var (
		added  int64
		result StageResult
		err    error
	)

	run.stageSent = true

	for try := range tries {
		added, result, err = run.store.StageAdd(ctx, &Stage{
			Lock: run.keys.Lock, Tmp: run.keys.Tmp, Token: run.token, Members: run.batch,
			TTL: run.opts.TempTTL, LockTTL: run.opts.LockTTL, First: !run.staged,
		})
		if err == nil || ctx.Err() != nil || try == tries-1 {
			break
		}

		run.rep.DuplicatesUnknown = true

		if segseam.Wait(ctx, retryPause(try)) != nil {
			break
		}
	}

	if err != nil {
		return added, result, fmt.Errorf("stage: %w", err)
	}

	return added, result, nil
}

// finish swaps the new set in, bumps the version and removes the old set.
func (run *importRun) finish(ctx context.Context) error {
	if run.rep.Accepted == 0 && !run.opts.AllowEmpty {
		return ErrEmptyInput
	}

	if run.opts.DryRun {
		return nil
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("import stopped: %w", err)
	}

	run.rep.Duplicates = run.rep.Accepted - run.rep.Added

	result, fell, err := run.commit(ctx)
	if err != nil {
		return err
	}

	switch result {
	case Committed, AlreadyCommitted:
	case LockLost:
		return ErrLockLost
	case TempGone:
		return ErrTempGone
	case CountMismatch:
		return ErrIncomplete
	}

	run.rep.Swapped = true
	run.rep.FellBackToDel = fell

	// the swap is applied: the bump and the removal run on a context of their own, whatever became of the run's
	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	err = run.bump(bctx)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSwapped, err)
	}

	return run.removeOld(bctx)
}

// commit sends the swap. The swap is idempotent by the token of the run, so when the reply is lost it is sent again
// (on a context of its own: the run may have been stopped after the first send) until an answer comes. No answer
// leaves the state unknown, and the error says so.
func (run *importRun) commit(ctx context.Context) (CommitResult, bool, error) {
	commit := &Commit{
		Lock: run.keys.Lock, Tmp: run.keys.Tmp, Live: run.target.Key, Old: run.keys.Old,
		Committed: run.keys.Committed, Source: run.keys.Source, Fingerprint: run.opts.Fingerprint,
		Token: run.token, Want: run.rep.Added, OldTTL: run.opts.TempTTL, Empty: run.rep.Accepted == 0,
	}

	var err error

	for try := range tries {
		attempt, cancel := ctx, context.CancelFunc(func() {})
		if try > 0 {
			attempt, cancel = context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		}

		result, fell, sendErr := run.store.Commit(attempt, commit)

		cancel()

		if sendErr == nil {
			return result, fell, nil
		}

		err = sendErr

		if errors.Is(err, ErrNoPermission) {
			// the ACL refuses a command of the script: sending it again is refused the same way, and the script may have
			// run up to that command (the swap is not rolled back), so a repeat would answer "the temporary key is gone"
			// and hide the refusal
			break
		}

		if try < tries-1 {
			_ = segseam.Wait(context.WithoutCancel(ctx), retryPause(try))
		}
	}

	return LockLost, false, fmt.Errorf("%w: %w", ErrSwapUnknown, err)
}

// removeOld removes the replaced set without blocking, and tells when the fallback to DEL could have blocked.
func (run *importRun) removeOld(ctx context.Context) error {
	if run.rep.Accepted == 0 {
		return nil // the explicit empty import: there is no old set to move
	}

	size, err := run.store.SCard(ctx, run.keys.Old)
	if err != nil {
		return fmt.Errorf("%w: read the old set (it expires): %w", ErrSwapped, err)
	}

	_, fell, err := run.store.Unlink(ctx, run.keys.Old)
	if err != nil {
		return fmt.Errorf("%w: remove the old set (it expires): %w", ErrSwapped, err)
	}

	run.rep.FellBackToDel = run.rep.FellBackToDel || fell
	run.rep.FallbackLarge = fell && size > DelWarnMembers

	return nil
}

// bump changes the version key, after the swap, so that a relay that sees the new version finds the new set.
func (run *importRun) bump(ctx context.Context) error {
	return BumpWithRetry(ctx, run.store, run.target, run.rep)
}

// Bump writes a new version to the version key of the target, when it has one, and records it in rep. The value is
// the time, a dot and 16 random hex characters, so that two bumps never write the same value (a frozen or coarse
// clock, two hosts at the same instant): a relay that compares the token always sees a change.
func Bump(ctx context.Context, store Store, target *Target, rep *Report) error {
	if target.VersionKey == "" {
		return nil
	}

	// the time is for people (stat); the random part makes every bump a different value, whatever the clock says
	suffix, err := randomHex(versionSuffixBytes)
	if err != nil {
		return err
	}

	version := clock.Now().UTC().Format(time.RFC3339Nano) + "." + suffix

	err = store.SetValue(ctx, target.VersionKey, version)
	if err != nil {
		return fmt.Errorf("bump the version key: %w", err)
	}

	rep.Version = version

	return nil
}

// retryPause is the pause after the failed try number try (0 is the first): retryDelay, doubled for each next one,
// the schedule of [poller.Backoff] without a cap and without jitter.
func retryPause(try int) time.Duration {
	return poller.Backoff{Base: retryDelay}.Delay(try + 1)
}

// BumpWithRetry is [Bump] with three tries and a pause between them. When it gives up, the
// error is [ErrNotBumped]: the change is in the store and the relays have not been told.
func BumpWithRetry(
	ctx context.Context, store Store, target *Target, rep *Report,
) error {
	var err error

	for try := range tries {
		err = Bump(ctx, store, target, rep)
		if err == nil {
			return nil
		}

		if try < tries-1 && segseam.Wait(ctx, retryPause(try)) != nil {
			break
		}
	}

	return fmt.Errorf("%w: %w", ErrNotBumped, err)
}
