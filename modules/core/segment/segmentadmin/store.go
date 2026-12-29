package segmentadmin

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/replycode"
)

const (
	// ScanCount is the page size that the fake store and the pre-size of the key counter assume.
	ScanCount = 1000
	// WriterScanCount is the COUNT hint of the SSCAN and SCAN calls with which the writer reads a whole segment: ten
	// times [ScanCount], so a segment of a million members takes about a hundred round trips and not a thousand. It is
	// the writer's own number: the relay's snapshot read keeps its own.
	WriterScanCount = 10_000
	// MaxScanConcurrency is the most nodes of a cluster that one scan of member keys reads at once, the bound that
	// the relay's lookups use for the fan-out of a cluster call.
	MaxScanConcurrency = 16
	// TTLMissing is the reply of PTTL for a missing key.
	TTLMissing = -2
	// TTLNone is the reply of PTTL for a key without expiry.
	TTLNone = -1
	// stageLockLost and stageTempGone are the codes of the stage script.
	stageLockLost = -1
	stageTempGone = -2
	// MetaUnsupportedFormat is the code returned by MetaScript when the stored format field is not "1".
	MetaUnsupportedFormat = -2
)

const (
	// Committed means that the new set is live.
	Committed CommitResult = iota
	// LockLost means that the lock did not hold the token of the run: nothing changed.
	LockLost
	// TempGone means that the temporary key does not exist: nothing changed.
	TempGone
	// CountMismatch means that the temporary key holds fewer members than were written: nothing changed.
	CountMismatch
	// AlreadyCommitted means that this run's swap was applied before (the reply of the first call was lost): the new
	// set is live.
	AlreadyCommitted
)

const (
	// Staged means that the batch was written.
	Staged StageResult = iota
	// StageLockLost means that the lock did not hold the token: nothing was written.
	StageLockLost
	// StageTempGone means that a batch after the first found no temporary key (it expired or was removed): nothing
	// was written, because recreating it would hide the members that are lost.
	StageTempGone
)

// codeReadOnly is the code word of the reply of a server that refuses a write because it is a replica.
const codeReadOnly = "READONLY"

// codeNoPerm is the code word of the reply of a server whose ACL refuses the command or the key to the user. A command
// that a script calls is refused with a reply of ERR instead (ACL failure in script: User x has no permissions to run
// the 'cmd' command), so that text counts too.
const (
	codeNoPerm = "NOPERM"
	noPermText = "has no permissions to run"
)

var (
	// ErrEmptyInput is returned by an import that read no valid id, unless AllowEmpty is set: swapping it in would
	// wipe the segment.
	ErrEmptyInput = errors.New(
		"the input holds no valid id: an empty import would wipe the segment (use --allow-empty)",
	)
	// ErrKeysLayout is returned by an import of a segment with the keys layout: there is no single key to swap, and
	// the other protocols leave a half built segment visible to the relay.
	ErrKeysLayout = errors.New("import needs the set layout: the keys layout has no atomic swap (use add and remove)")
	// ErrTempGone is returned when the temporary key is gone before the swap (it expired or was removed): nothing
	// was swapped.
	ErrTempGone = errors.New("the temporary key is gone before the swap: raise --temp-ttl")
	// ErrIncomplete is returned when the temporary key does not hold what the run wrote (it expired and was
	// recreated, or changed): nothing was swapped.
	ErrIncomplete = errors.New("the temporary key does not hold the members that were written: nothing was swapped")
	// ErrLockLost is returned when another run holds the lock when this one writes or swaps (the lock expired):
	// nothing was swapped.
	ErrLockLost = errors.New("the import lock is held by another run: nothing was swapped")
	// ErrImportRunning is returned when another import of the segment holds the lock. A lock that a dead run left
	// expires after its ttl.
	ErrImportRunning = errors.New("another import of this segment is running (a dead run's lock expires by its ttl)")
	// ErrPartial is returned when an add or a remove applied only a part of the ids, or may have applied a batch whose
	// reply was lost. The version key was bumped (or the error says that it could not be).
	ErrPartial = errors.New("partially or possibly applied")
	// ErrSwapUnknown is returned when the swap was sent and no definite answer came back: the live set may or may not
	// be the new one.
	ErrSwapUnknown = errors.New("swap state unknown: run `semaphore-cli segment stat`, then import again")
	// ErrNotBumped is returned when the swap worked and the version key could not be bumped.
	ErrNotBumped = errors.New("set replaced, version not bumped: run `semaphore-cli segment bump` with the same flags")
	// ErrKeyOverlap is returned when a key that an import of the segment derives (its lock, its temporary keys) can be
	// the key of another segment, or when the keys of two segments are the same.
	ErrKeyOverlap = errors.New("the keys of the segments overlap")
	// ErrNoSlotTag is returned for a key that cannot get a temporary key in its cluster slot.
	ErrNoSlotTag = errors.New("the key has a hash tag that cannot be shared by a temporary key")
	// ErrNotHeld is returned by a guarded write whose token does not hold a live lock: nothing was written.
	ErrNotHeld = errors.New("the lock does not hold the token: nothing was written")
	// ErrBadOptions is returned for options out of their bounds.
	ErrBadOptions = errors.New("invalid options")
	// ErrSwapped is returned when the swap worked and a later step did not: the segment is the new one.
	ErrSwapped = errors.New("the change is in the store, but a later step failed")
	// ErrWrongType is wrapped by the error of a store command that the server refused because the key holds a value of
	// another type (WRONGTYPE). The command is not repaired by a repeat: the key must be fixed by hand.
	ErrWrongType = errors.New("the key holds a value of another type")
	// ErrReadOnly is wrapped by the error of a store command that the server refused because the endpoint is read-only
	// (READONLY: a replica, or the secondary region of a global datastore). Nothing was written. A repeat fails the
	// same way: point the writer at the endpoint of the primary.
	ErrReadOnly = errors.New("the store is read-only")
	// ErrNoPermission is wrapped by the error of a store command that the server refused because the user may not run
	// it (NOPERM: the ACL of the writer user lacks a command or a key pattern). The text of the server names the
	// command. Nothing is repaired by a repeat: change the ACL of the user.
	ErrNoPermission = errors.New("the user of the store may not run the command")
	// ErrUnsupportedFormat is returned when a metadata hash carries a format value other than "1".
	ErrUnsupportedFormat = segment.ErrUnsupportedFormat
	// ErrStore is the root of the errors of a store command. The command is named, never its arguments.
	ErrStore = errors.New("segment store")
)

// Mutator is the commands that change a segment. Every method takes the keys it touches as they are; a method that
// takes several keys of a cluster sends one command for each.
type Mutator interface {
	// SetKeys creates the keys (one key for each member of the keys layout) and returns how many were new.
	SetKeys(ctx context.Context, keys []string) (int64, error)
	// Unlink removes keys without blocking the server (UNLINK) and returns how many existed. A server that has no
	// UNLINK is sent DEL, and fellBack says so.
	Unlink(ctx context.Context, keys ...string) (removed int64, fellBack bool, err error)
	// SetValue sets a string key.
	SetValue(ctx context.Context, key, value string) error
	// WriteMeta records a change in the metadata hash of a segment, in one step on the server: the version grows by
	// one and the other fields are set (see [MetaWrite]). It returns the new version. With a guard the step begins
	// with the check of the lock: a lock that does not hold the token is [ErrNotHeld] and nothing is written.
	WriteMeta(ctx context.Context, guard *Guard, key string, meta *MetaWrite) (version int64, err error)
	// SetPending records in the metadata hash that a change is under way (field "pending", the id of the change),
	// without touching the version. It returns the id that it replaced, empty when there was none, read and replaced
	// in one step, after the check of the lock (see [Mutator.WriteMeta]).
	SetPending(ctx context.Context, guard *Guard, key, id string) (previous string, err error)
	// ClearPending removes the pending field if, and only if, it holds the id, after the check of the lock.
	ClearPending(ctx context.Context, guard *Guard, key, id string) error
	// Announce sets the version key that the relays watch, after the check of the lock.
	Announce(ctx context.Context, guard *Guard, key, value string) error
}

// Guard is the lock that a guarded write must find: the key of the lock and the token that it must hold. The check is
// made in the same script as the write, so the lock key must lie in the slot of the keys that the write touches; when
// it does not, the adapter of the store renews the lock right before the write instead and passes no guard to the
// script ([Guard.Unchecked]).
type Guard struct {
	// Lock is the lock key.
	Lock string
	// Token is the token that the lock must hold. It is never empty.
	Token string
	// Unchecked says that the lock key lies in another slot than the keys of the write: the caller has renewed the
	// lock with a command of its own, and the script of the write does not check it again.
	Unchecked bool
}

// MetaWrite is what [Mutator.WriteMeta] records. The version is not given: the server counts it.
type MetaWrite struct {
	// UpdatedAt is the time of the change, RFC 3339 in UTC.
	UpdatedAt string
	// Layout is "set" or "keys".
	Layout string
	// Mode is "snapshot" or "lookup".
	Mode string
	// ClearPending is the pending id that the write ends: the field is removed in the same step when it still holds
	// this id (a newer one stays). Empty removes nothing.
	ClearPending string
	// Epoch is the identity that the record gets when it has none (an HGET and then an HSET in the same step): a
	// record that has one
	// keeps it, so two writers that create the record at once end with one. Empty sets nothing.
	Epoch string
	// CountKey is a set whose members the server counts in the same step as the write, for the count: Members and
	// HasMembers are then not used. The set must lie in the slot of the metadata key. Empty counts nothing.
	CountKey string
	// Normalize is the writer's id normalization setting ("none" or "trimLower"). Empty writes nothing.
	Normalize string
	// Writer is the writer's SDK version string, for people only. Empty writes nothing.
	Writer string
	// Members is the number of members after the change; it counts only when HasMembers is true.
	Members int64
	// Format is the metadata format version ([segment.MetaFormat]). Zero writes nothing.
	Format int
	// MaxIDBytes is the writer's maximum normalized id length in bytes. Zero writes nothing.
	MaxIDBytes int
	// HasMembers says that Members is known. When it is false the field is removed from the hash: a stale count is
	// worse than none.
	HasMembers bool
	// VersionOnly says that the writer lost its lock: only the version and the time are set, and the layout, mode,
	// count, format, normalize, maxIdBytes and writer of the holder are left alone.
	VersionOnly bool
}

// Field is one name and value of a hash.
type Field struct {
	Name, Value string
}

// Inspector is the commands that read a segment.
type Inspector interface {
	// Value reads a string key; ok is false when it does not exist.
	Value(ctx context.Context, key string) (value string, ok bool, err error)
	// SCard is the cardinality of a set, zero for a missing key.
	SCard(ctx context.Context, key string) (int64, error)
	// KeyTTL tells whether the key exists and, when it expires, in how long (zero: never).
	KeyTTL(ctx context.Context, key string) (exists bool, ttl time.Duration, err error)
	// CountKeys counts the keys that start with prefix, with SCAN, and stops at limit: more is true when it did.
	CountKeys(ctx context.Context, prefix string, limit int) (count int, more bool, err error)
	// EachMember and EachKey read all pages on one connection of one server: a scan that could not go on there fails
	// with [segment.ErrScanInterrupted] (see [Interrupted]), and what fn has seen is then not the whole.
	//
	// EachMember reads the members of a set with SSCAN, page by page, and hands each page to fn. A member may come
	// more than once. fn returning an error stops the scan with that error. A missing key has no page.
	EachMember(ctx context.Context, key string, fn func(members []string) error) error
	// EachKey reads the keys that start with prefix with SCAN (on every master of a cluster), page by page, and hands
	// each page to fn, one call at a time. A key may come more than once. fn returning an error stops the scan with that
	// error, and so does a panic of fn: it is returned as an error that wraps panicguard.ErrPanic, on every store and
	// topology.
	EachKey(ctx context.Context, prefix string, fn func(keys []string) error) error
	// Fields reads a hash; ok is false when it does not exist.
	Fields(ctx context.Context, key string) (fields []Field, ok bool, err error)
}

// CommitResult is what the conditional swap did.
type CommitResult int

// StageResult is what a batch of the temporary key did.
type StageResult int

// Commit is the conditional swap of an import. Every key must be in one cluster slot.
type Commit struct {
	// Lock, Tmp, Live and Old are the keys. Committed holds the token of the run once its swap is applied, so that
	// a second call with the same token (after a lost reply) is answered AlreadyCommitted.
	Lock, Tmp, Live, Old, Committed string
	// Source is the key that holds the fingerprint of the input, in the slot of the live key.
	Source string
	// Token is the token of the run.
	Token string
	// Fingerprint is the fingerprint of the input that the new set was built from. It is stored in the key Source in
	// the step of the swap; empty removes the key (the set no longer comes from a source that was fingerprinted).
	Fingerprint string
	// Want is the least cardinality that the temporary key must have: the members that the run saw added (a batch
	// that was sent twice counts once, so the key may hold more).
	Want int64
	// OldTTL is the expiry of the replaced set.
	OldTTL time.Duration
	// Empty is the explicit empty import: the live key is removed, if the lock still holds the token.
	Empty bool
}

// Apply is a run of batches that one writer sends to the live set of a segment while it holds the lock.
type Apply struct {
	// Lock is the lock key and Token the token that it must hold: otherwise nothing is written.
	Lock, Token string
	// Key is the key of the set.
	Key string
	// Batches are the members, one command each; the commands are sent in one pipeline.
	Batches [][]string
	// TTL is the new expiry of the lock, set by every batch.
	TTL time.Duration
	// Remove removes the members instead of adding them.
	Remove bool
}

// Locker is the commands of the lock and of the conditional swap of an import.
type Locker interface {
	// Lock takes the lock key with the token for ttl and tells whether it is the run's: it is idempotent by the token,
	// so a call whose reply was lost can be sent again (a lock that holds this token is answered true).
	Lock(ctx context.Context, key, token string, ttl time.Duration) (bool, error)
	// Renew pushes the expiry of the lock key to ttl from now if, and only if, the key still holds the token, and tells
	// whether it did. A key that expired is gone and is not taken again (this is not [Locker.Lock]).
	Renew(ctx context.Context, key, token string, ttl time.Duration) (bool, error)
	// Claim, if, and only if, the lock holds the token, removes the temporary key of a dead run (stale, may be empty)
	// and records the name of the temporary key of this run in the last key. It tells whether the lock held.
	Claim(ctx context.Context, lock, last, stale, tmp, token string) (bool, error)
	// Unlock removes the lock and the last key if, and only if, the lock still holds the token, and the committed key
	// if it holds the token.
	Unlock(ctx context.Context, lock, last, committed, token string) error
	// StageAdd adds members to the temporary key, and refreshes its expiry (ttl) and the one of the lock (lockTTL), if,
	// and only if, the lock holds the token. Only the first batch (first is true) may create the temporary key; a
	// later batch that finds it missing writes nothing. A batch can be sent again: the members are a set.
	StageAdd(ctx context.Context, stage *Stage) (added int64, result StageResult, err error)
	// ApplySet adds the batches to the live set (or removes them), each in one step on the server, if, and only if, the
	// lock holds the token; held is false when it does not, and nothing was written by the batch that found out. The
	// batches go out in one pipeline, so a lock that is lost in the middle ends every later batch the same way.
	// changed counts the members that were new (or removed).
	ApplySet(ctx context.Context, apply *Apply) (changed int64, held bool, err error)
	// Commit swaps in one step on the server: if the lock holds the token, the temporary key exists and has Want
	// members, the live key moves to Old (with its expiry), the temporary key becomes the live key and loses its
	// expiry. Otherwise nothing changes. The fingerprint is recorded in the same step. fellBack is true when the
	// empty path had to use DEL.
	Commit(ctx context.Context, commit *Commit) (result CommitResult, fellBack bool, err error)
}

// Store is the write side of a segment store. An implementation exists for each client library.
type Store interface {
	Mutator
	Inspector
	Locker
	// Ping checks the connection.
	Ping(ctx context.Context) error
	// Close releases the client.
	Close()
}

// PTTLOf reads the reply of PTTL in milliseconds: whether the key exists, and its ttl (zero for none).
func PTTLOf(millis int64) (bool, time.Duration) {
	switch millis {
	case TTLMissing:
		return false, 0
	case TTLNone:
		return true, 0
	}

	return true, max(time.Duration(millis)*time.Millisecond, time.Millisecond)
}

// Steps are the batches that a store sends, one step each: without a batch one empty step, so that the step that proves
// and renews the lock runs also when there is nothing to write.
func (a *Apply) Steps() [][]string {
	if len(a.Batches) == 0 {
		return [][]string{nil}
	}

	return a.Batches
}

// Script gives the lock key and the token that a guarded script takes as its first key and first argument. A guard that
// has no token is [ErrBadOptions]. An unchecked guard names the key of the write itself and an empty token, which the
// scripts read as "no check": the lock was renewed by a command of its own.
func (g *Guard) Script(key string) (string, string, error) {
	if g == nil || g.Token == "" || g.Lock == "" {
		return "", "", fmt.Errorf("%w: a guarded write needs the lock key and the token", ErrBadOptions)
	}

	if g.Unchecked {
		return key, "", nil
	}

	return g.Lock, g.Token, nil
}

// globEscape escapes the characters of a SCAN MATCH pattern.
func globEscape(prefix string) string {
	var out strings.Builder

	for _, char := range prefix {
		if strings.ContainsRune(`*?[]\`, char) {
			_ = out.WriteByte('\\')
		}

		_, _ = out.WriteRune(char)
	}

	return out.String()
}

// ScanPattern is the SCAN MATCH pattern of the keys that start with prefix.
func ScanPattern(prefix string) string { return globEscape(prefix) + "*" }

// ScriptFlag is the script argument of a boolean.
func ScriptFlag(on bool) string {
	if on {
		return "1"
	}

	return "0"
}

// ScriptVerb is the third argument of the apply script.
func ScriptVerb(remove bool) string {
	if remove {
		return "rem"
	}

	return "add"
}

// StoreErr marks an error of a store command: the command and the cause, never a key or an id. reply is the text of
// the error reply of the store inside err, as the adapter of the client reads it from the typed reply error of its
// library, or "" when err is no reply (a dial or a deadline failure): then the error has no class, whatever its text,
// and it is only an [ErrStore]; an adapter that passes "" for a reply loses the class, so it must read the reply. A
// reply of WRONGTYPE also matches [ErrWrongType], and a reply of READONLY (found by the code word that the usage
// exporters use too) also matches [ErrReadOnly], and one of NOPERM matches [ErrNoPermission]. Every adapter of the
// writer uses it, so that the classes are the same for all of them.
func StoreErr(command string, err error, reply string) error {
	switch {
	case strings.Contains(reply, "WRONGTYPE"):
		return fmt.Errorf("%w: %s: %w: %w", ErrStore, command, ErrWrongType, err)
	case replycode.Of(reply) == codeReadOnly:
		return fmt.Errorf("%w: %s: %w: %w", ErrStore, command, ErrReadOnly, err)
	case replycode.Of(reply) == codeNoPerm || strings.Contains(reply, noPermText):
		return fmt.Errorf("%w: %s: %w: %w", ErrStore, command, ErrNoPermission, err)
	}

	return fmt.Errorf("%w: %s: %w", ErrStore, command, err)
}

// StageOf reads what the stage script returns.
func StageOf(code int64) (int64, StageResult) {
	switch code {
	case stageLockLost:
		return 0, StageLockLost
	case stageTempGone:
		return 0, StageTempGone
	}

	return code, Staged
}
