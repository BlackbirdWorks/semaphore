package kvusage

import (
	"context"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/replycode"
)

// DefaultMaxRemembered caps the memory of written records of a failed flush. Over it, a flag set that failed
// dropAfter flushes in a row is dropped (counted in [Engine.Dropped]); the batch ends when no set is left to resend,
// so the memory clears and no resend counts a record twice.
const DefaultMaxRemembered = 1 << 16

const (
	// OpHIncrBy increments a field counter in a bucket hash.
	OpHIncrBy OpKind = iota
	// OpExpireAt sets the Unix expiration timestamp on a key.
	OpExpireAt
	// OpZAddGT updates sorted-set member scores with GT.
	OpZAddGT
	// OpPersist clears any expiration on the last-used sorted set.
	OpPersist
	// OpZRemRangeByScore prunes sorted-set entries older than the retention cutoff.
	OpZRemRangeByScore
	// OpSetEX writes a delivery marker key with an EX TTL in seconds.
	OpSetEX
)

// CodeUnknown is the code of a reply whose first word is not a code word of the server (for example the text of a
// proxy in front of it). Such a reply is never final: the chunk it refused is owed, not dropped.
const CodeUnknown = "UNKNOWN"

// OpKind identifies a single command emitted for a flag set transaction.
type OpKind uint8

// ZMember pairs a flag key and score for OpZAddGT.
type ZMember struct {
	Member string
	Score  float64
}

// Op describes one Redis/Valkey command queued inside a per-flag-set transaction.
type Op struct {
	Key   string
	Field string
	Value string
	Min   string
	Max   string
	// Rollup is the key of the daily counter that holds the same uses as an HINCRBY (its own key for a daily one): a
	// use that the store refused in more than one counter of a Rollup is lost once.
	Rollup     string
	Members    []ZMember
	Increment  int64
	Timestamp  int64
	TTLSeconds int64
	Weight     int64 // the uses that an HINCRBY adds to its counter
	Kind       OpKind
}

// serverError is a reduced error reply from the store carrying only its closed code word in Error().
type serverError struct {
	code string
	raw  string
}

// TxResult holds the outcome of executing one flag set's MULTI/EXEC transaction.
type TxResult struct {
	MultiErr     error
	ExecErr      error
	QueueErrs    []error
	QueueReplies []string
	ExecElems    []error
}

// Client is the store-specific driver interface used by [Engine].
type Client interface {
	Close() error
	Probe(ctx context.Context) error
	Get(ctx context.Context, key string) (value string, found bool, err error)
	// Replica asks the store for its role (ROLE) and reports whether it is a replica. A client that cannot tell
	// (a cluster client: the role depends on the node) reports false with no error.
	Replica(ctx context.Context) (bool, error)
	// Exec sends each transaction (MULTI, its commands, EXEC) in order on one connection and returns one result for
	// each, in one round trip where the store allows it. A transaction is atomic; the group is not.
	Exec(ctx context.Context, txs [][]Op) []TxResult
}

// Announcer is a [Client] that can also write one key. A store whose exporter announces on a new connection (see
// [Config.Announce]) dials one.
type Announcer interface {
	Client
	// Set writes value to key, replacing what the key holds.
	Set(ctx context.Context, key, value string) error
}

// Config configures one flush call on [Engine].
type Config struct {
	// Dial makes the client. It is nil when DialAnnouncer is set.
	Dial func() (Client, error)
	// DialAnnouncer makes a client that can announce. It is set with Announce, and replaces Dial.
	DialAnnouncer          func() (Announcer, error)
	Now                    func() time.Time
	Announce               func(ctx context.Context, client Announcer) error
	ErrClosed              error
	ErrUnavailable         error
	ErrBatch               error
	ErrTransactionsRefused error
	ErrorPrefix            string
	ReplyPrefix            string
	KeyPrefix              string
	HourlyRetention        time.Duration
	DailyRetention         time.Duration
	LastUsedRetention      time.Duration
	Timeout                time.Duration
	MaxRemembered          int
	// SequentialExec is set for a client whose Exec sends the transactions of a call one after the other, one round
	// trip each; the engine then counts a trip for each of them.
	SequentialExec bool
}

// Verb returns the Redis/Valkey command name for logging without keys or arguments.
func (o *Op) Verb() string {
	switch o.Kind {
	case OpHIncrBy:
		return "HINCRBY"
	case OpExpireAt:
		return "EXPIREAT"
	case OpZAddGT:
		return "ZADD"
	case OpPersist:
		return "PERSIST"
	case OpZRemRangeByScore:
		return "ZREMRANGEBYSCORE"
	case OpSetEX:
		return "SET"
	default:
		return "UNKNOWN"
	}
}

// NewServerError returns an error wrapping a reduced server reply code while preserving the raw message internally
// to classify EXECABORT causes without exposing keys or addresses.
func NewServerError(code, raw string) error {
	return &serverError{code: code, raw: raw}
}

// NewReplyError returns the error of a reply text: [NewServerError] with the code word the text begins with, or
// [CodeUnknown] when it begins with none. Only a reply that really begins with ERR has the code ERR.
func NewReplyError(text string) error {
	code := replycode.Of(text)

	if code == replycode.Fallback {
		if first, _, _ := strings.Cut(text, " "); first != replycode.Fallback {
			code = CodeUnknown
		}
	}

	return NewServerError(code, text)
}

func (e *serverError) Error() string { return e.code }

func (e *serverError) execAbortACL() bool {
	return e.code == codeExecAbort && strings.Contains(e.raw, codeNoPerm)
}
