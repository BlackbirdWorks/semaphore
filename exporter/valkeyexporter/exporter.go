package valkeyexporter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/replycode"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = layout.DefaultPrefix

// DefaultMaxRemembered is the drop threshold for written records retained across failed flushes. While failing flag
// sets accumulate 3 failures spanning at least one minute before being dropped (counted in [Exporter.Dropped]),
// [Exporter.Remembered] may exceed this threshold; the memory clears when a flush leaves no set to resend.
const DefaultMaxRemembered = kvusage.DefaultMaxRemembered

const multiExecOverhead = 2

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "valkeyexporter: ".
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("valkeyexporter: closed")
	// ErrUnavailable is the class of a failure that is not a reply of the server and not the end of the context: a
	// connection that was refused, broke or timed out. The error of the client holds the address of the server, so
	// only the class reaches a log.
	ErrUnavailable = errors.New("valkeyexporter: store unavailable")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("valkeyexporter: write failed")
	// ErrTransactionsRefused is the class of a flush that the server stopped before any count was sent: the user may not
	// run MULTI (a missing permission class, "transaction" commands). Nothing was sent, dropped or remembered.
	ErrTransactionsRefused = errors.New("valkeyexporter: transactions refused (the user needs MULTI, EXEC and DISCARD)")
)

// Exporter writes usage records to Valkey. See the package documentation. Build it as a literal; it must not be
// copied after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a store that is down at start does not stop the relay.
	Dial func() (valkey.Client, error)
	// Now is the clock of the pruning and of the expiry of the "last" set; nil takes [clock.Now].
	Now func() time.Time
	eng *kvusage.Engine
	// KeyPrefix starts every key; it holds no brace. Empty takes [DefaultKeyPrefix].
	KeyPrefix string
	initOnce  sync.Once
	// HourlyRetention is how long after its end an hourly bucket lives; zero turns hourly buckets off.
	HourlyRetention time.Duration
	// DailyRetention is how long after its end a daily bucket lives; zero turns daily buckets off.
	DailyRetention time.Duration
	// LastUsedRetention is how long after its last use a flag stays in the "last use" set; zero never prunes it. It
	// is independent of the bucket retentions: "unused for 90 days" needs more than the buckets keep.
	LastUsedRetention time.Duration
	// Timeout bounds the calls of one flush, all of them together. Zero means [cloudtimeout.Default].
	Timeout time.Duration
	// MaxRemembered sets the drop threshold for records remembered as written; zero takes [DefaultMaxRemembered]. When a
	// failed flush leaves more than that, flag sets that failed three flushes in a row over at least a minute are dropped
	// (see [Exporter.Dropped]); until then [Exporter.Remembered] may exceed the threshold.
	MaxRemembered int
}

type valkeyClient struct{ client valkey.Client }

// answer is a reply of the server: [valkey.ValkeyResult] and [valkey.ValkeyMessage] both are.
type answer interface {
	Error() error
	ToString() (string, error)
}

// Dropped is the sum of the counts that this exporter lost for good since it was built: the increments that the
// server refused with an error that a repeat cannot cure (WRONGTYPE, NOPERM, a command that is not allowed). They are
// never sent again, so that one bad key cannot make every later flush fail.
func (e *Exporter) Dropped() int64 { return e.engine().Dropped() }

// MarkerRefused is true while the server refuses the commands of the delivery marker (SET, GET): the exporter then
// sends without markers, and counts can be counted twice after a lost answer, as in versions that had no markers. It
// asks the server again every ten minutes and turns false when the server accepts the marker.
func (e *Exporter) MarkerRefused() bool { return e.engine().MarkerRefused() }

// RoundTrips is the number of round trips that this exporter made to the server since it was built: the read of the
// role at the first connection, the probe of the transaction, the reads of delivery markers and the transactions of the
// flag sets (up to eight of one flag set in a trip), so it does not grow with the number of flags. A refused marker,
// a resend and the reads of markers add trips.
func (e *Exporter) RoundTrips() int64 { return e.engine().RoundTrips() }

// ReadOnly is true while the server answers the writes of the exporter with READONLY: its connection points at a
// replica (on a Global Datastore, a cluster of a secondary region). It then sends one transaction in each flush, and
// turns false with the first write that the server accepts.
func (e *Exporter) ReadOnly() bool { return e.engine().ReadOnly() }

// Remembered is the number of records that the exporter now remembers as written by a flush that failed.
func (e *Exporter) Remembered() int { return e.engine().Remembered() }

// IsBulk reports true: the records are written once for each flush.
func (*Exporter) IsBulk() bool { return true }

// Close closes the client, if one was made. Exports after it fail with [ErrClosed].
func (e *Exporter) Close() error {
	err := e.engine().Close()
	if err != nil {
		return fmt.Errorf("close usage engine: %w", err)
	}

	return nil
}

// Export writes the records in one pipelined batch.
func (e *Exporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	err := e.engine().Export(ctx, e.config(), events)
	if err != nil {
		return fmt.Errorf("write usage records: %w", err)
	}

	return nil
}

func (e *Exporter) engine() *kvusage.Engine {
	e.initOnce.Do(func() {
		e.eng = kvusage.New()
	})

	return e.eng
}

func (e *Exporter) config() *kvusage.Config {
	dial := e.Dial

	return &kvusage.Config{
		Announce: e.announce,
		DialAnnouncer: func() (kvusage.Announcer, error) {
			client, err := dial()
			if err != nil {
				return nil, err
			}

			return valkeyClient{client: client}, nil
		},
		Now:                    e.Now,
		ErrClosed:              ErrClosed,
		ErrUnavailable:         ErrUnavailable,
		ErrBatch:               ErrBatch,
		ErrTransactionsRefused: ErrTransactionsRefused,
		ErrorPrefix:            "valkeyexporter",
		ReplyPrefix:            "valkeyexporter: store replied ",
		KeyPrefix:              e.KeyPrefix,
		HourlyRetention:        e.HourlyRetention,
		DailyRetention:         e.DailyRetention,
		LastUsedRetention:      e.LastUsedRetention,
		Timeout:                e.Timeout,
		MaxRemembered:          e.MaxRemembered,
	}
}

// announce writes the retentions note (see [layout.Layout.RetentionKey]) on a new connection, so that a reader learns
// them from the store. It is one SET of one key outside the flush, and it runs once for each connection.
func (e *Exporter) announce(ctx context.Context, conn kvusage.Announcer) error {
	keys, err := layout.New(e.KeyPrefix)
	if err != nil {
		return fmt.Errorf("key layout: %w", err)
	}

	now := e.Now
	if now == nil {
		now = clock.Now
	}

	note, err := layout.EncodeRetentions(e.HourlyRetention, e.DailyRetention, e.LastUsedRetention, now())
	if err != nil {
		return fmt.Errorf("encode retentions: %w", err)
	}

	err = conn.Set(ctx, keys.RetentionKey(), note)
	if err != nil {
		return fmt.Errorf("write retentions note: %w", err)
	}

	return nil
}

func (c valkeyClient) Close() error {
	c.client.Close()

	return nil
}

func (c valkeyClient) Probe(ctx context.Context) error {
	replies := c.client.DoMulti(ctx, c.client.B().Multi().Build(), c.client.B().Discard().Build())
	if len(replies) < multiExecOverhead {
		return ErrUnavailable
	}

	err := classifyErr(replies[0].Error())
	if err != nil {
		return err
	}

	return classifyErr(replies[1].Error())
}

// Replica reads ROLE of the node. A cluster client is not asked: the node that answers is not the one that a key goes
// to, so it reports false.
func (c valkeyClient) Replica(ctx context.Context) (bool, error) {
	if c.client.Mode() == valkey.ClientModeCluster {
		return false, nil
	}

	reply, err := c.client.Do(ctx, c.client.B().Role().Build()).ToArray()
	if err != nil {
		return false, classifyErr(err)
	}

	if len(reply) == 0 {
		return false, nil
	}

	role, err := reply[0].ToString()
	if err != nil {
		return false, classifyErr(err)
	}

	return replicaRole(role), nil
}

// replicaRole tells whether the first word of the answer of ROLE names a replica ("slave" is the historical word).
func replicaRole(role string) bool { return role == "slave" || role == "replica" }

// Set writes value to key.
func (c valkeyClient) Set(ctx context.Context, key, value string) error {
	err := c.client.Do(ctx, c.client.B().Set().Key(key).Value(value).Build()).Error()
	if err != nil {
		return classifyErr(err)
	}

	return nil
}

func (c valkeyClient) Get(ctx context.Context, key string) (string, bool, error) {
	held, err := c.client.Do(ctx, c.client.B().Get().Key(key).Build()).ToString()
	if err == nil {
		return held, true, nil
	}

	if valkeyerr.IsNil(err) {
		return "", false, nil
	}

	return "", false, classifyErr(err)
}

// Exec sends the transactions in one pipeline on one connection: MULTI, the commands and EXEC of each in turn. The
// server runs them one after the other and reads other clients between them.
func (c valkeyClient) Exec(ctx context.Context, txs [][]kvusage.Op) []kvusage.TxResult {
	total := 0
	for _, ops := range txs {
		total += len(ops) + multiExecOverhead
	}

	// The commands are pinned: valkey-go puts a command back in its pool once its own reply came, while the writer of a
	// connection that is cut can still be reading the commands of the same call (race detector, see the
	// connection-cut rows). A pinned command is never handed out again.
	cmds := make([]valkey.Completed, 0, total)

	for _, ops := range txs {
		cmds = append(cmds, c.client.B().Multi().Build().Pin())

		for i := range ops {
			cmds = append(cmds, c.buildOp(&ops[i]).Pin())
		}

		cmds = append(cmds, c.client.B().Exec().Build().Pin())
	}

	replies := c.client.DoMulti(ctx, cmds...)
	out := make([]kvusage.TxResult, len(txs))
	offset := 0

	for i, ops := range txs {
		width := len(ops) + multiExecOverhead
		if offset+width > len(replies) {
			out[i] = kvusage.TxResult{ExecErr: ErrUnavailable}

			continue
		}

		out[i] = parseTx(replies[offset:offset+width], len(ops))
		offset += width
	}

	return out
}

func parseTx(replies []valkey.ValkeyResult, ops int) kvusage.TxResult {
	if len(replies) < ops+multiExecOverhead {
		return kvusage.TxResult{ExecErr: ErrUnavailable}
	}

	out := kvusage.TxResult{
		MultiErr: classifyReply(replies[0]),
		ExecErr:  classifyReply(replies[len(replies)-1]),
	}

	queued := replies[1 : len(replies)-1]
	if out.MultiErr != nil {
		out.QueueErrs = make([]error, len(queued))
		out.QueueReplies = make([]string, len(queued))

		for i, reply := range queued {
			refused := classifyReply(reply)
			if refused != nil {
				out.QueueErrs[i] = refused

				continue
			}

			val, err := reply.ToString()
			if err == nil {
				out.QueueReplies[i] = val
			}
		}

		return out
	}

	out.QueueErrs = make([]error, len(queued))
	for i, reply := range queued {
		out.QueueErrs[i] = classifyReply(reply)
	}

	if out.ExecErr != nil {
		return out
	}

	elems, err := replies[len(replies)-1].ToArray()
	if err != nil {
		return kvusage.TxResult{}
	}

	out.ExecElems = make([]error, len(elems))
	for i, elem := range elems {
		out.ExecElems[i] = classifyReply(&elem)
	}

	return out
}

func (c valkeyClient) buildOp(item *kvusage.Op) valkey.Completed {
	b := c.client.B()

	switch item.Kind {
	case kvusage.OpHIncrBy:
		return b.Hincrby().Key(item.Key).Field(item.Field).Increment(item.Increment).Build()
	case kvusage.OpExpireAt:
		return b.Expireat().Key(item.Key).Timestamp(item.Timestamp).Build()
	case kvusage.OpZAddGT:
		members := b.Zadd().Key(item.Key).Gt().ScoreMember()
		for _, m := range item.Members {
			members = members.ScoreMember(m.Score, m.Member)
		}

		return members.Build()
	case kvusage.OpPersist:
		return b.Persist().Key(item.Key).Build()
	case kvusage.OpZRemRangeByScore:
		return b.Zremrangebyscore().Key(item.Key).Min(item.Min).Max(item.Max).Build()
	case kvusage.OpSetEX:
		return b.Set().Key(item.Key).Value(item.Value).ExSeconds(item.TTLSeconds).Build()
	default:
		return valkey.Completed{}
	}
}

// classifyReply is the error of a reply of a transaction, nil for one that is not an error. The client drops the
// "ERR " the server sends before the text of a plain error, so the code of the reply is read from the text the server
// sent (ToString keeps it): a reply that really begins with ERR keeps its code, any other text with no code word
// (a proxy's) is [kvusage.CodeUnknown].
func classifyReply(reply answer) error {
	err := reply.Error()
	if err == nil {
		return nil
	}

	//nolint:errcheck // reply value is unused; only the boolean match is checked
	if _, ok := valkeyerr.Reply(err); ok {
		//nolint:errcheck // optional extraction; zero value indicates absent or non-matching type
		if raw, _ := reply.ToString(); raw != "" {
			return fmt.Errorf("server reply: %w", kvusage.NewReplyError(raw))
		}
	}

	return classifyErr(err)
}

func classifyErr(err error) error {
	if err == nil {
		return nil
	}

	if reply, ok := valkeyerr.Reply(err); ok {
		// the code is read from the reply, not from the error that wraps it
		return fmt.Errorf("server reply: %w", kvusage.NewServerError(replycode.Of(reply.Error()), reply.Error()))
	}

	return err
}
