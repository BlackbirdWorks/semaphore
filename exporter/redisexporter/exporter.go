package redisexporter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
)

// DefaultKeyPrefix is the key prefix of an entry that sets none.
const DefaultKeyPrefix = layout.DefaultPrefix

// DefaultMaxRemembered is the drop threshold for written records retained across failed flushes. While failing flag
// sets accumulate 3 failures spanning at least one minute before being dropped (counted in [Exporter.Dropped]),
// [Exporter.Remembered] may exceed this threshold; the memory clears when a flush leaves no set to resend.
const DefaultMaxRemembered = kvusage.DefaultMaxRemembered

// Errors of the exporter. A record that cannot be exported fails with [usagefold.ErrUnsupportedEvent] or
// [usagefold.ErrBadRecord], wrapped with the prefix "redisexporter: ".
var (
	// ErrClosed is returned by an export after Close.
	ErrClosed = errors.New("redisexporter: closed")
	// ErrUnavailable is the class of a failure that is not a reply of the server and not the end of the context: a
	// connection that was refused, broke or timed out. The error of the client holds the address of the server, so
	// only the class reaches a log.
	ErrUnavailable = errors.New("redisexporter: store unavailable")
	// ErrBatch is wrapped around the first failed command of a batch.
	ErrBatch = errors.New("redisexporter: write failed")
	// ErrTransactionsRefused is the class of a flush that the server stopped before any count was sent: the user may not
	// run MULTI (a missing permission class, "transaction" commands). Nothing was sent, dropped or remembered.
	ErrTransactionsRefused = errors.New("redisexporter: transactions refused (the user needs MULTI, EXEC and DISCARD)")
	// ErrRetries is returned, from the first export, for a client that sends a command again after a failure (go-redis
	// MaxRetries above 0: its default of 3 is what MaxRetries 0 means). A read that timed out after the transaction was
	// written would then apply it twice and the exporter would be told that it was applied once. Set MaxRetries to -1:
	// a lost answer is settled by the delivery marker, which is the retry of this exporter.
	ErrRetries = errors.New("redisexporter: the client resends commands: set MaxRetries to -1")
	// ErrUnsupportedClient is returned, from the first export, for a client that is not a *redis.Client (a single
	// server, or the failover client of sentinels) or a *redis.ClusterClient: a ring cannot route MULTI and EXEC. The
	// error names the type.
	ErrUnsupportedClient = errors.New("redisexporter: unsupported client type")
)

// Exporter writes usage records to Redis. See the package documentation. Build it as a literal; it must not be copied
// after its first use.
type Exporter struct {
	// Dial makes the client. It runs at the first export (and again after a failed dial), never when the exporter is
	// built, so a store that is down at start does not stop the relay. To honor [Exporter.Timeout] on stalled socket
	// calls, the returned client must enable ContextTimeoutEnabled in its go-redis options (as redisdial does).
	Dial func() (redis.UniversalClient, error)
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
	// LastUsedRetention is how long after its last use a flag stays in the "last use" set; zero never prunes it.
	LastUsedRetention time.Duration
	// Timeout bounds the calls of one flush, all of them together, provided the client returned by [Exporter.Dial] has
	// ContextTimeoutEnabled set. Zero means [cloudtimeout.Default].
	Timeout time.Duration
	// MaxRemembered sets the drop threshold for records remembered as written; zero takes [DefaultMaxRemembered]. When a
	// failed flush leaves more than that, flag sets that failed three flushes in a row over at least a minute are dropped
	// (see [Exporter.Dropped]); until then [Exporter.Remembered] may exceed the threshold.
	MaxRemembered int
}

type redisClient struct{ client redis.UniversalClient }

// Dropped is the sum of the counts that this exporter lost for good since it was built: the increments that the
// server refused with an error that a repeat cannot cure (WRONGTYPE, NOPERM, ERR). They are never sent again, so that
// one bad key cannot make every later flush fail.
func (e *Exporter) Dropped() int64 { return e.engine().Dropped() }

// MarkerRefused is true while the server refuses the commands of the delivery marker (SET, GET): the exporter then
// sends without markers, and counts can be counted twice after a lost answer. It asks the server again every ten
// minutes and turns false when the server accepts the marker.
func (e *Exporter) MarkerRefused() bool { return e.engine().MarkerRefused() }

// RoundTrips is the number of round trips that this exporter made to the server since it was built: the read of the
// role at the first connection, the probe of the transaction, the reads of delivery markers and one trip for each
// transaction (go-redis sends them one after the other), so it does not grow with the number of flags.
func (e *Exporter) RoundTrips() int64 { return e.engine().RoundTrips() }

// ReadOnly is true while the server answers the writes of the exporter with READONLY (its connection points at a
// replica). It then sends one transaction in each flush, and turns false with the first write that the server accepts.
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

// Export writes the records in one transaction per flag set.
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
		Dial: func() (kvusage.Client, error) {
			client, err := dial()
			if err != nil {
				return nil, err
			}

			err = checkClient(client)
			if err != nil {
				//nolint:errcheck // best-effort close during teardown or error rollback
				_ = client.Close()

				return nil, err
			}

			return redisClient{client: client}, nil
		},
		Now:                    e.Now,
		ErrClosed:              ErrClosed,
		ErrUnavailable:         ErrUnavailable,
		ErrBatch:               ErrBatch,
		ErrTransactionsRefused: ErrTransactionsRefused,
		ErrorPrefix:            "redisexporter",
		ReplyPrefix:            "redisexporter: store replied ",
		KeyPrefix:              e.KeyPrefix,
		HourlyRetention:        e.HourlyRetention,
		DailyRetention:         e.DailyRetention,
		LastUsedRetention:      e.LastUsedRetention,
		Timeout:                e.Timeout,
		MaxRemembered:          e.MaxRemembered,
		SequentialExec:         true,
	}
}

// checkClient refuses the clients that the transaction cannot run on safely: a type that cannot keep MULTI and EXEC on
// one connection, and a client that resends. go-redis turns MaxRetries -1 into 0 and 0 into 3 when it makes the
// client, so the options of a made client tell the truth. The node clients that a cluster client hands out take the
// MaxRetries of its options; its redirects (MaxRedirects) are not followed by a pipeline of a node client.
func checkClient(client redis.UniversalClient) error {
	switch typed := client.(type) {
	case *redis.Client:
		if typed.Options().MaxRetries > 0 {
			return ErrRetries
		}
	case *redis.ClusterClient:
		if typed.Options().MaxRetries > 0 {
			return ErrRetries
		}
	default:
		return fmt.Errorf("%w: %T", ErrUnsupportedClient, client)
	}

	return nil
}

func (c redisClient) Close() error {
	err := c.client.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

func (c redisClient) Probe(ctx context.Context) error {
	if cluster, ok := c.client.(*redis.ClusterClient); ok {
		primary, err := cluster.MasterForKey(ctx, "")
		if err != nil {
			return classifyErr(err)
		}

		return probePipeline(ctx, primary)
	}

	return probePipeline(ctx, c.client)
}

func probePipeline(ctx context.Context, cmdable redis.Cmdable) error {
	pipe := cmdable.Pipeline()
	multi := pipe.Do(ctx, "MULTI")
	pipe.Do(ctx, "DISCARD")

	_, err := pipe.Exec(ctx)
	if err != nil && multi.Err() != nil {
		return classifyErr(multi.Err())
	}

	return classifyErr(err)
}

// Replica reads ROLE of the node. A cluster client is not asked: the node that answers is not the one that a key goes
// to, so it reports false.
func (c redisClient) Replica(ctx context.Context) (bool, error) {
	if _, isCluster := c.client.(*redis.ClusterClient); isCluster {
		return false, nil
	}

	// a pipeline, like every other call of the exporter: it keeps to the one connection
	pipe := c.client.Pipeline()
	answer := pipe.Do(ctx, "ROLE")

	_, err := pipe.Exec(ctx)
	if err != nil {
		return false, classifyErr(err)
	}

	reply, err := answer.Slice()
	if err != nil {
		return false, classifyErr(err)
	}

	if len(reply) == 0 {
		return false, nil
	}

	//nolint:errcheck // optional extraction; zero value indicates absent or non-matching type
	role, _ := reply[0].(string)

	return role == "slave" || role == "replica", nil
}

func (c redisClient) Get(ctx context.Context, key string) (string, bool, error) {
	held, err := c.client.Get(ctx, key).Result()
	if err == nil {
		return held, true, nil
	}

	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}

	return "", false, classifyErr(err)
}

// Exec sends the transactions one after the other, each in its own round trip.
func (c redisClient) Exec(ctx context.Context, txs [][]kvusage.Op) []kvusage.TxResult {
	out := make([]kvusage.TxResult, len(txs))
	for i, ops := range txs {
		out[i] = c.execOne(ctx, ops)
	}

	return out
}

// execOne sends one transaction as MULTI, the commands and EXEC in one plain pipeline on one connection, and
// reads every reply of it. A TxPipeline would stop reading at the first reply when MULTI is refused (the commands that
// follow then run on the server one by one, with their replies unread), so the adapter could only guess that they ran.
func (c redisClient) execOne(ctx context.Context, ops []kvusage.Op) kvusage.TxResult {
	var pipe redis.Pipeliner

	// on a cluster the transaction goes to the primary of the slot of its keys, which share one
	cluster, isCluster := c.client.(*redis.ClusterClient)
	if isCluster && len(ops) > 0 {
		primary, err := cluster.MasterForKey(ctx, ops[0].Key)
		if err != nil {
			return kvusage.TxResult{ExecErr: classifyErr(err)}
		}

		pipe = primary.Pipeline()
	} else {
		pipe = c.client.Pipeline()
	}

	multi := pipe.Do(ctx, "MULTI")
	queued := make([]*redis.Cmd, len(ops))

	for i := range ops {
		queued[i] = pipe.Do(ctx, argsOf(&ops[i])...)
	}

	exec := pipe.Do(ctx, "EXEC")

	// the reply of each command is on its own command: the error of the call is the first of them
	//nolint:errcheck // each pipelined command error is inspected individually below
	_, _ = pipe.Exec(ctx)

	out := kvusage.TxResult{MultiErr: classifyErr(multi.Err()), ExecErr: classifyErr(exec.Err())}
	out.QueueErrs = make([]error, len(queued))

	for i, cmd := range queued {
		out.QueueErrs[i] = classifyErr(cmd.Err())
	}

	if out.MultiErr != nil {
		out.QueueReplies = make([]string, len(queued))

		for i, cmd := range queued {
			text, textErr := cmd.Text()
			if textErr == nil {
				out.QueueReplies[i] = text
			}
		}

		return out
	}

	if out.ExecErr != nil {
		return out
	}

	elems, sliceErr := exec.Slice()
	if sliceErr != nil {
		return kvusage.TxResult{}
	}

	out.ExecElems = make([]error, len(elems))

	for i, elem := range elems {
		elemErr, isErr := elem.(error)
		if isErr {
			out.ExecElems[i] = classifyErr(elemErr)
		}
	}

	return out
}

// argsOf is the command of an operation, as the words that go on the wire.
func argsOf(item *kvusage.Op) []any {
	switch item.Kind {
	case kvusage.OpHIncrBy:
		return []any{"hincrby", item.Key, item.Field, item.Increment}
	case kvusage.OpExpireAt:
		return []any{"expireat", item.Key, item.Timestamp}
	case kvusage.OpZAddGT:
		args := []any{"zadd", item.Key, "gt"}
		for _, m := range item.Members {
			args = append(args, m.Score, m.Member)
		}

		return args
	case kvusage.OpPersist:
		return []any{"persist", item.Key}
	case kvusage.OpZRemRangeByScore:
		return []any{"zremrangebyscore", item.Key, item.Min, item.Max}
	case kvusage.OpSetEX:
		return []any{"set", item.Key, item.Value, "ex", item.TTLSeconds}
	default:
		return []any{"ping"}
	}
}

func classifyErr(err error) error {
	if err == nil {
		return nil
	}

	if reply, ok := errors.AsType[redis.Error](err); ok {
		return fmt.Errorf("server reply: %w", kvusage.NewReplyError(reply.Error()))
	}

	return err
}
