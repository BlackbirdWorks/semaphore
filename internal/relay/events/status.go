package events

// Reasons for which an event or a change is dropped. The set is closed: it is the label set of the metrics.
const (
	// ReasonQueueFull: the event channel (or the queue of a notifier) was full.
	ReasonQueueFull = "queue_full"
	// ReasonShutdown: the component was shutting down or shut down.
	ReasonShutdown = "shutdown"
	// ReasonNoExporter: a worker took the event while the set of exporters was empty, or had none of the type of the
	// event (a reload that removed the last one).
	ReasonNoExporter = "no_exporter"
	// ReasonOverflow: the queue of an exporter overflowed (its manager dropped the event).
	ReasonOverflow = "overflow"
	// ReasonBlockTimeout: the exporter has the block policy and its queue stayed full until the block deadline.
	ReasonBlockTimeout = "block_timeout"
	// ReasonRetryExhausted: the export of the batch failed through every attempt of the retry.
	ReasonRetryExhausted = "retry_exhausted"
	// ReasonNotPublic: the event came from a caller without an API key and its flag is not one of the public flags.
	ReasonNotPublic = "not_public"
	// ReasonDrain: the event was not delivered when its exporter closed: the drain deadline passed or the final
	// flush failed.
	ReasonDrain = "drain"
	// ReasonPanic: a batch was lost because a worker of the dispatcher panicked while it offered the batch to the
	// exporters (the events already offered to an exporter are counted by it too, so this is an upper bound).
	ReasonPanic = "panic"
	// ReasonOversized: a field of the event is over its bound (the user key, a string, the entries of the metadata, see
	// [exporter.WithinBounds]), so the event is not queued. It is dropped whole: a cut user key would attribute the
	// usage to another user.
	ReasonOversized = "oversized"
	// ReasonSkipped: the exporter delivered the rest of the batch and skipped the event, which it can never deliver (a
	// message over the size limit of the destination, an event that cannot be encoded).
	ReasonSkipped = "skipped"
)

// Component states.
const (
	// StateRunning: the exporter or notifier takes events.
	StateRunning = "running"
	// StateDraining: it was replaced or removed and is delivering what it holds.
	StateDraining = "draining"
	// StateStopped: it drained and closed.
	StateStopped = "stopped"
	// StateCut: its drain passed the deadline and was cut.
	StateCut = "cut"
)

// Error classes.
const (
	ErrorNone     ErrorClass = "none"
	ErrorTimeout  ErrorClass = "timeout"
	ErrorCanceled ErrorClass = "canceled"
	ErrorPanic    ErrorClass = "panic"
	// ErrorReadOnly: the exporter's destination refuses writes because it is read-only (a replica); the error wraps
	// [exporter.ErrReadOnly].
	ErrorReadOnly ErrorClass = "readOnly"
	ErrorOther    ErrorClass = "other"
)

// ErrorClass is the closed class of the last error of an exporter or notifier. It never holds a message: a
// message could carry a secret.
type ErrorClass string

// Drops counts dropped events by reason.
type Drops struct {
	QueueFull  uint64 `json:"queueFull"`
	Shutdown   uint64 `json:"shutdown"`
	NoExporter uint64 `json:"noExporter"`
	Overflow   uint64 `json:"overflow"`
	Drain      uint64 `json:"drain"`
	NotPublic  uint64 `json:"notPublic"`
	Panic      uint64 `json:"panic"`
	// Oversized is the events refused because a field was over its bound, see [ReasonOversized].
	Oversized uint64 `json:"oversized"`
	// BlockTimeout and RetryExhausted are the drops of an exporter, see [ReasonBlockTimeout] and
	// [ReasonRetryExhausted].
	BlockTimeout   uint64 `json:"blockTimeout"`
	RetryExhausted uint64 `json:"retryExhausted"`
	// Skipped is the events an exporter skipped as it delivered the rest of their batch, see [ReasonSkipped].
	Skipped uint64 `json:"skipped"`
}

// QueueStatus is the state of the event channel.
type QueueStatus struct {
	Dropped  Drops  `json:"dropped"`
	Accepted uint64 `json:"accepted"`
	Length   int    `json:"length"`
	Capacity int    `json:"capacity"`
}

// ExporterStatus is the state of one exporter. It holds no secret.
type ExporterStatus struct {
	Name  string `json:"name"`
	Kind  string `json:"kind"`
	State string `json:"state"`
	// OverflowPolicy is what a full queue of the exporter does: dropNewest, dropOldest or block.
	OverflowPolicy string `json:"overflowPolicy"`
	// LastError is the class of the error of the last flush.
	LastError ErrorClass `json:"lastError"`
	// ReadOnly is true while the destination of the exporter is read-only (the exporter answered its last write with
	// READONLY, or found a replica at its first connection). It is read at the time of the request; it is false for an
	// exporter kind that does not tell.
	ReadOnly bool  `json:"readOnly"`
	Dropped  Drops `json:"dropped"`
	// UsageLost counts the usage increments that the exporter lost for good over its life: refused by the store for
	// good, or sent and never confirmed (a lost answer whose delivery marker had expired). Any increase is a loss of
	// counts to alert on. It is read at the time of the request; 0 for an exporter kind that does not tell.
	UsageLost int64 `json:"usageLost"`
	// Queued is everything the relay still owes the exporter: the events handed to it that are neither exported nor
	// dropped. It is memory the relay holds. It can be above the limit of the queue of the exporter, because it
	// counts the events on their way to that queue too (see Waiting).
	Queued uint64 `json:"queued"`
	// QueuedBytes is the size of the events the queue of the exporter holds (see [exporter.EventSize]): what its byte
	// budget counts. It is in the metrics, not in /info.
	QueuedBytes uint64 `json:"queuedBytes"`
	// Waiting is the part of Queued that is not in the queue of the exporter yet: the events in the hand-off, in the
	// waiting room of the block policy and in the batch on its way to the manager. Queued minus Waiting is what the
	// queue holds (at most its limit). In every snapshot Handed = Exported + Dropped + Queued and Waiting <= Queued.
	Waiting uint64 `json:"waiting"`
	// Handed is the number of events handed to the exporter.
	Handed uint64 `json:"handed"`
	// Exported is the number of events the exporter wrote.
	Exported uint64 `json:"exported"`
	// FlushFailures is the number of failed flushes.
	FlushFailures uint64 `json:"flushFailures"`
	// Flushes and FlushSeconds are the count and the total duration of the flushes.
	Flushes      uint64  `json:"flushes"`
	FlushSeconds float64 `json:"flushSeconds"`
}

// NotifierStatus is the state of one notifier. It holds no secret.
type NotifierStatus struct {
	Name      string     `json:"name"`
	Kind      string     `json:"kind"`
	State     string     `json:"state"`
	LastError ErrorClass `json:"lastError"`
	// Queued is the number of changes waiting in the queues of the notifier name, across its instances: an instance
	// that a reload replaced and that still drains counts. InFlight is the number of calls in progress.
	// In every snapshot Handed = Delivered + Errors + Panics + Dropped + Queued + InFlight.
	Queued   uint64 `json:"queued"`
	InFlight uint64 `json:"inFlight"`
	// Handed is the number of changes offered to the notifier, whatever became of them.
	Handed    uint64 `json:"handed"`
	Delivered uint64 `json:"delivered"`
	Errors    uint64 `json:"errors"`
	Panics    uint64 `json:"panics"`
	// Dropped counts the changes that did not fit in the queue or were cut at shutdown.
	Dropped uint64 `json:"dropped"`
}

// Status is an immutable snapshot of the exporters and the notifiers, read without blocking.
type Status struct {
	Exporters []ExporterStatus `json:"exporters"`
	Notifiers []NotifierStatus `json:"notifiers"`
	Queue     QueueStatus      `json:"queue"`
	// Usage is the state of the usage counters; it is the zero value (and left out) while no exporter takes usage
	// records.
	Usage UsageStatus `json:"usage,omitzero"`
}

// StatusReader is implemented by [Dispatcher], [Notifications] and [Runtime].
type StatusReader interface {
	Status() Status
}

// Total is the sum of every reason.
func (d *Drops) Total() uint64 {
	return d.QueueFull + d.Shutdown + d.NoExporter + d.Overflow + d.Drain + d.NotPublic + d.Panic + d.Oversized +
		d.BlockTimeout + d.RetryExhausted + d.Skipped
}
