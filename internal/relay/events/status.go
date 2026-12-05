package events

// Reasons for which an event or a change is dropped. The set is closed: it is the label set of the metrics.
const (
	// ReasonQueueFull: the event channel (or the queue of a notifier) was full.
	ReasonQueueFull = "queue_full"
	// ReasonShutdown: the component was shutting down or shut down.
	ReasonShutdown = "shutdown"
	// ReasonNoExporter: a worker took the event while the set of exporters was empty (a reload to no exporter).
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

// ErrorClass is the closed class of the last error of an exporter or notifier. It never holds a message: a
// message could carry a secret.
type ErrorClass string

// Error classes.
const (
	ErrorNone     ErrorClass = "none"
	ErrorTimeout  ErrorClass = "timeout"
	ErrorCanceled ErrorClass = "canceled"
	ErrorPanic    ErrorClass = "panic"
	ErrorOther    ErrorClass = "other"
)

// Drops counts dropped events by reason.
type Drops struct {
	QueueFull  uint64 `json:"queueFull"`
	Shutdown   uint64 `json:"shutdown"`
	NoExporter uint64 `json:"noExporter"`
	Overflow   uint64 `json:"overflow"`
	Drain      uint64 `json:"drain"`
	NotPublic  uint64 `json:"notPublic"`
	// BlockTimeout and RetryExhausted are the drops of an exporter, see [ReasonBlockTimeout] and
	// [ReasonRetryExhausted].
	BlockTimeout   uint64 `json:"blockTimeout"`
	RetryExhausted uint64 `json:"retryExhausted"`
}

// Total is the sum of every reason.
func (d Drops) Total() uint64 {
	return d.QueueFull + d.Shutdown + d.NoExporter + d.Overflow + d.Drain + d.NotPublic + d.BlockTimeout +
		d.RetryExhausted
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
	Dropped   Drops      `json:"dropped"`
	// Queued is everything the relay still owes the exporter: the events handed to it that are neither exported nor
	// dropped. It is memory the relay holds. It can be above the limit of the queue of the exporter, because it
	// counts the events on their way to that queue too (see Waiting).
	Queued uint64 `json:"queued"`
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

// UsageStatus is the state of the per-flag usage counters.
type UsageStatus struct {
	// Flags is the number of flags that have a counter, Pending the number of them that hold a count the next window
	// will report.
	Flags   int `json:"flags"`
	Pending int `json:"pending"`
	// Windows is the number of windows that ended. Queued is the number of usage records the exporters took, Deferred
	// the number they refused (their counts are carried into the next window).
	Windows  int64 `json:"windows"`
	Queued   int64 `json:"queued"`
	Deferred int64 `json:"deferred"`
}

// StatusReader is implemented by [Dispatcher], [Notifications] and [Runtime].
type StatusReader interface {
	Status() Status
}
