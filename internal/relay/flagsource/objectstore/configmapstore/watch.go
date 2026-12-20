package configmapstore

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The states of a watch ([WatchStatus.State]). The set is closed.
const (
	// WatchStarting is the state before the first stream is open.
	WatchStarting = "starting"
	// WatchWatching is the state of an open stream: a change of the ConfigMap is told at once.
	WatchWatching = "watching"
	// WatchRetrying is the state after a stream that failed or could not be opened (the API server is down, or a
	// network fault): the watch opens it again after a pause that grows, and the polling goes on meanwhile.
	WatchRetrying = "retrying"
	// WatchPollingOnly is the state of a watch that the API server refuses (403 or 401: the role has no watch verb):
	// the polling alone finds the changes. The watch tries again at long intervals, in case the role is fixed.
	WatchPollingOnly = "polling-only"
	// WatchOff is the state of a connection whose watch is turned off (watch: false): the polling alone finds changes.
	WatchOff = "off"
	// WatchStopped is the state of a watch that ended with its context or with the store.
	WatchStopped = "stopped"
)

// The reasons of a state ([WatchStatus.Reason]). The set is closed; none holds an address or a message of the server.
const (
	// WatchReasonForbidden is the answer 403 to the watch.
	WatchReasonForbidden = "forbidden"
	// WatchReasonUnauthorized is the answer 401 to the watch.
	WatchReasonUnauthorized = "unauthorized"
	// WatchReasonUnavailable is every other failure: the API server or the network.
	WatchReasonUnavailable = "unavailable"
)

// Timing of the watch.
const (
	// watchBase is the pause between two streams (grown after failures); the resume of a stream is never faster, so a
	// server that closes every stream at once is not asked in a loop.
	watchBase = time.Second
	// watchResetAfter is the number of failed streams in a row after which the next one starts at the current state.
	watchResetAfter = 3
	// watchMaxPause caps the pause after failures.
	watchMaxPause = time.Minute
	// watchDeniedPause is the pause between two attempts that the API server refuses: a role is rarely fixed while the
	// relay runs, so one request in this time is the whole cost.
	watchDeniedPause = 5 * time.Minute
	// watchFloor is the share of a pause that the jitter never takes.
	watchFloor = 0.5
	// watchSpan and watchSpread: the server closes a stream after watchSpan plus up to watchSpread seconds, so that
	// the streams of many relays do not end together.
	watchSpan   = 300
	watchSpread = 300
)

// staleLimit is the number of reads in a row, of the same ConfigMap, that must all be older than the last one applied
// before the store believes that the cluster really went back (an etcd restore) and applies them.
const staleLimit = 3

// ErrStaleRead is the cause of a read that answered an older version of the same ConfigMap (same uid, a lower
// resourceVersion) than the last one applied: the last good state is kept and the read is tried again.
var ErrStaleRead = errors.New("objectstore: the ConfigMap read is older than the last one applied")

// errWatchEvent is the cause of a stream that the server ended with an error event.
var errWatchEvent = errors.New("kubernetes watch: the server sent an error event")

// WatchStatus is what the watch of a store says about itself, for /info. It holds no address, no credential and no
// content of the ConfigMap.
type WatchStatus struct {
	// Since is the time of the last change of State.
	Since time.Time `json:"since,omitzero"`
	// State is one of the Watch constants.
	State string `json:"state"`
	// Reason says why the watch does not watch: one of the WatchReason constants; empty while it watches.
	Reason string `json:"reason,omitempty"`
	// Events counts the changes that asked for a pass of the polling (an event that the last read already holds does
	// not count).
	Events uint64 `json:"events"`
	// Streams counts the streams that were opened, the first one included.
	Streams uint64 `json:"streams"`
	// StaleReads counts the reads that were refused because the API server answered an older version of the same
	// ConfigMap than the last one applied (see [ErrStaleRead]).
	StaleReads uint64 `json:"staleReads"`
}

// watchState is the shared status of the watch of a store, and the resourceVersion of its last read.
type watchState struct {
	read   string
	uid    string
	status WatchStatus
	// lower counts the reads in a row that were older than the last one applied.
	lower int
	// ended counts the reads that ended; applied is its value when the read that set read ended.
	ended, applied int
	mu             sync.Mutex
}

// watcher is one run of [Store.Watch].
type watcher struct {
	store   *Store
	changed func()
	log     *slog.Logger
	// version is the resourceVersion of the last event of the stream, where the next one resumes; empty starts at the
	// current state.
	version  string
	failures int
	// warned tells that the outage in progress has been said in the log.
	warned bool
}

// outcome is how one stream ended.
type outcome struct {
	err error
	// denied is the reason of an answer that refused the watch, empty otherwise.
	denied string
	// progress tells that the stream gave at least one event: it worked.
	progress bool
}

// event is the part of a watch event that the store reads: the type, and of the object the version (or, for an error,
// the status). A ConfigMap's data is skipped, never held.
type event struct {
	Type   string `json:"type"`
	Object struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Code int `json:"code"`
	} `json:"object"`
}

func (w *watchState) set(state, reason string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.status.State == state && w.status.Reason == reason {
		return false
	}

	w.status.State, w.status.Reason, w.status.Since = state, reason, clock.Now()

	return true
}

func (w *watchState) snapshot() WatchStatus {
	w.mu.Lock()
	defer w.mu.Unlock()

	snapshot := w.status
	if snapshot.State == "" {
		snapshot.State = WatchStarting
	}

	return snapshot
}

// began is called when a read starts: it returns the number of reads that have ended, to tell later whether another
// read ended before this one began.
func (w *watchState) began() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.ended
}

// admit decides whether a read is the newest state or goes back, and remembers it when it is taken.
//
// A read that began before the read that is remembered had ended overlapped it. If it answers another object (another
// uid) or a lower version of the same one, it is the slow answer of an earlier request, for example of a ConfigMap
// that has been deleted and made again since: it is refused as stale and remembers nothing, and it never counts toward
// staleLimit, so that concurrent laggards cannot force a go-back.
//
// A read that began after the remembered one had ended: another uid is a new object (deleted and made again), always
// taken. A version that is no number, or not lower, is taken. A lower number of the same object is refused, until
// staleLimit such reads in a row say it: the cluster went back, so the read is taken.
//
// It returns whether the read is taken, and whether the cluster went back (the caller warns once).
func (w *watchState) admit(uid, version string, began int) (bool, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.ended++

	first := w.read == ""
	overlapped := began < w.applied
	sameObject := uid == w.uid

	switch {
	case first:
	case overlapped && (!sameObject || (!newer(version, w.read) && version != w.read)):
		w.status.StaleReads++

		return false, false
	case !sameObject, newer(version, w.read), version == w.read:
	default:
		w.lower++

		if w.lower < staleLimit {
			w.status.StaleReads++

			return false, false
		}

		w.read, w.lower, w.applied = version, 0, w.ended

		return true, true
	}

	w.uid, w.read, w.lower, w.applied = uid, version, 0, w.ended

	return true, false
}

// news tells whether an event of that resourceVersion is newer than the last read, and counts it when it is.
func (w *watchState) news(version string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	if !newer(version, w.read) {
		return false
	}

	w.status.Events++

	return true
}

func (w *watchState) opened() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.status.Streams++
}

// newer tells whether the resourceVersion next is later than prev. The version is opaque to a client, but the API
// server of every distribution counts it: when both are numbers the greater one is later, and otherwise any other
// value is taken as later (a pass reads the whole ConfigMap again, so a wrong guess costs one read).
func newer(next, prev string) bool {
	if prev == "" {
		return true
	}

	later, errNext := strconv.ParseUint(next, 10, 64)
	earlier, errPrev := strconv.ParseUint(prev, 10, 64)

	if errNext != nil || errPrev != nil {
		return next != prev
	}

	return later > earlier
}

// WatchStatus returns the state of the watch; [WatchStarting] before [Store.Watch] ran.
func (s *Store) WatchStatus() WatchStatus { return s.state.snapshot() }

// Watch follows the ConfigMap and calls changed, without waiting for it, each time that the ConfigMap has a state that
// the last read of the store does not hold: the owner answers with a pass of its polling, so a change counts at once
// instead of at the next poll. It returns when ctx ends or the store is closed (so it is run in a goroutine of the
// owner, which waits for it), and never before.
//
// The watch is a hint and carries no state: the pass reads the whole ConfigMap, always the newest, so an event that
// arrives late, twice or out of order cannot put an older state in place, and the poll stays the safety net. It uses
// one stream on the field selector metadata.name=<ConfigMap>, which needs the watch verb on that one ConfigMap (and no
// list). The stream resumes from the resourceVersion of the last event or bookmark, so no change is missed across a
// reconnect; an expired version (410 Gone) starts again from the current state, which is told as one event. A failure
// is retried after a pause that grows with the failures, with jitter, and is never an error of the store: the polling
// goes on. A refused watch (403) is one warning, a state in [WatchStatus], and a retry every few minutes.
//
// The context carries the logger ([logctx.From]). Every stream is the work of a background span of its own.
func (s *Store) Watch(ctx context.Context, changed func()) {
	ctx, stop := s.beginWatch(ctx)
	if ctx == nil {
		return
	}

	defer stop()

	w := &watcher{store: s, changed: changed, log: logctx.From(ctx)}

	for ctx.Err() == nil {
		out := w.guardedStream(ctx)
		if ctx.Err() != nil {
			break
		}

		if s.wait(ctx, w.pause(ctx, out), nil) != nil {
			break
		}
	}

	s.state.set(WatchStopped, "")
}

// beginWatch registers the watch with the store, so that Close ends it. It returns a nil context for a store that is
// closed already.
func (s *Store) beginWatch(ctx context.Context) (context.Context, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, nil
	}

	ctx, cancel := context.WithCancel(ctx)
	id := s.nextWatch
	s.nextWatch++
	s.watches[id] = cancel

	return ctx, func() {
		cancel()
		s.mu.Lock()
		delete(s.watches, id)
		s.mu.Unlock()
	}
}

// guardedStream is [watcher.stream] under a recover: the unit of work of the loop is one stream. A panic is a failed
// stream (it is logged, and the pause that grows with the failures follows), so the watch goes on and the polling
// stays the safety net.
func (w *watcher) guardedStream(ctx context.Context) outcome {
	var out outcome

	perr := panicguard.Call(ctx, "watch stream", func() { out = w.stream(ctx) })
	if perr != nil {
		return outcome{err: perr}
	}

	return out
}

// stream opens one stream and reads it until it ends.
func (w *watcher) stream(ctx context.Context) outcome {
	store := w.store

	spanName, spanOpts := tracing.Background(tracing.ComponentFlagSource, "kubernetes watch")

	ctx, span := store.tracing.Tracer().Start(ctx, spanName, spanOpts...)
	defer span.End()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	query := store.client.Get().Namespace(store.namespace).Resource("configmaps").
		Param("watch", "true").Param("fieldSelector", "metadata.name="+store.name).
		Param("allowWatchBookmarks", "true").
		Param("timeoutSeconds", strconv.Itoa(watchSpan+int(store.rand()*watchSpread))).
		SetHeader("Accept", "application/json").MaxRetries(0)
	if w.version != "" {
		query = query.Param("resourceVersion", w.version)
	}

	body, err := query.Stream(ctx)
	if err != nil {
		return w.opened(err)
	}

	defer func() { errlog.Warn(ctx, "Close", body.Close()) }()

	store.state.opened()

	if store.state.set(WatchWatching, "") {
		w.log.LogAttrs(ctx, slog.LevelInfo, "the ConfigMap watch is open", store.where()...)
	}

	return w.read(ctx, jsontext.NewDecoder(body))
}

// opened classifies the failure to open a stream.
func (w *watcher) opened(err error) outcome {
	status, isStatus := errors.AsType[*apierrors.StatusError](err)
	if !isStatus {
		return outcome{err: err}
	}

	switch int(status.Status().Code) {
	case http.StatusForbidden:
		return outcome{err: err, denied: WatchReasonForbidden}
	case http.StatusUnauthorized:
		return outcome{err: err, denied: WatchReasonUnauthorized}
	case http.StatusGone:
		w.version = "" // a version the server does not keep: start at the current state, which is told as one event
	}

	return outcome{err: err}
}

// read follows the events of a stream until it ends.
func (w *watcher) read(ctx context.Context, dec *jsontext.Decoder) outcome {
	var out outcome

	for ctx.Err() == nil {
		var change event

		err := jsonv2.UnmarshalDecode(dec, &change, jsonkit.Lenient())
		if errors.Is(err, io.EOF) {
			return out // the server ended the stream: the usual end
		}

		if err != nil {
			out.err = err

			return out
		}

		switch change.Type {
		case "ADDED", "MODIFIED", "DELETED":
			out.progress = true

			w.take(change.Object.Metadata.ResourceVersion)
		case "BOOKMARK":
			out.progress = true

			w.advance(change.Object.Metadata.ResourceVersion)
		case "ERROR":
			return w.failed(&out, change.Object.Code)
		}
	}

	return out
}

// take applies an event of a change: the stream resumes after it, and the owner is told when it holds news.
func (w *watcher) take(version string) {
	w.advance(version)

	if w.store.state.news(version) {
		w.changed()
	}
}

// advance moves the point to resume from forward, never back: a late event of an older version does not.
func (w *watcher) advance(version string) {
	if version != "" && newer(version, w.version) {
		w.version = version
	}
}

// failed is the end of a stream by an error event, which carries a Status.
func (w *watcher) failed(out *outcome, code int) outcome {
	switch code {
	case http.StatusGone:
		w.version = "" // the version is too old: start at the current state, which is told as one event
	case http.StatusForbidden:
		out.denied = WatchReasonForbidden
	case http.StatusUnauthorized:
		out.denied = WatchReasonUnauthorized
	}

	if code != http.StatusGone {
		out.err = errWatchEvent
	}

	return *out
}

// pause is the time to wait before the next stream, and records the state the outcome leads to.
func (w *watcher) pause(ctx context.Context, out outcome) time.Duration {
	store := w.store

	if out.denied != "" {
		if store.state.set(WatchPollingOnly, out.denied) {
			w.log.LogAttrs(ctx, slog.LevelWarn,
				"the ConfigMap watch is refused: changes are found by the polling alone; "+
					"the role needs get and watch on the ConfigMap",
				append(store.where(), slog.String("reason", out.denied))...)
		}

		w.failures = 0

		denied := poller.Backoff{Base: watchDeniedPause, Max: watchDeniedPause, Floor: watchFloor, Rand: store.rand}

		return denied.Wait(1)
	}

	if out.err != nil && !out.progress {
		w.failures++

		if w.failures >= watchResetAfter {
			// the version may be one that the server will never reach (a restored etcd, a 504 "too large resource
			// version"): start again from the current state, as after a 410
			w.version = ""
		}

		// a stream that opens and ends in an error frame flips the state back and forth: one warning for the outage
		if store.state.set(WatchRetrying, WatchReasonUnavailable) && !w.warned {
			w.warned = true

			w.log.LogAttrs(ctx, slog.LevelWarn,
				"the ConfigMap watch is not available: changes are found by the polling until it is back",
				store.where()...)
		}
	} else {
		w.failures = 0
		w.warned = false
	}

	backoff := poller.Backoff{Base: watchBase, Max: watchMaxPause, Floor: watchFloor, Rand: store.rand}

	return backoff.Wait(max(w.failures, 1))
}

// where names the ConfigMap in a log line.
func (s *Store) where() []slog.Attr {
	return []slog.Attr{slog.String("namespace", s.namespace), slog.String("configMap", s.name)}
}

// wait is the pause between streams: the Wait of the config, a timer by default.
func (s *Store) wait(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	if s.pause != nil {
		return s.pause(ctx, d, wake)
	}

	err := poller.Wait(ctx, d, wake)
	if err != nil {
		return fmt.Errorf("watch pause: %w", err)
	}

	return nil
}

// rand is the jitter source of the watch.
func (s *Store) rand() float64 {
	if s.jitter != nil {
		return s.jitter()
	}

	return jitter.Fraction()
}
