package events_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// Steps the managers and the exporters of the tests record.
const (
	stepStop  = "stop"
	stepClose = "close"
)

// plainManager is a manager with the minimum of [events.EventManager]: QueueEvents adds one by one and it drops
// nothing.
type plainManager struct {
	exporter.NoDrops

	added []events.Event
	mu    sync.Mutex
}

func (p *plainManager) AddEvent(event events.Event) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.added = append(p.added, event)
}

func (p *plainManager) QueueEvents(batch []events.Event) { exporter.AddEach(p, batch) }

func (*plainManager) Start()                     {}
func (*plainManager) Stop(context.Context) error { return nil }

func (p *plainManager) keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]string, 0, len(p.added))
	for _, event := range p.added {
		out = append(out, event.GetKey())
	}

	slices.Sort(out)

	return out
}

// closerExporter is an engine exporter that holds a resource.
type closerExporter struct {
	log *orderLog
	err error
}

func (closerExporter) IsBulk() bool { return true }

func (closerExporter) Export(context.Context, []exporter.ExportableEvent) error {
	return nil
}

func (c closerExporter) Close() error {
	c.log.add(stepClose)

	return c.err
}

// loggingManager records when it is stopped.
type loggingManager struct {
	exporter.NoDrops

	log *orderLog
}

func (*loggingManager) AddEvent(events.Event)      {}
func (*loggingManager) QueueEvents([]events.Event) {}
func (*loggingManager) Start()                     {}
func (l *loggingManager) Stop(context.Context) error {
	l.log.add(stepStop)

	return nil
}

type orderLog struct {
	order []string
	mu    sync.Mutex
}

func (o *orderLog) add(entry string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.order = append(o.order, entry)
}

func (o *orderLog) get() []string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return slices.Clone(o.order)
}

// An exporter gets its events from its manager the way the manager takes them: in batches by QueueEvents, which a
// plain manager implements one by one with AddEvent, and the drops of the manager are read from DroppedEvents.
func TestDispatcher_ManagerShapes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		manager     func() (events.EventManager, func() []string)
		name        string
		wantKeys    []string
		wantDropped uint64
	}{
		{
			name: "a manager with QueueEvents gets the events in batches and tells its drops",
			manager: func() (events.EventManager, func() []string) {
				mgr := &fakeManager{signal: make(chan struct{}, 8)}
				mgr.dropped.Store(3)

				return mgr, func() []string { return keys(mgr.got()) }
			},
			wantKeys:    []string{"1", "2", "3"},
			wantDropped: 3,
		},
		{
			name: "a manager that queues one by one gets them one by one",
			manager: func() (events.EventManager, func() []string) {
				mgr := &plainManager{}

				return mgr, mgr.keys
			},
			wantKeys:    []string{"1", "2", "3"},
			wantDropped: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mgr, received := tt.manager()
			disp := events.NewDispatcher(&events.DispatcherConfig{
				NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr },
			})

			require.NoError(t, disp.Start(context.Background()))

			_, err := disp.Apply(context.Background(), defs("a"))
			require.NoError(t, err)

			for _, key := range []string{"1", "2", "3"} {
				require.True(t, disp.Collect(&exporter.FeatureEvent{
					Key:          key,
					Kind:         "",
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Variation:    "",
					Value:        nil,
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				}))
			}

			_, err = disp.Shutdown(context.Background())
			require.NoError(t, err)

			status := disp.Status()

			require.Len(t, status.Exporters, 1)
			assert.Equal(t, tt.wantKeys, received())
			assert.Equal(t, tt.wantDropped, status.Exporters[0].Dropped.Overflow)
			assert.Equal(t, events.StateStopped, status.Exporters[0].State)
			assert.Equal(t, uint64(3), status.Exporters[0].Handed)
		})
	}
}

// An exporter that holds resources is closed once its manager stopped (which flushes it), and an exporter without any
// is left alone.
func TestDispatcher_ExporterCloseFollowsTheFinalFlush(t *testing.T) {
	t.Parallel()

	tests := []struct {
		exporter  func(log *orderLog) (exporter.Exporter, io.Closer)
		name      string
		wantLog   string
		wantOrder []string
	}{
		{
			name: "an exporter with a Close", wantOrder: []string{stepStop, stepClose},
			exporter: func(log *orderLog) (exporter.Exporter, io.Closer) {
				return closerExporter{log: log}, closerExporter{log: log}
			},
		},
		{
			name: "a Close that fails is logged by its class", wantOrder: []string{stepStop, stepClose},
			exporter: func(log *orderLog) (exporter.Exporter, io.Closer) {
				both := closerExporter{log: log, err: errRemote}

				return both, both
			},
			wantLog: "closing the exporter failed",
		},
		{
			name: "an exporter without one", wantOrder: []string{stepStop},
			exporter: func(*orderLog) (exporter.Exporter, io.Closer) { return echoExporter{}, nil },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			log := &orderLog{}
			logs := &syncBuffer{}
			disp := events.NewDispatcher(&events.DispatcherConfig{
				Logger: slog.New(slog.NewTextHandler(logs, nil)),
				NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager {
					return &loggingManager{log: log}
				},
			})

			require.NoError(t, disp.Start(context.Background()))

			exp, closer := tt.exporter(log)
			def := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: exp,
				Closer:   closer,
				Config: exporter.Config{
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxEventInMemory: 0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})

			_, err := disp.Apply(context.Background(), []events.ExporterDef{def})
			require.NoError(t, err)

			_, err = disp.Shutdown(context.Background())
			require.NoError(t, err)

			assert.Equal(t, tt.wantOrder, log.get())

			if tt.wantLog == "" {
				assert.NotContains(t, logs.String(), "closing the exporter failed")
			} else {
				assert.Contains(t, logs.String(), tt.wantLog)
				assert.NotContains(t, logs.String(), errRemote.Error(), "only the class is logged")
			}
		})
	}
}

// Every event that a Collect hands over is accounted for when Shutdown returns, whatever the moment of the Shutdown:
// the manager has it, or it is counted as dropped. A Collect that was between its check and its send is waited for,
// so nothing enters the queue after the workers drained it.
func TestDispatcher_ShutdownAccountsForEveryCollect(t *testing.T) {
	t.Parallel()

	const (
		collectors = 8
		perCollect = 500
		sentTotal  = collectors * perCollect
		startAfter = 100
	)

	mgr := &fakeManager{signal: make(chan struct{}, sentTotal)}
	disp := events.NewDispatcher(&events.DispatcherConfig{
		NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr },
	})

	require.NoError(t, disp.Start(context.Background()))

	_, err := disp.Apply(context.Background(), defs("a"))
	require.NoError(t, err)

	started := make(chan struct{}, collectors)

	var wg sync.WaitGroup

	for range collectors {
		wg.Go(func() {
			for idx := range perCollect {
				if idx == startAfter {
					started <- struct{}{}
				}

				disp.Collect(&exporter.FeatureEvent{
					Key:          "k",
					Kind:         "",
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Variation:    "",
					Value:        nil,
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				})
			}
		})
	}

	// the shutdown comes while the collectors are still sending
	<-started

	_, err = disp.Shutdown(context.Background())
	require.NoError(t, err)

	wg.Wait()

	status := disp.Status()
	accounted := uint64(len(mgr.got())) + status.Queue.Dropped.Total()

	assert.Equal(t, uint64(sentTotal), accounted)
	assert.Equal(t, status.Queue.Accepted, status.Exporters[0].Handed, "what the queue accepted reached the exporter")
	assert.Equal(t, 0, status.Queue.Length, "nothing is left in the queue")
}

// syncBuffer is a log sink that several goroutines can write.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	got, err := s.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.buf.String()
}
