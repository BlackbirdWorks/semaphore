package adaptermetric_test

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
)

// The help texts of the series of the event accelerator.
const (
	acceleratorMessagesHelp = "Messages of the event accelerator queue by result (matched: a flag set file or a " +
		"flag file changed, skipped: nothing to poll for, malformed: not an S3 event notification)."
	acceleratorPollsHelp = "Requests of a poll made by the event accelerator, by result (requested: the change " +
		"source was asked, unneeded: it turned it down: it had looked already, or it was waiting after failed passes)."
	acceleratorErrorsHelp = "Receives from the event accelerator queue that failed; the polling of the flag set files " +
		"is not affected."
	acceleratorDeletesHelp = "Deletes of messages from the event accelerator queue that failed; the messages come " +
		"back after the visibility timeout and the polling of the flag set files is not affected."
	acceleratorRestartsHelp = "Times the event accelerator started again after a failure inside it (a panic); the " +
		"polling of the flag set files is not affected."
	acceleratorUpHelp = "1 while the event accelerator queue answers (listening or degraded), 0 otherwise; the " +
		"relay is ready either way."
)

func TestNewEventAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		status eventaccel.Status
	}{
		{
			name: "a queue that answers",
			status: eventaccel.Status{
				State: eventaccel.StateListening, MinInterval: 10 * time.Second,
				Messages: map[string]uint64{"matched": 3, "skipped": 7, "malformed": 1},
				Polls:    map[string]uint64{"requested": 2, "unneeded": 1},
			},
			want: `
# HELP semaphore_flagsource_events_messages_total ` + acceleratorMessagesHelp + `
# TYPE semaphore_flagsource_events_messages_total counter
semaphore_flagsource_events_messages_total{connection="control",result="malformed"} 1
semaphore_flagsource_events_messages_total{connection="control",result="matched"} 3
semaphore_flagsource_events_messages_total{connection="control",result="skipped"} 7
# HELP semaphore_flagsource_events_polls_total ` + acceleratorPollsHelp + `
# TYPE semaphore_flagsource_events_polls_total counter
semaphore_flagsource_events_polls_total{connection="control",result="requested"} 2
semaphore_flagsource_events_polls_total{connection="control",result="unneeded"} 1
# HELP semaphore_flagsource_events_receive_errors_total ` + acceleratorErrorsHelp + `
# TYPE semaphore_flagsource_events_receive_errors_total counter
semaphore_flagsource_events_receive_errors_total{connection="control"} 0
# HELP semaphore_flagsource_events_delete_errors_total ` + acceleratorDeletesHelp + `
# TYPE semaphore_flagsource_events_delete_errors_total counter
semaphore_flagsource_events_delete_errors_total{connection="control"} 0
# HELP semaphore_flagsource_events_restarts_total ` + acceleratorRestartsHelp + `
# TYPE semaphore_flagsource_events_restarts_total counter
semaphore_flagsource_events_restarts_total{connection="control"} 0
# HELP semaphore_flagsource_events_up ` + acceleratorUpHelp + `
# TYPE semaphore_flagsource_events_up gauge
semaphore_flagsource_events_up{connection="control"} 1
`,
		},
		{
			name: "a queue that does not answer",
			status: eventaccel.Status{
				State: eventaccel.StateUnreachable, ReceiveErrors: 4, MinInterval: 10 * time.Second,
			},
			want: `
# HELP semaphore_flagsource_events_messages_total ` + acceleratorMessagesHelp + `
# TYPE semaphore_flagsource_events_messages_total counter
semaphore_flagsource_events_messages_total{connection="control",result="malformed"} 0
semaphore_flagsource_events_messages_total{connection="control",result="matched"} 0
semaphore_flagsource_events_messages_total{connection="control",result="skipped"} 0
# HELP semaphore_flagsource_events_polls_total ` + acceleratorPollsHelp + `
# TYPE semaphore_flagsource_events_polls_total counter
semaphore_flagsource_events_polls_total{connection="control",result="requested"} 0
semaphore_flagsource_events_polls_total{connection="control",result="unneeded"} 0
# HELP semaphore_flagsource_events_receive_errors_total ` + acceleratorErrorsHelp + `
# TYPE semaphore_flagsource_events_receive_errors_total counter
semaphore_flagsource_events_receive_errors_total{connection="control"} 4
# HELP semaphore_flagsource_events_delete_errors_total ` + acceleratorDeletesHelp + `
# TYPE semaphore_flagsource_events_delete_errors_total counter
semaphore_flagsource_events_delete_errors_total{connection="control"} 0
# HELP semaphore_flagsource_events_restarts_total ` + acceleratorRestartsHelp + `
# TYPE semaphore_flagsource_events_restarts_total counter
semaphore_flagsource_events_restarts_total{connection="control"} 0
# HELP semaphore_flagsource_events_up ` + acceleratorUpHelp + `
# TYPE semaphore_flagsource_events_up gauge
semaphore_flagsource_events_up{connection="control"} 0
`,
		},
		{
			name: "a queue that answers but does not delete",
			status: eventaccel.Status{
				State: eventaccel.StateDegraded, DeleteErrors: 5, MinInterval: 10 * time.Second,
			},
			want: `
# HELP semaphore_flagsource_events_messages_total ` + acceleratorMessagesHelp + `
# TYPE semaphore_flagsource_events_messages_total counter
semaphore_flagsource_events_messages_total{connection="control",result="malformed"} 0
semaphore_flagsource_events_messages_total{connection="control",result="matched"} 0
semaphore_flagsource_events_messages_total{connection="control",result="skipped"} 0
# HELP semaphore_flagsource_events_polls_total ` + acceleratorPollsHelp + `
# TYPE semaphore_flagsource_events_polls_total counter
semaphore_flagsource_events_polls_total{connection="control",result="requested"} 0
semaphore_flagsource_events_polls_total{connection="control",result="unneeded"} 0
# HELP semaphore_flagsource_events_receive_errors_total ` + acceleratorErrorsHelp + `
# TYPE semaphore_flagsource_events_receive_errors_total counter
semaphore_flagsource_events_receive_errors_total{connection="control"} 0
# HELP semaphore_flagsource_events_delete_errors_total ` + acceleratorDeletesHelp + `
# TYPE semaphore_flagsource_events_delete_errors_total counter
semaphore_flagsource_events_delete_errors_total{connection="control"} 5
# HELP semaphore_flagsource_events_restarts_total ` + acceleratorRestartsHelp + `
# TYPE semaphore_flagsource_events_restarts_total counter
semaphore_flagsource_events_restarts_total{connection="control"} 0
# HELP semaphore_flagsource_events_up ` + acceleratorUpHelp + `
# TYPE semaphore_flagsource_events_up gauge
semaphore_flagsource_events_up{connection="control"} 1
`,
		},
		{
			name: "an accelerator that restarts after a panic",
			status: eventaccel.Status{
				State: eventaccel.StateRestarting, Restarts: 2, MinInterval: 10 * time.Second,
			},
			want: `
# HELP semaphore_flagsource_events_messages_total ` + acceleratorMessagesHelp + `
# TYPE semaphore_flagsource_events_messages_total counter
semaphore_flagsource_events_messages_total{connection="control",result="malformed"} 0
semaphore_flagsource_events_messages_total{connection="control",result="matched"} 0
semaphore_flagsource_events_messages_total{connection="control",result="skipped"} 0
# HELP semaphore_flagsource_events_polls_total ` + acceleratorPollsHelp + `
# TYPE semaphore_flagsource_events_polls_total counter
semaphore_flagsource_events_polls_total{connection="control",result="requested"} 0
semaphore_flagsource_events_polls_total{connection="control",result="unneeded"} 0
# HELP semaphore_flagsource_events_receive_errors_total ` + acceleratorErrorsHelp + `
# TYPE semaphore_flagsource_events_receive_errors_total counter
semaphore_flagsource_events_receive_errors_total{connection="control"} 0
# HELP semaphore_flagsource_events_delete_errors_total ` + acceleratorDeletesHelp + `
# TYPE semaphore_flagsource_events_delete_errors_total counter
semaphore_flagsource_events_delete_errors_total{connection="control"} 0
# HELP semaphore_flagsource_events_restarts_total ` + acceleratorRestartsHelp + `
# TYPE semaphore_flagsource_events_restarts_total counter
semaphore_flagsource_events_restarts_total{connection="control"} 2
# HELP semaphore_flagsource_events_up ` + acceleratorUpHelp + `
# TYPE semaphore_flagsource_events_up gauge
semaphore_flagsource_events_up{connection="control"} 0
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			_, err := adaptermetric.NewEventAccelerator(reg, "control", func() eventaccel.Status { return tt.status })
			require.NoError(t, err)

			require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(tt.want)))
		})
	}
}
