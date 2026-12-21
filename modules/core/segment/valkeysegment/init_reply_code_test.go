package valkeysegment_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const nameSMIsMember = "SMISMEMBER"

// TestInitKeepsTheCodeOfTheRefusingReply is the class of a refused Init probe: the error matches ErrServer and
// carries the code word of the reply of the store as a ReplyError, whatever steps the library wrapped around it.
func TestInitKeepsTheCodeOfTheRefusingReply(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		command  string
		raw      string
		want     valkeysegment.ReplyError
		snapshot bool
	}{
		{
			name: "SSCAN NOPERM", command: nameSScan, snapshot: true, want: "NOPERM",
			raw: "-NOPERM this user has no permissions to run the 'sscan' command\r\n",
		},
		{name: "GET WRONGTYPE", command: nameGet, snapshot: true, want: "WRONGTYPE",
			raw: "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"},
		{name: "GET LOADING", command: nameGet, snapshot: true, want: "LOADING",
			raw: "-LOADING the dataset is loading into memory\r\n"},
		{
			name: "SMISMEMBER NOPERM", command: nameSMIsMember, want: "NOPERM",
			raw: "-NOPERM this user has no permissions to run the 'smismember' command\r\n",
		},
		{name: "SMISMEMBER MOVED", command: nameSMIsMember, want: "MOVED", raw: "-MOVED 3999 127.0.0.1:6381\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, idAlice)
			srv.refuseWith(tt.command, tt.raw)

			prov := newProvider(t, srv, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{
					snapAlpha: {Key: snapSetKey, VersionKey: snapVerKey, Snapshot: tt.snapshot},
				},
				Timeout:  callTimeout,
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			})

			err := prov.Init(context.Background())

			require.ErrorIs(t, err, valkeysegment.ErrInit)
			require.ErrorIs(t, err, valkeysegment.ErrServer)

			var reply valkeysegment.ReplyError

			require.ErrorAs(t, err, &reply)
			assert.Equal(t, tt.want, reply)
		})
	}
}
