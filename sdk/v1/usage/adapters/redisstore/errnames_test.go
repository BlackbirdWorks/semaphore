package redisstore_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Every name of a failure class that a user can write ([store] or [usage]) matches a real failure of the adapter.
func TestStore_ErrorNames(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		fail  func(t *testing.T) error
		names []error
	}{
		"unavailable": {
			fail: func(t *testing.T) error {
				t.Helper()

				// a server that drops the client, and keeps its port: a closed fake frees its port, which a server of
				// another test can take before the client has given up dialling it
				reader, err := redisstore.New(answerWith(t, ""))
				require.NoError(t, err)

				_, err = reader.LastUsed(t.Context(), "s", []string{"f"})

				return wrap(err)
			},
			names: []error{store.ErrUnavailable, usage.ErrUnavailable},
		},
		"replied": {
			fail: func(t *testing.T) error {
				t.Helper()

				server := newFake(t)
				reader, err := redisstore.New(server.client)
				require.NoError(t, err)

				server.store.InjectReply("NOPERM no access", 0)

				_, err = reader.LastUsed(t.Context(), "s", []string{"f"})

				return wrap(err)
			},
			names: []error{store.ErrReplied, usage.ErrReplied},
		},
		"unexpected reply": {
			fail: func(t *testing.T) error {
				t.Helper()

				reader, err := redisstore.New(answerWith(t, "*1\r\n*0\r\n"))
				require.NoError(t, err)

				_, err = reader.LastUsed(t.Context(), "s", []string{"f"})

				return wrap(err)
			},
			names: []error{store.ErrUnexpectedReply, usage.ErrUnexpectedReply},
		},
		"unknown granularity": {
			fail: func(t *testing.T) error {
				t.Helper()

				reader, _ := newStore(t)
				moment := day(nowDay-1, 9)

				_, err := reader.Counts(t.Context(), "s", store.Granularity(9), moment, moment.Add(time.Hour), nil)

				return wrap(err)
			},
			names: []error{store.ErrInvalidGranularity, usage.ErrInvalidGranularity},
		},
		"scan moved": {
			fail: func(t *testing.T) error {
				t.Helper()

				rig := newScanRig(t, map[string]int64{"p": 1, "q": 2, "c": 3}, func(rig *scanRig, call int) {
					rig.server.store.PutMember(rig.key, "z"+strconv.Itoa(call), 0)
				})

				_, err := rig.store.Scan(t.Context(), "s", time.Unix(100, 0),
					store.Page{Cursor: usagetestCursor(), Limit: 10})

				return wrap(err)
			},
			names: []error{store.ErrScanMoved, usage.ErrScanMoved},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := tt.fail(t)
			require.Error(t, err)

			for _, want := range tt.names {
				assert.ErrorIs(t, err, want)
			}
		})
	}
}

// wrap passes the error of a call under test on, wrapped, so that a table of calls can return it.
func wrap(err error) error {
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	return nil
}
