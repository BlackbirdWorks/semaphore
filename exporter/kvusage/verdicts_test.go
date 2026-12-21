package kvusage_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

// answer is what the fake store replies to the n-th send (1 is the first) of the chunk of one block of 500 flags; the
// bool is false when the store just commits it.
type answer func(n int, ops []kvusage.Op) (kvusage.TxResult, bool)

// blockOf is the block of 500 flags (flag-00000 to flag-00499 is block 0) that a transaction writes. The chunks of a
// resend are cut again from what is still owed, so the block, not the marker number, names a chunk.
func blockOf(ops []kvusage.Op) int {
	for i := range ops {
		if ops[i].Kind != kvusage.OpHIncrBy {
			continue
		}

		var num int

		//nolint:errcheck // test fake parses controlled numeric fixture
		_, _ = fmt.Sscanf(ops[i].Field, "flag-%d", &num)

		return num / kvusage.FlagsPerTransaction
	}

	return -1
}

func queueRefusal(code string) answer {
	return func(_ int, ops []kvusage.Op) (kvusage.TxResult, bool) {
		errs := make([]error, len(ops))
		for i := range errs {
			errs[i] = kvusage.NewServerError(code, code+" refused")
		}

		return kvusage.TxResult{
			ExecErr: kvusage.NewServerError(
				"EXECABORT",
				"EXECABORT Transaction discarded because of previous errors.",
			),
			QueueErrs: errs,
		}, true
	}
}

// onlyFirst answers the first send and commits every later one.
func onlyFirst(first answer) answer {
	return func(n int, ops []kvusage.Op) (kvusage.TxResult, bool) {
		if n > 1 {
			return kvusage.TxResult{}, false
		}

		return first(n, ops)
	}
}

// onFirstTwo answers the first two sends and commits every later one.
func onFirstTwo(both answer) answer {
	return func(n int, ops []kvusage.Op) (kvusage.TxResult, bool) {
		if n > 2 {
			return kvusage.TxResult{}, false
		}

		return both(n, ops)
	}
}

func execLoading(int, []kvusage.Op) (kvusage.TxResult, bool) {
	return kvusage.TxResult{ExecErr: kvusage.NewServerError("LOADING", "LOADING")}, true
}

func (c *fakeClient) lostAnswer(applied bool) answer {
	return func(_ int, ops []kvusage.Op) (kvusage.TxResult, bool) {
		if applied {
			c.apply(ops)
		}

		return kvusage.TxResult{ExecErr: errConnLost}, true
	}
}

// refusedFirstCommand is a chunk that commits but whose first command (the first flag, 1 count when it is flag 1000)
// the server refuses with WRONGTYPE: the other commands run, the marker is written.
func (c *fakeClient) refusedFirstCommand(_ int, ops []kvusage.Op) (kvusage.TxResult, bool) {
	c.apply(ops[1:])

	elems := make([]error, len(ops))
	elems[0] = kvusage.NewServerError("WRONGTYPE", "WRONGTYPE")

	return kvusage.TxResult{ExecElems: elems}, true
}

func script(client *fakeClient, plan map[int]answer, calls map[int]int) {
	var mu sync.Mutex

	client.execFn = func(ops []kvusage.Op) kvusage.TxResult {
		mu.Lock()
		defer mu.Unlock()

		block := blockOf(ops)
		calls[block]++

		if step, ok := plan[block]; ok {
			if res, answered := step(calls[block], ops); answered {
				return res
			}
		}

		client.apply(ops)

		return kvusage.TxResult{ExecElems: make([]error, len(ops))}
	}
}

// TestEngine_Export_ChunkVerdicts: every transaction of a flush ends in exactly one of three states, whatever answers
// the other transactions of its flag set get. Applied: counted in the store, never sent again. Dropped for good: not
// in the store, counted once in Dropped, never sent again, even when the same flag set is sent again for another
// chunk or in the next flush. Owed: sent again, not counted as dropped.
func TestEngine_Export_ChunkVerdicts(t *testing.T) {
	t.Parallel()

	const (
		blockSums = 1_500 // 500 flags of counts 1 to 5 in turn
		errAny    = "ERR"
	)

	type row struct {
		plan             func(c *fakeClient) map[int]answer
		wantCalls        map[int]int
		name             string
		wantFlushFails   []bool
		wantAbsent       []int
		flags            int
		wantDropped      int64
		wantFlag1000Lost bool
	}

	tests := []row{
		{
			name:  "the reviewer's case: chunk 1 always refused with ERR, chunk 2 answers LOADING once",
			flags: 1_200,
			plan: func(*fakeClient) map[int]answer {
				return map[int]answer{1: queueRefusal(errAny), 2: onlyFirst(execLoading)}
			},
			wantFlushFails: []bool{false},
			wantAbsent:     []int{1},
			wantDropped:    blockSums,
			wantCalls:      map[int]int{0: 1, 1: 1, 2: 2},
		},
		{
			name:  "a refusal that would pass on a second try is not sent again while chunk 2 is retried",
			flags: 1_200,
			plan: func(*fakeClient) map[int]answer {
				return map[int]answer{1: onlyFirst(queueRefusal(errAny)), 2: onlyFirst(execLoading)}
			},
			wantFlushFails: []bool{false},
			wantAbsent:     []int{1},
			wantDropped:    blockSums,
			wantCalls:      map[int]int{0: 1, 1: 1, 2: 2},
		},
		{
			name:  "a refusal is not sent again in the next flush either",
			flags: 1_200,
			plan: func(*fakeClient) map[int]answer {
				return map[int]answer{
					1: onlyFirst(queueRefusal("NOPERM")),
					2: onFirstTwo(execLoading),
				}
			},
			wantFlushFails: []bool{true, false},
			wantAbsent:     []int{1},
			wantDropped:    blockSums,
			wantCalls:      map[int]int{0: 1, 1: 1, 2: 3},
		},
		{
			name:  "a refusal of a chunk that is the only one owed again ends the flush",
			flags: 1_200,
			plan: func(*fakeClient) map[int]answer {
				return map[int]answer{0: queueRefusal("WRONGTYPE")}
			},
			wantFlushFails: []bool{false},
			wantAbsent:     []int{0},
			wantDropped:    blockSums,
			wantCalls:      map[int]int{0: 1, 1: 1, 2: 1},
		},
		{
			name:  "mixed verdicts in one trip of eight",
			flags: 4_000,
			plan: func(client *fakeClient) map[int]answer {
				return map[int]answer{
					1: queueRefusal(errAny),
					2: client.refusedFirstCommand,
					3: onlyFirst(execLoading),
					4: onlyFirst(client.lostAnswer(true)),
					5: queueRefusal("NOPERM"),
					6: onlyFirst(client.lostAnswer(false)),
				}
			},
			wantFlushFails:   []bool{false},
			wantAbsent:       []int{1, 5},
			wantFlag1000Lost: true,
			wantDropped:      2*blockSums + 1,
			wantCalls:        map[int]int{0: 1, 1: 1, 2: 1, 3: 2, 4: 1, 5: 1, 6: 2, 7: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
			calls := map[int]int{}
			client := newFakeClient()
			script(client, tt.plan(client), calls)

			events := asEvents(flagEvents(now, 0, tt.flags)...)
			eng := kvusage.New()
			cfg := testConfig(client, now)

			for i, wantFail := range tt.wantFlushFails {
				err := eng.Export(t.Context(), cfg, events)
				if wantFail {
					require.ErrorIs(t, err, errFakeBatch, "flush %d", i+1)

					continue
				}

				require.NoError(t, err, "flush %d", i+1)
			}

			skip := []int{}

			for _, block := range tt.wantAbsent {
				for i := block * kvusage.FlagsPerTransaction; i < min((block+1)*kvusage.FlagsPerTransaction, tt.flags); i++ {
					skip = append(skip, i)
				}
			}

			if tt.wantFlag1000Lost {
				skip = append(skip, 1_000)
			}

			assert.Equal(t, wantCounts(tt.flags, skip...), counted(t, client))
			assert.Equal(t, tt.wantDropped, eng.Dropped())
			assert.Equal(t, tt.wantCalls, calls)
			assert.Zero(t, eng.Remembered())
		})
	}
}
