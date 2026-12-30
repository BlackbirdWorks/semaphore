package valkeysegment_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// An error reply of the store is never the answer "not a member": the lookup stays Unknown with the class Server, in
// every place where the reply can come (the command alone, the command queued in a transaction, EXEC), and the
// next call reads the store again. -READONLY and -LOADING matter for a failover and a restart of a replica: a read
// that gets one fails as Server, retryable at the next call, and is never an answer.
func TestProvider_ErrorRepliesAreNeverAnAnswer(t *testing.T) {
	t.Parallel()

	replies := []struct{ name, raw string }{
		{"ERR", "-ERR something broke\r\n"},
		{"LOADING", "-LOADING Valkey is loading the dataset in memory\r\n"},
		{"READONLY", "-READONLY You can't write against a read only replica.\r\n"},
		{replyMoved, "-MOVED 3999 127.0.0.1:6381\r\n"},
		{"CLUSTERDOWN", "-CLUSTERDOWN The cluster is down\r\n"},
		{"NOAUTH", "-NOAUTH Authentication required.\r\n"},
		{"WRONGTYPE", replyWrongType},
	}

	places := []struct {
		name    string
		command string
		atomic  bool
	}{
		{name: "command alone", command: cmdSMISMEMBER},
		{name: "command queued in a transaction", command: cmdSMISMEMBER, atomic: true},
		{name: "EXEC", command: cmdEXEC, atomic: true},
	}

	for _, reply := range replies {
		for _, place := range places {
			t.Run(fmt.Sprintf("%s/%s", reply.name, place.name), func(t *testing.T) {
				t.Parallel()

				srv := loaded(t)
				opts := atomicOptions(&valkeysegment.Counters{})
				opts.Atomic = &place.atomic
				prov := newProvider(t, srv, opts)

				require.NoError(t, prov.Init(context.Background()))

				srv.answerOnly(place.command, reply.raw)

				lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "nobody")}
				err := prov.Contains(context.Background(), lookups)

				var lookupErr *valkeysegment.LookupError

				require.ErrorAs(t, err, &lookupErr)
				assert.Equal(t, valkeysegment.ClassServer, lookupErr.Class)
				assert.Equal(t, len(lookups), lookupErr.Failed)
				assert.Equal(t, []segment.State{segment.Unknown, segment.Unknown}, states(lookups),
					"neither member nor not a member")

				srv.answerOnly("", "")

				healed := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "nobody")}
				require.NoError(t, prov.Contains(context.Background(), healed), "the next call reads the store again")
				assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states(healed))
			})
		}
	}
}
