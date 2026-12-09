package ofrepconformance_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// A notification of the configuration the relay started with, delivered to a client that subscribed after it was
// built, is not the answer to the publish an event step waits for: the step takes the first notification of a
// configuration that is not older than the published one.
func TestSequenceEventSkipsTheNotificationOfAnOlderConfiguration(t *testing.T) {
	t.Parallel()

	store := newLiveStore(t, nil)
	store.generation = 2
	store.published = clock.Now()

	staleSec := store.createdAt().Add(-time.Minute).Unix()
	freshSec := store.createdAt().Unix()

	client := &sseClient{events: make(chan sseEvent, 3)}

	client.events <- sseEvent{
		Type: eventRefetch, ETag: "old", LastModified: jsonkit.Number(strconv.FormatInt(staleSec, 10)),
	}

	client.events <- sseEvent{
		Type: eventRefetch, ETag: "new", LastModified: jsonkit.Number(strconv.FormatInt(freshSec, 10)),
	}

	run := &sequenceRun{
		store: store, streams: map[string]*sseClient{"s1": client}, vars: map[string]map[string]string{},
	}

	run.event(t, &step{Stream: "s1", Save: "ev"})

	assert.Equal(t, "new", run.vars["ev"][varETag])
	require.Equal(t, strconv.FormatInt(freshSec, 10), run.vars["ev"]["lastModified"])
}
