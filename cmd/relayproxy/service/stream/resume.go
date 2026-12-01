package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	lastEventIDHeader = "Last-Event-ID"
	eventName         = "message"
	idPrefix          = "id: "
	frameEnd          = "\n"

	// MaxLastEventIDLength is the longest Last-Event-ID the service reads: an ETag is 16 characters at most, a longer
	// value is not one of ours and is treated as unknown (the client is behind).
	MaxLastEventIDLength = 128
)

// ErrNoConfig is what a [State] returns when the flag set is known but serves no versioned configuration: there is
// nothing to compare, and no client is behind. It is not a failure.
var ErrNoConfig = errors.New("the flag set serves no versioned configuration")

// State reads the configuration the flag set of a stream serves right now. It returns [ErrNoConfig] when there is
// nothing to compare, and any other error when the flag set can not be read (it is not known anymore: the
// revalidation of the relay then ends the stream). The service counts that failure and logs it, and sends no catch-up.
type State func() (ConfigIdentity, error)

type stateKey struct{}

// ContextWithState returns a context that makes the stream of the request resumable: the service compares the
// Last-Event-ID of the client with the configuration that state reports, once the client is subscribed.
func ContextWithState(ctx context.Context, state State) context.Context {
	return context.WithValue(ctx, stateKey{}, state)
}

// Behind reports whether a client whose last event id is lastEventID has to fetch again, when the flag set serves the
// configuration with the ETag current. The id is the ETag of the configuration the client was told of: any other
// value (empty, unknown, malformed, over-long, from another flag set or from a format that is retired) is behind. It
// never fails, and it tells nothing about a configuration but the current one.
func Behind(lastEventID, current string) bool {
	if lastEventID == "" || len(lastEventID) > MaxLastEventIDLength || strings.ContainsRune(lastEventID, 0) {
		return true
	}

	return lastEventID != current
}

// frame is an event of the stream: its id and its data.
type frame struct {
	id   string
	data []byte
}

// eventFrame builds the event that announces a configuration. The id is the ETag of the configuration: derived from the
// content of the flag set, it is the same on every replica and survives a restart. A configuration with no ETag (a
// change the core could not name) gets the time of the change, which is meaningful to this process only: a client
// that resumes with it is treated as behind.
func eventFrame(config ConfigIdentity) (frame, error) {
	if config.ModifiedAt.IsZero() && config.ETag == "" {
		config.ModifiedAt = clock.Now()
	}

	// a configuration with no date has no lastModified: a provider then sends the etag only
	var modified int64
	if !config.ModifiedAt.IsZero() {
		modified = config.ModifiedAt.Unix()
	}

	data, err := json.Marshal(model.OFREPSSEEvent{
		Type: model.OFREPSSEEventTypeRefetchEvaluation, ETag: config.ETag, LastModified: modified,
	})
	if err != nil {
		return frame{}, fmt.Errorf("encoding the event: %w", err)
	}

	id := config.ETag
	if id == "" {
		id = strconv.FormatInt(clock.Now().UnixNano(), 10)
	}

	return frame{id: id, data: data}, nil
}

// wire is the event as it is written on the stream.
func (f frame) wire() string {
	return idPrefix + f.id + "\ndata: " + string(f.data) + "\nevent: " + eventName + "\n\n"
}

// resume is the resumption of one stream: what the client said, and the one live event that it makes redundant.
type resume struct {
	state  State
	lastID string
	// told is the id of the event the client has when the catch-up ran: the live event with that id, the first that
	// follows, is redundant (the change was seen by the comparison and is queued for the subscription too).
	told string
	// skipping is set while the frames of a dropped event are written.
	skipping bool
}

// newResume returns the resumption of a request, nil when the client sent no Last-Event-ID (a stream that is not
// resumed behaves as it always did) or when the stream has no state.
func newResume(ctx context.Context, lastID string) *resume {
	state, ok := ctx.Value(stateKey{}).(State)
	if !ok || state == nil || lastID == "" {
		return nil
	}

	return &resume{state: state, lastID: lastID}
}

// catchUp compares the id of the client with the configuration served now. It returns the event to send when the
// client is behind, nothing when it is up to date, and an error when the state could not be read. It runs after the
// subscription: a change that lands before the comparison is seen by it, one that lands after reaches the
// subscription, and one that does both is written once.
func (r *resume) catchUp() (string, error) {
	config, err := r.state()
	if errors.Is(err, ErrNoConfig) {
		return "", nil
	}

	if err != nil {
		return "", fmt.Errorf("reading the state of the flag set: %w", err)
	}

	if !Behind(r.lastID, config.ETag) {
		r.told = r.lastID

		return "", nil
	}

	out, err := eventFrame(config)
	if err != nil {
		return "", err
	}

	r.told = out.id

	return out.wire(), nil
}

// drop reports whether the write belongs to the live event that the client already has, and swallows it up to the
// blank line that ends it. The first event of another id ends the suppression: the client has to hear it.
func (r *resume) drop(data []byte) bool {
	if r.skipping {
		r.skipping = !bytes.Equal(data, []byte(frameEnd))

		return true
	}

	if r.told == "" || !bytes.HasPrefix(data, []byte(idPrefix)) {
		return false
	}

	id := strings.TrimSuffix(string(data[len(idPrefix):]), "\n")
	same := id == r.told
	r.told = ""
	r.skipping = same

	return same
}
