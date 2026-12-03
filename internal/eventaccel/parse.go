package eventaccel

import (
	jsonv2 "encoding/json/v2"
	"net/url"
	"strings"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// maxBody is the largest message body that is read: the largest message of SQS.
const maxBody = 256 << 10

// maxRecords bounds the records of a message that are looked at.
const maxRecords = 100

// snsType is the type of the envelope of an SNS notification.
const snsType = "Notification"

// objectCreated is the start of the names of the events that write an object; the name may carry the "s3:" prefix of
// the configuration of the notification (S3 sends it without, some emulators with).
const (
	objectCreated = "ObjectCreated:"
	eventPrefix   = "s3:"
)

// outcome is what a message says about the watched object.
type outcome uint8

const (
	// outcomeSkipped is a valid message that gives no reason to poll: another object or bucket, another kind of
	// event, an S3 test event.
	outcomeSkipped outcome = iota
	// outcomeMatched is a message about a write of the watched object.
	outcomeMatched
	// outcomeMalformed is a message that is not an S3 event notification, plain or inside an SNS envelope.
	outcomeMalformed
)

// envelope is the form of a message body: an S3 notification, or the SNS envelope that holds one in its Message. The
// names of the fields are the ones of the documents; the decoder matches them without regard to case.
type envelope struct {
	Type    string   `json:"type"`
	Message string   `json:"message"`
	Event   string   `json:"event"`
	Records []record `json:"records"`
}

type record struct {
	EventSource string `json:"eventSource"`
	EventName   string `json:"eventName"`
	S3          struct {
		Bucket struct {
			Name string `json:"name"`
		} `json:"bucket"`
		Object struct {
			Key  string `json:"key"`
			ETag string `json:"eTag"`
		} `json:"object"`
	} `json:"s3"`
}

// Watch is a place a notification may be about: the objects whose key starts with Prefix in the bucket.
type Watch struct {
	Bucket string
	Prefix string
}

// classify reads a message body and tells whether it is a write of an object in one of the watched places.
func classify(body string, watches []Watch) outcome {
	if len(body) > maxBody {
		return outcomeMalformed
	}

	var env envelope

	err := jsonv2.Unmarshal([]byte(body), &env, jsonkit.Lenient())
	if err != nil {
		return outcomeMalformed
	}

	// SNS wraps the S3 notification as a string; one level only, an envelope in an envelope is not a notification
	if env.Type == snsType && env.Message != "" {
		inner := envelope{}

		err = jsonv2.Unmarshal([]byte(env.Message), &inner, jsonkit.Lenient())
		if err != nil || inner.Type != "" {
			return outcomeMalformed
		}

		env = inner
	}

	if env.Records == nil {
		if env.Event != "" {
			// the test event that S3 sends when the notification is set up
			return outcomeSkipped
		}

		return outcomeMalformed
	}

	for i := range min(len(env.Records), maxRecords) {
		rec := &env.Records[i]
		if rec.matches(watches) {
			return outcomeMatched
		}
	}

	return outcomeSkipped
}

// matches reports whether the record is a write of an object in a watched place. The key of an event is URL encoded.
func (r *record) matches(watches []Watch) bool {
	if r.EventSource != "aws:s3" || !strings.HasPrefix(strings.TrimPrefix(r.EventName, eventPrefix), objectCreated) {
		return false
	}

	decoded, err := url.QueryUnescape(r.S3.Object.Key)
	if err != nil {
		return false
	}

	for _, watch := range watches {
		if watch.Bucket == r.S3.Bucket.Name && strings.HasPrefix(decoded, watch.Prefix) {
			return true
		}
	}

	return false
}
