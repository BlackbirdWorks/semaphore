package layout

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// RetentionVersion is the schema version of the retentions note.
const RetentionVersion = 1

// ErrBadRetentions is returned by [DecodeRetentions] for a value that is not a retentions note of a known version.
var ErrBadRetentions = errors.New("usage: unreadable retentions note")

// Retentions is the note that the exporter writes at [Layout.RetentionKey]: how long it keeps what it writes. A value
// of zero says the kind is off (for the last use: never pruned). It is JSON, with the durations in seconds.
type Retentions struct {
	UpdatedAt       time.Time `json:"updatedAt"`
	HourlySeconds   int64     `json:"hourlySeconds"`
	DailySeconds    int64     `json:"dailySeconds"`
	LastUsedSeconds int64     `json:"lastUsedSeconds"`
	Version         int       `json:"version"`
}

// EncodeRetentions is the JSON value of the note for the retentions, stamped with the time (UTC).
func EncodeRetentions(hourly, daily, lastUsed time.Duration, stamp time.Time) (string, error) {
	out, err := json.Marshal(Retentions{
		Version:         RetentionVersion,
		HourlySeconds:   int64(hourly / time.Second),
		DailySeconds:    int64(daily / time.Second),
		LastUsedSeconds: int64(lastUsed / time.Second),
		UpdatedAt:       stamp.UTC(),
	}, jsonkit.Wire())
	if err != nil {
		return "", fmt.Errorf("usage: encode retentions: %w", err)
	}

	return string(out), nil
}

// DecodeRetentions reads the value of the note; a value that is not JSON of a known version is [ErrBadRetentions].
func DecodeRetentions(value string) (Retentions, error) {
	var out Retentions

	err := json.Unmarshal([]byte(value), &out, jsonkit.Lenient())
	if err != nil || out.Version != RetentionVersion {
		return Retentions{}, ErrBadRetentions
	}

	return out, nil
}
