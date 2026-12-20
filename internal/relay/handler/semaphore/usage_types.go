package semaphore

import (
	"time"
)

// UsageWindow is what the endpoints take to choose a store and a period.
type UsageWindow struct {
	// From is the start of the period (RFC 3339; with no zone it is UTC).
	From string `doc:"Start of the period, included. RFC 3339; a time without a zone is UTC." query:"from"`
	// To is the end of the period; now when absent.
	To string `doc:"End of the period, excluded. RFC 3339; a time without a zone is UTC. Default: now." query:"to"`
	// Granularity is hour or day: with it the answer carries a series.
	Granularity string `doc:"hour or day. With it, the answer carries a zero-filled series." query:"granularity"`
	// Exporter is the name of the exporter entry to read; the first by name when absent.
	Exporter string `doc:"Exporter entry to read. Default: the first by name." query:"exporter"`
}

// UsagePeriod is the effective period of an answer, UTC.
type UsagePeriod struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// UsagePoint is the count of one bucket.
type UsagePoint struct {
	Start time.Time `json:"start"`
	Count int64     `json:"count"`
}

// UsageSeries is the series of an answer.
type UsageSeries struct {
	Period      UsagePeriod             `json:"period"`
	Flags       map[string][]UsagePoint `json:"flags"`
	Granularity string                  `json:"granularity"`
	Partial     bool                    `json:"partial"`
}

// UsageTotals is the answer of the totals of one or many flags.
type UsageTotals struct {
	Period     UsagePeriod      `json:"period"`
	Counts     map[string]int64 `json:"counts"`
	Series     *UsageSeries     `json:"series,omitempty"`
	FlagSet    string           `json:"flagSet"`
	Exporter   string           `json:"exporter"`
	Resolution string           `json:"resolution"`
	Partial    bool             `json:"partial"`
}
