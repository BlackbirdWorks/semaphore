package semaphore

import "time"

// UsageLast is the answer of the last use of flags.
type UsageLast struct {
	LastUsed map[string]time.Time `json:"lastUsed"`
	FlagSet  string               `json:"flagSet"`
	Exporter string               `json:"exporter"`
}

// UsageUnusedInput is the request of the flags not used since an instant.
type UsageUnusedInput struct {
	Since    string `doc:"Instant: flags not used since it. RFC 3339; a time without a zone is UTC." query:"since"`
	Exporter string `doc:"Exporter entry to read. Default: the first by name."                       query:"exporter"`
	FlagSet  string `doc:"Name of the flag set."                                                     path:"flagSet"`
	Offset   int    `doc:"Position in the list to start from; the next field of an answer gives it." query:"offset"`
	Limit    int    `doc:"Size of a page, 100 by default, 1000 at most."                             query:"limit"`
}

// UsageUnusedFlag is a flag that was not used since the instant.
type UsageUnusedFlag struct {
	LastUsed  *time.Time `json:"lastUsed,omitempty"`
	Flag      string     `json:"flag"`
	NeverUsed bool       `json:"neverUsed,omitzero"`
}

// UsageUnused is a page of the flags not used since an instant.
type UsageUnused struct {
	Since time.Time `json:"since"`
	// Horizon is the oldest instant that the store can still tell about: a flag marked neverUsed was not used since
	// then at most. Absent when the writer never prunes.
	Horizon  time.Time         `json:"horizon,omitzero"`
	FlagSet  string            `json:"flagSet"`
	Exporter string            `json:"exporter"`
	Flags    []UsageUnusedFlag `json:"flags"`
	Next     int               `json:"next,omitzero"`
}

// UsageUnusedOutput is the response of the unused flags.
type UsageUnusedOutput struct{ Body UsageUnused }
