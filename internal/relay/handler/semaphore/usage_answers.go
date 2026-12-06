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
	Cursor   string `doc:"Where to continue: the next field of the previous answer. Empty for the first page." query:"cursor"`
	Limit    int    `doc:"Size of a page of flags, 100 by default, 1000 at most."                            query:"limit"`
}

// UsageUnusedFlag is a flag that was last used before the instant.
type UsageUnusedFlag struct {
	LastUsed time.Time `json:"lastUsed"`
	Flag     string    `json:"flag"`
}

// UsageUnused is a page of the flags not used since an instant.
type UsageUnused struct {
	Since time.Time `json:"since"`
	// Horizon is the oldest instant that the store can still tell about: a flag listed in NeverUsed was not used since
	// then at most. Absent when the writer never prunes.
	Horizon  time.Time `json:"horizon,omitzero"`
	FlagSet  string    `json:"flagSet"`
	Exporter string    `json:"exporter"`
	// NeverUsed is the flags of the loaded flag set that the store has no use for (never used, or pruned). It is
	// part of the first page only (no cursor) and has no limit.
	NeverUsed []string `json:"neverUsed,omitzero"`
	// Flags is one page of the flags last used before the instant, oldest first.
	Flags []UsageUnusedFlag `json:"flags"`
	// Next is the cursor of the following page of Flags, absent on the last page.
	Next string `json:"next,omitzero"`
}

// UsageUnusedOutput is the response of the unused flags.
type UsageUnusedOutput struct{ Body UsageUnused }
