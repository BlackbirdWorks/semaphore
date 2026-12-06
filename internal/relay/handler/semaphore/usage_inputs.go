package semaphore

// UsageTotalsInput is the request of the totals of the flags of a flag set.
type UsageTotalsInput struct {
	UsageWindow

	FlagSet string   `doc:"Name of the flag set."                                          path:"flagSet"`
	Keys    []string `doc:"Flags to read (repeat it, no commas). Absent: every flag seen." query:"keys,explode"`
}

// UsageTotalsOutput is the response of the totals.
type UsageTotalsOutput struct{ Body UsageTotals }

// UsageFlagInput is the request of the usage of one flag.
type UsageFlagInput struct {
	UsageWindow

	FlagSet string `doc:"Name of the flag set." path:"flagSet"`
	Flag    string `doc:"Key of the flag."      path:"flagKey"`
}

// UsageLastInput is the request of the last use of flags.
type UsageLastInput struct {
	Exporter string   `doc:"Exporter entry to read. Default: the first by name."             query:"exporter"`
	FlagSet  string   `doc:"Name of the flag set."                                           path:"flagSet"`
	Keys     []string `doc:"Flags to read (repeat it, no commas). Absent: all in the store." query:"keys,explode"`
}

// UsageLastOutput is the response of the last use.
type UsageLastOutput struct{ Body UsageLast }
