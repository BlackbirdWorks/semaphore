package model

import (
	"time"
)

// ConfigInfo is what /info says about the config v2 runtime. It never holds an API key, an admin key, a secret or the
// bytes of an object.
type ConfigInfo struct {
	// FlagSources is the state of the change source and of the flag data it feeds: the flag set files the relay found.
	FlagSources *FlagSourceInfo `json:"flagSources,omitzero"`
	// RequestLimits are the connections that have maxRequestsPerSecond, with the requests each one refused because
	// the limit was reached; left out when no connection has a limit.
	RequestLimits []RequestLimitInfo `json:"requestLimits,omitempty"`
	// KubernetesWatches are the watches of the kubernetesConfigMap connections: whether a change of the ConfigMap is
	// told at once or only found by the polling, and why; left out when no connection has a watch.
	KubernetesWatches []KubernetesWatchInfo `json:"kubernetesWatches,omitempty"`
	// MongoDBWatches are the change streams of the mongodb connections: whether a change of a collection is told at
	// once or only found by the polling, and why; left out when no connection is a mongodb connection.
	MongoDBWatches []MongoDBWatchInfo `json:"mongodbWatches,omitempty"`
	// Incremental are the connections whose store reads only what changed (dynamodb), with the state of each file; left
	// out when no connection is one.
	Incremental []IncrementalInfo `json:"incremental,omitempty"`
	// EventAccelerator is the state of the event accelerator (S3 notifications through SQS); absent
	// when the file does not configure it. A queue that is down shows here and never makes the relay not ready.
	EventAccelerator *EventAcceleratorInfo `json:"eventAccelerator,omitzero"`
	// LastRejected is the most recent rejected round, kept until a later applied round supersedes it; absent then.
	LastRejected *ReloadInfo `json:"lastRejected,omitzero"`
	// Reloads counts the rounds by outcome: applied, rejected, ignored.
	Reloads map[string]uint64 `json:"reloads"`
	// Staleness says how long ago the held configuration was last confirmed by the sources.
	Staleness StalenessInfo `json:"staleness"`
	// LastReload is the most recent round of any outcome.
	LastReload ReloadInfo `json:"lastReload"`
	// LastApplied is the most recent applied round.
	LastApplied ReloadInfo `json:"lastApplied"`
	// FlagSets are the flag sets by name.
	FlagSets []FlagSetInfo `json:"flagSets"`
	// Objects are the source objects by name.
	Objects []ObjectInfo `json:"objects"`
	// SegmentStores are the connections that can serve dynamic segments, with their state; left out when the file has
	// none.
	SegmentStores []SegmentStoreInfo `json:"segmentStores,omitempty"`
	// Exporters are the exporters with their state and the usage counts they lost; left out when the file has none.
	Exporters []ExporterInfo `json:"exporters,omitempty"`
	// SegmentBindings is what the flag sets share of the dynamic segments; left out when none is served.
	SegmentBindings *SegmentBindingsInfo `json:"segmentBindings,omitzero"`
	// UnknownFields reports unknown fields noticed in flag files and segments files, by kind; absent when zero.
	UnknownFields []UnknownFieldsInfo `json:"unknownFields,omitempty"`
	// Withdrawn lists the flag sets that the sources do not hold any more.
	Withdrawn []WithdrawnInfo `json:"withdrawn"`
	// PendingRestart names the settings that changed and need a restart.
	PendingRestart []string `json:"pendingRestart"`
	// Public says which flag sets serve the requests without an API key: the flag sets defined without a key.
	Public PublicInfo `json:"public"`
	// State says how the cache directory is doing.
	State StateInfo `json:"state"`
	// DisabledAdminKeys counts the admin keys that are not accepted because a flag set defines the same key.
	DisabledAdminKeys int `json:"disabledAdminKeys"`
	// Generation is the applied generation, Snapshot the local swap counter.
	Generation uint64 `json:"generation"`
	Snapshot   uint64 `json:"snapshot"`
}

// ReloadInfo is the result of one round.
//
// The free text of a round (the detail) is not served: it can quote the content of an object. The code is a closed
// reason; the detail is in the logs.
type ReloadInfo struct {
	// At is when the round ended; absent before the first round.
	At         *time.Time `json:"at,omitempty"`
	Outcome    string     `json:"outcome"`
	Code       string     `json:"code"`
	Generation uint64     `json:"generation"`
}

// StalenessInfo is the age of the configuration.
type StalenessInfo struct {
	// LastConfirmed is the last pass that confirmed the held flag data, absent when there was none.
	LastConfirmed *time.Time `json:"lastConfirmed,omitempty"`
	// LastSuccessfulReload is the last applied round, absent when there was none.
	LastSuccessfulReload *time.Time `json:"lastSuccessfulReload,omitempty"`
	// AgeSeconds is the time since LastConfirmed, 0 when there was none.
	AgeSeconds float64 `json:"ageSeconds"`
}

// WithdrawnInfo is a flag set whose file was removed.
type WithdrawnInfo struct {
	Name       string `json:"name"`
	Generation uint64 `json:"generation"`
}

// PublicInfo is the status of the public namespace: the flag sets defined without an API key, merged. Present
// says that a request without a key is served.
type PublicInfo struct {
	// Sets are the names of the flag sets, sorted.
	Sets    []string `json:"sets"`
	Flags   int      `json:"flags"`
	Present bool     `json:"present"`
}
