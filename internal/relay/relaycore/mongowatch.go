package relaycore

import (
	"maps"
	"slices"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
)

// MongoDBWatchStatus is the watch of one mongodb connection.
type MongoDBWatchStatus struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// Watch is the state of its watch; the state is [mongostore.WatchOff] when the watch is turned off.
	Watch mongostore.WatchStatus `json:"watch"`
	// InsecureTLS is true when its tls.insecureSkipVerify option turns the verification of the server certificate off.
	InsecureTLS bool `json:"insecureTls"`
}

// mongoDBWatches reads the mongodb connections, in name order: their watch, or "off".
func (c *Core) mongoDBWatches() []MongoDBWatchStatus {
	out := make([]MongoDBWatchStatus, 0, len(c.mongos))

	for _, name := range slices.Sorted(maps.Keys(c.mongos)) {
		one := MongoDBWatchStatus{
			Connection: name, Watch: c.mongos[name].WatchStatus(), InsecureTLS: c.mongos[name].InsecureTLS(),
		}

		if _, watched := c.mongoWatched[name]; !watched {
			one.Watch.State, one.Watch.Reason = mongostore.WatchOff, ""
		}

		out = append(out, one)
	}

	return out
}
