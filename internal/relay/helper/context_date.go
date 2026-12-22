package helper

import (
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// contextDateTimeKey is the field of the reserved attribute that moves the clock of an evaluation.
const contextDateTimeKey = "currentDateTime"

// StripContextDateTime removes, unless allow is set (server.allowContextDateTime), the currentDateTime that a client
// put in the evaluation context of its request, under the reserved attribute (semaphore) or its legacy name
// (gofeatureflag): a caller must not move the clock of the evaluation, which would open scheduled rollouts, jump a
// progressive ramp or bring back an ended experiment. The enrichment of the server, which is merged after, may still
// set it. The map belongs to the request: it is changed in place, and nothing is allocated.
func StripContextDateTime(allow bool, attributes map[string]any) {
	if allow {
		return
	}

	for _, name := range [...]string{ffcontext.ReservedKey, ffcontext.LegacyReservedKey} {
		if reserved, ok := attributes[name].(map[string]any); ok {
			delete(reserved, contextDateTimeKey)
		}
	}
}
