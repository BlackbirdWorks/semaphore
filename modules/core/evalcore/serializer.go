package evalcore

import (
	"maps"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	// reservedContextKeys is the room kept in the map of a context for the keys that are not custom ones.
	reservedContextKeys = 3
)

// ContextToMap convert the context to a MAP to use the query on it. The map is the caller's own: it holds the
// attributes of the context (user content) and is left to the garbage collector.
func ContextToMap(ctx ffcontext.Context) map[string]any {
	custom := ctx.GetCustom()
	userCopy := make(map[string]any, len(custom)+reservedContextKeys)

	// Duplicate the map to keep User un-mutable
	maps.Copy(userCopy, custom)
	userCopy["anonymous"] = ctx.IsAnonymous()
	// one box for both entries
	key := any(ctx.GetKey())
	userCopy["key"] = key
	userCopy["targetingKey"] = key

	return userCopy
}
