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
	return AttributeMap(ctx.GetCustom(), ctx.GetKey(), ctx.IsAnonymous())
}

// AttributeMap is the map of the queries for the parts of a context: a copy of the custom attributes, with the
// anonymous status under "anonymous" and the targeting key under "key" and "targetingKey" (they replace a custom
// attribute of the same name).
func AttributeMap(custom map[string]any, targetingKey string, anonymous bool) map[string]any {
	userCopy := make(map[string]any, len(custom)+reservedContextKeys)

	// Duplicate the map to keep User un-mutable
	maps.Copy(userCopy, custom)
	userCopy["anonymous"] = anonymous
	// one box for both entries
	key := any(targetingKey)
	userCopy["key"] = key
	userCopy["targetingKey"] = key

	return userCopy
}
