package evalcore

import (
	"maps"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

const (
	// reservedContextKeys is the room kept in the map of a context for the keys that are not custom ones.
	reservedContextKeys = 3
)

// ContextToMap convert the context to a MAP to use the query on it.
func ContextToMap(ctx ffcontext.Context) map[string]any {
	return ContextToMapInto(make(map[string]any, len(ctx.GetCustom())+reservedContextKeys), ctx)
}

// ContextToMapInto is ContextToMap filling (and returning) the empty map dst, that the caller can
// reuse to avoid allocating a map for every evaluation.
func ContextToMapInto(dst map[string]any, ctx ffcontext.Context) map[string]any {
	return ContextToMapWithKey(dst, ctx, any(ctx.GetKey()))
}

// ContextToMapWithKey is ContextToMapInto with the targeting key of ctx already boxed: a caller that converts the same
// context many times (one evaluation of each flag of a bulk request) boxes the key once and gives it to every call,
// where ContextToMapInto allocates the box each time. key must be the targeting key of ctx, as a string.
func ContextToMapWithKey(dst map[string]any, ctx ffcontext.Context, key any) map[string]any {
	// We don't have a json copy of the user.
	custom := ctx.GetCustom()
	userCopy := dst

	// Duplicate the map to keep User un-mutable
	maps.Copy(userCopy, custom)
	userCopy["anonymous"] = ctx.IsAnonymous()
	// one box for both entries
	userCopy["key"] = key
	userCopy["targetingKey"] = key

	return userCopy
}
