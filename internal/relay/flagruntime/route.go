package flagruntime

import (
	"errors"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime/keyindex"
)

// The routes of an API key.
const (
	// RouteUnknown: no flag set and no admin key has this key (HTTP 401). A key of a removed flag set is
	// unknown from the generation that removed it.
	RouteUnknown Route = iota
	// RouteFlagSet: the key routes to a flag set that serves its flags.
	RouteFlagSet
	// RoutePending: the key routes to a flag set that is not available (state pending: nothing loaded yet, or
	// its entry was invalid and it never had a definition). Follow upstream: a single evaluation answers
	// FLAG_NOT_FOUND, a bulk evaluation and the listings answer 200 with an empty set. Never 503. The returned
	// flag set holds no flag, so the evaluator gives these answers by itself.
	RoutePending
	// RouteAdmin: the key is an admin key of the bootstrap file; it routes to no flag set.
	RouteAdmin
)

// Sentinel errors of the routes that are not served.
var (
	// ErrUnknownKey is the error of [RouteUnknown].
	ErrUnknownKey = errors.New("runtime: unknown API key")
	// ErrFlagSetUnavailable is the error of [RoutePending]. A caller that serves an answer for the pending flag
	// set uses it to say "flag set is not available" in the error details of a single evaluation.
	ErrFlagSetUnavailable = errors.New("runtime: flag set is not available")
)

// Route is what an API key resolves to in one [Runtime]. The HTTP layer maps it to a status code; this package
// never imports HTTP.
type Route uint8

// keyRoute is what a key of the index routes to.
type keyRoute struct {
	set   *FlagSet
	admin bool
}

// keyTable is the index of the keys of a runtime, with what the position of a key in it routes to.
type keyTable struct {
	index  *keyindex.Index
	routes []keyRoute
}

// String returns the name of the route.
func (r Route) String() string {
	switch r {
	case RouteUnknown:
		return "unknown"
	case RouteFlagSet:
		return "flagSet"
	case RoutePending:
		return "pending"
	case RouteAdmin:
		return "admin"
	}

	return "unknown"
}

// Err returns nil for a route that serves flags (or is an admin key), [ErrUnknownKey] for RouteUnknown and
// [ErrFlagSetUnavailable] for RoutePending. The errors are sentinels: the call does not allocate and never holds
// a key.
func (r Route) Err() error {
	switch r {
	case RouteFlagSet, RouteAdmin:
		return nil
	case RoutePending:
		return ErrFlagSetUnavailable
	case RouteUnknown:
		return ErrUnknownKey
	}

	return ErrUnknownKey
}

// Route resolves an API key: the flag set it routes to (nil unless the route is [RouteFlagSet] or [RoutePending])
// and the route. A flag set key wins over an admin key.
//
// The lookup does not allocate and takes no lock. A key longer than the longest configured key is refused without
// being hashed, the other keys go through the [keyIndex]: one seeded hash, then a comparison that reads every byte
// of a key whose hash is equal, so the time does not depend on how much of a key is right and an attacker chooses
// no collision. A runtime that was not built by the engine has no index and falls back to its maps. No key is
// copied, logged or put in an error.
func (r *Runtime) Route(key string) (*FlagSet, Route) {
	if key == "" {
		return r.routePublic()
	}

	if r.keys != nil {
		pos, ok := r.keys.index.Find(key)
		if !ok {
			return nil, RouteUnknown
		}

		entry := r.keys.routes[pos]

		switch {
		case entry.admin:
			return nil, RouteAdmin
		case entry.set.State == StatePending:
			return entry.set, RoutePending
		}

		return entry.set, RouteFlagSet
	}

	if fs, ok := r.ByKey[key]; ok {
		if fs.State == StatePending {
			return fs, RoutePending
		}

		return fs, RouteFlagSet
	}

	if _, ok := r.AdminKeys[key]; ok {
		return nil, RouteAdmin
	}

	return nil, RouteUnknown
}

// MaxKeyLen returns the length of the longest configured API key (flag set or admin), or 0 when no key is configured.
// Callers use it to refuse over-long candidate keys before scanning or hashing them.
func (r *Runtime) MaxKeyLen() int {
	if r == nil {
		return 0
	}

	if r.keys != nil {
		return r.keys.index.MaxLen()
	}

	maxLen := 0
	for key := range r.ByKey {
		maxLen = max(maxLen, len(key))
	}

	for key := range r.AdminKeys {
		maxLen = max(maxLen, len(key))
	}

	return maxLen
}

// indexKeys builds the key index from ByKey and AdminKeys: call it once both are final.
func (r *Runtime) indexKeys() {
	keys := make([]string, 0, len(r.ByKey)+len(r.AdminKeys))
	routes := make([]keyRoute, 0, cap(keys))

	// a flag set key wins over an admin key: it comes first, and Find returns the first position.
	for key, set := range r.ByKey {
		keys, routes = append(keys, key), append(routes, keyRoute{set: set})
	}

	for key := range r.AdminKeys {
		keys, routes = append(keys, key), append(routes, keyRoute{admin: true})
	}

	r.keys = &keyTable{index: keyindex.New(keys), routes: routes}
}

// routePublic routes a request without a key: to the public flag set when the generation has one, with the route a
// key of that flag set would get; else it is unknown. A key that is given never comes here.
func (r *Runtime) routePublic() (*FlagSet, Route) {
	if r.Public == nil {
		return nil, RouteUnknown
	}

	if r.Public.State == StatePending {
		return r.Public, RoutePending
	}

	return r.Public, RouteFlagSet
}
