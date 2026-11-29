package flagruntime

import "errors"

// Route is what an API key resolves to in one [Runtime]. The HTTP layer maps it to a status code; this package
// never imports HTTP.
type Route uint8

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
// and the route. A flag set key wins over an admin key, and an admin key wins over an entry {id, sha256, expires}
// whose digest is the digest of that admin key.
//
// A plain key is one read of an immutable map: no lock, no allocation. Go compares the key with the stored key
// only after the hash of the bucket matched, so the time depends on the key as the time of any map lookup does;
// the relay answers the same 401 whatever the mismatch. A key that is not a plain key, and only when a flag set
// has an entry, is hashed with SHA-256 and looked up by digest, the digests being compared in constant time. An
// expired entry is unknown. No key is copied, logged or put in an error.
func (r *Runtime) Route(key string) (*FlagSet, Route) {
	match := r.Lookup(key)

	return match.Set, match.Route
}

// Match is the answer of [Runtime.Lookup].
type Match struct {
	// Set is the flag set the key routes to; see [Runtime.Route].
	Set *FlagSet
	// KeyID is the id of the entry that matched, for logs and metrics. It is empty for a plain key, an admin key
	// and an unknown key: a plain key has no id and is never logged.
	KeyID string
	// Route is the route of the key.
	Route Route
}

// Lookup is [Runtime.Route] with the id of the entry of the key.
func (r *Runtime) Lookup(key string) Match {
	if key == "" {
		set, route := r.routePublic()

		return Match{Set: set, Route: route}
	}

	if fs, ok := r.ByKey[key]; ok {
		return Match{Set: fs, Route: setRoute(fs)}
	}

	if _, ok := r.AdminKeys[key]; ok {
		return Match{Route: RouteAdmin}
	}

	if entry, ok := r.lookupDigest(key); ok {
		return Match{Set: entry.Set, KeyID: entry.ID, Route: setRoute(entry.Set)}
	}

	return Match{Route: RouteUnknown}
}

// setRoute is the route of a key of a flag set.
func setRoute(fs *FlagSet) Route {
	if fs.State == StatePending {
		return RoutePending
	}

	return RouteFlagSet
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
