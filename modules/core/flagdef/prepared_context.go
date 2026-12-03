package flagdef

import (
	"sync"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// PreparedContext is the evaluation context of one request, prepared once for every flag of the request: the
// enrichment of the flag set merged in (once, not for each flag) and the attribute map that the targeting queries
// read (built at the first rule that needs it, once, not for each flag).
//
// It is an [ffcontext.Context] that the caller gives to the evaluation of each flag in place of the context of the
// request, with no enrichment in the [Context] (it is merged already): the evaluation recognises it and reads its map
// instead of building one.
//
// It is READ-ONLY for the evaluations that share it: the context and the map are never written after the preparation
// (the query engines only read the map, an evaluation that needs a key of its own keeps it outside the map), so
// the flags of a request may be evaluated one after the other or at the same time. The owner of the request calls
// Release when the last evaluation has returned: the map goes back to the pool of the Service, so nothing may hold
// the context, the map or a value read from the map after that (the events of the exporters hold the context of the
// caller, never this one).
type PreparedContext struct {
	// Context is the context of the caller with the enrichment merged in.
	ffcontext.Context

	svc *Service
	// pooled is the entry of the pool of svc that attrs comes from, nil until the map is built.
	pooled *queryMap
	attrs  map[string]any
	once   sync.Once
}

// PrepareContext prepares the context of a request for the evaluation of many flags: the enrichment is merged in once
// and the attribute map is built, at the first use, once. The flags are evaluated with the result as their context
// and with no enrichment in their [Context]. A nil context is the empty one, as it is for a single
// evaluation. The caller of PrepareContext owns the result and calls Release, see [PreparedContext].
func (s *Service) PrepareContext(ctx ffcontext.Context, enrichment map[string]any) *PreparedContext {
	if ctx == nil {
		ctx = ffcontext.NewEvaluationContext("")
	}

	if len(enrichment) > 0 {
		ctx = NewEnrichedContext(ctx, enrichment)
	}

	prepared, ok := s.prepared.Get().(*PreparedContext)
	if !ok {
		prepared = &PreparedContext{} // the pool only holds prepared contexts, out of caution
	}

	prepared.svc = s
	prepared.Context = ctx

	return prepared
}

// preparedOf returns ctx as a PreparedContext when it is one, else nil.
func preparedOf(ctx ffcontext.Context) *PreparedContext {
	prepared, _ := ctx.(*PreparedContext)

	return prepared
}

// Attributes returns the attribute map of the context as the targeting queries read it (the custom attributes and the
// keys "key", "targetingKey" and "anonymous"). It is built at the first call. It is READ-ONLY and valid until Release.
func (p *PreparedContext) Attributes() map[string]any {
	p.once.Do(func() {
		p.pooled, p.attrs = p.svc.fillQueryMap(p.Context)
	})

	return p.attrs
}

// Release gives the map back to the pool. The PreparedContext must not be used afterwards. A second call does nothing.
func (p *PreparedContext) Release() {
	if p == nil || p.svc == nil {
		return
	}

	svc := p.svc
	if p.pooled != nil {
		clear(p.attrs)
		svc.queryMaps.Put(p.pooled)
	}

	*p = PreparedContext{}

	svc.prepared.Put(p)
}

// fillQueryMap takes a map from the pool and fills it with the attributes of ctx. The box of the key is the one the
// map held for the last context when that context had the same key.
func (s *Service) fillQueryMap(ctx ffcontext.Context) (*queryMap, map[string]any) {
	pooled, ok := s.queryMaps.Get().(*queryMap)
	if !ok {
		pooled = &queryMap{entries: make(map[string]any, queryMapSize)} // the pool only holds maps, out of caution
	}

	key := ctx.GetKey()
	if boxed, same := pooled.boxedKey.(string); !same || boxed != key {
		pooled.boxedKey = key
	}

	return pooled, evalcore.ContextToMapWithKey(pooled.entries, ctx, pooled.boxedKey)
}
