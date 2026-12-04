package flagdef

import (
	"sync"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
)

// PreparedContext is the evaluation context of one request, prepared once for every flag of the request: the
// enrichment is merged in once, and the attribute map that the targeting queries read is built once, at the first rule
// that needs it, instead of once per flag.
//
// It is an [ffcontext.Context] that the caller gives to the evaluation of each flag in place of the context of the
// request, with no enrichment in the [Context] (it is merged already). The evaluation recognises it and reads its map.
//
// It is IMMUTABLE after [PrepareContext]: it has no exported map and no method that writes. The map of the queries is
// built once under a [sync.Once] and is only read afterwards (the query engines read it, they never write, which
// TestPreparedContext_FlagsDoNotWriteTheSharedMap pins), so the flags of a request may be evaluated one after the
// other or at the same time. Nothing here is pooled or reused by another request: the value is garbage when the
// request ends. What a flag needs for itself (the bucketing key, the evaluation date, the typed objects it decoded)
// lives in its own query context, never in this value.
//
// The context of the caller is BORROWED, not copied, for the lifetime of the prepared value: the caller must not
// change it (nor the enrichment map) until the last flag of the request is evaluated. The relay builds one context per
// request and does not touch it afterwards. A change made anyway is not seen by the queries (they read the map built
// at the first use) but is by [PreparedContext.GetCustom].
type PreparedContext struct {
	// base is the context of the caller, or the view of it with the enrichment merged in.
	base  ffcontext.Context
	attrs map[string]any
	once  sync.Once
}

var _ ffcontext.Context = (*PreparedContext)(nil)

// PrepareContext prepares the context of a request for the evaluation of many flags: the enrichment is merged in now,
// once, and the attribute map of the queries is built at the first use, once. The flags are then evaluated with the
// result as their context and with no enrichment in their [Context]. A nil context is the empty one, as it is for a
// single evaluation. The context of the caller is not modified.
func PrepareContext(ctx ffcontext.Context, enrichment map[string]any) *PreparedContext {
	if prepared, ok := ctx.(*PreparedContext); ok && len(enrichment) == 0 {
		return prepared
	}

	if ctx == nil {
		ctx = ffcontext.NewEvaluationContext("")
	}

	if len(enrichment) > 0 {
		ctx = NewEnrichedContext(ctx, enrichment)
	}

	return &PreparedContext{base: ctx}
}

// preparedOf returns ctx as a PreparedContext when it is one, else nil.
func preparedOf(ctx ffcontext.Context) *PreparedContext {
	prepared, _ := ctx.(*PreparedContext)

	return prepared
}

// GetKey returns the targeting key of the context.
func (p *PreparedContext) GetKey() string { return p.base.GetKey() }

// IsAnonymous tells if the context is about an anonymous user.
func (p *PreparedContext) IsAnonymous() bool { return p.base.IsAnonymous() }

// GetCustom returns the attributes of the context with the enrichment merged in. The map is the one of the context
// that was prepared: it is not modified here and must not be modified by the caller either.
func (p *PreparedContext) GetCustom() map[string]any { return p.base.GetCustom() }

// AddCustomAttribute does nothing: a prepared context is shared by the flags of a request and never changes.
func (*PreparedContext) AddCustomAttribute(string, any) {}

// ExtractProtectedFields reads the protected fields of the context, enrichment included.
func (p *PreparedContext) ExtractProtectedFields() ffcontext.ContextSpecifics {
	return p.base.ExtractProtectedFields()
}

// Attribute reads the value at the path of the attribute map the queries read (the custom attributes and the keys
// "key", "targetingKey" and "anonymous"). It reports false when a name on the way is not an object. It returns what
// the map holds, without a copy: a caller treats a nested object as read only.
func (p *PreparedContext) Attribute(path []string) (any, bool) {
	var current any = p.attributes()

	for _, name := range path {
		parent, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}

		current = parent[name]
	}

	return current, true
}

// attributes returns the attribute map of the queries, built on the first call. The map is READ-ONLY and shared by
// every flag of the request.
func (p *PreparedContext) attributes() map[string]any {
	p.once.Do(func() {
		p.attrs = evalcore.ContextToMap(p.base)
	})

	return p.attrs
}
