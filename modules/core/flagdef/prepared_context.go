package flagdef

import (
	"maps"
	"sync"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

var _ ffcontext.Context = (*PreparedContext)(nil)

// PreparedContext is the evaluation context of one request, prepared once for every flag of the request: the
// enrichment is merged in once, and the attribute map that the targeting queries read is built once, at the first rule
// that needs it, instead of once per flag.
//
// It is an [ffcontext.Context] that the caller gives to the evaluation of each flag in place of the context of the
// request, with no enrichment in the [Context] (it is merged already). The evaluation recognises it and reads its map.
//
// The prepared data is IMMUTABLE: the context of the caller, the enrichment and the map of the queries are only read
// (the query engines never write, which TestPreparedContext_FlagsDoNotWriteTheSharedMap pins), so the flags of a
// request may be evaluated one after the other or at the same time. Nothing here is pooled or reused by another
// request: the value is garbage when the request ends. What a flag needs for itself (the bucketing key, the
// evaluation date, the typed objects it decoded) lives in its own query context, never in this value.
//
// [PreparedContext.AddCustomAttribute] works, as it does on every [ffcontext.Context]: the attribute is added in a
// private copy of the attributes that belongs to this value (copy-on-write: the first write copies, each write makes a
// new snapshot, the prepared data and the context of the caller are never changed). Every later read through the same
// value sees it (GetCustom, Attribute, the evaluation of a flag given this value), as a write on the context of
// `GO Feature Flag` is seen by every evaluation that uses that context. The writes of one value are safe against its
// concurrent readers. To keep a write private to one flag of a request, evaluate that flag with [PreparedContext.Fork].
//
// BORROW RULE: the context of the caller is BORROWED, not copied, for the lifetime of the prepared value. Whoever
// prepares it may keep it (and hand it to the flags of the request, from any goroutine) until the last flag of the
// request is evaluated, and must not change the context of the caller or the enrichment map in that time. After the
// request nobody may keep it: the value is not reused. The relay builds one context per request and does not touch it
// afterwards. A change made anyway to the context of the caller is not seen by the queries (they read the map built at
// the first use) but is by [PreparedContext.GetCustom].
type PreparedContext struct {
	// base is the context of the caller, or the view of it with the enrichment merged in.
	base  ffcontext.Context
	attrs map[string]any
	// over is the private copy of the attributes made by the writes, nil until the first write.
	over atomic.Pointer[overlayContext]
	// json is the JSON form of attrs for the JsonLogic queries, made at the first use. A write makes a new snapshot,
	// which has its own: this one only ever belongs to the attributes of base.
	json jsonDataMemo
	// keyBox is the targeting key as a value of any, shared by the flags of the request that read it.
	keyBox parser.KeyBox
	// writing serialises the writers.
	writing sync.Mutex
	once    sync.Once
}

// overlayContext is one snapshot of the attributes of a prepared context after a write. It is immutable once stored.
type overlayContext struct {
	base      ffcontext.Context
	custom    map[string]any
	attrs     map[string]any
	json      jsonDataMemo
	once      sync.Once
	anonymous bool
	protected bool
}

func (o *overlayContext) GetKey() string { return o.base.GetKey() }

func (o *overlayContext) IsAnonymous() bool {
	if !o.anonymous {
		return o.base.IsAnonymous()
	}

	//nolint:errcheck // missing or non-bool anonymous flag defaults to false
	flag, _ := o.custom[anonymous].(bool)

	return flag
}

func (o *overlayContext) GetCustom() map[string]any { return o.custom }

// AddCustomAttribute does nothing: a snapshot never changes.
func (*overlayContext) AddCustomAttribute(string, any) {}

func (o *overlayContext) ExtractProtectedFields() ffcontext.ContextSpecifics {
	if !o.protected {
		return o.base.ExtractProtectedFields()
	}

	// the snapshot is immutable and the extraction only reads the map, so the view adopts it without a copy
	return ffcontext.AdoptEvaluationContext(o.base.GetKey(), o.custom).ExtractProtectedFields()
}

func (o *overlayContext) attributes() map[string]any {
	o.once.Do(func() { o.attrs = evalcore.ContextToMap(o) })

	return o.attrs
}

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
	//nolint:errcheck // nil check handles non-prepared Context
	prepared, _ := ctx.(*PreparedContext)

	return prepared
}

// GetKey returns the targeting key of the context.
func (p *PreparedContext) GetKey() string { return p.base.GetKey() }

// IsAnonymous tells if the context is about an anonymous user.
func (p *PreparedContext) IsAnonymous() bool {
	if over := p.over.Load(); over != nil {
		return over.IsAnonymous()
	}

	return p.base.IsAnonymous()
}

// GetCustom returns the attributes of the context with the enrichment merged in, and with what was added through this
// value. The map is the one of the context that was prepared, or a snapshot of this value: it is not modified here and
// must not be modified by the caller either.
func (p *PreparedContext) GetCustom() map[string]any {
	if over := p.over.Load(); over != nil {
		return over.custom
	}

	return p.base.GetCustom()
}

// AddCustomAttribute adds the attribute in the private copy of this value, as [ffcontext.EvaluationContext] does (an
// empty name is ignored): the prepared data and the context of the caller do not change, and the attribute is seen by
// every later read through this value. A value that other flags of the request use shows it to them too: see
// [PreparedContext.Fork] for a write that stays private.
func (p *PreparedContext) AddCustomAttribute(name string, value any) {
	if name == "" {
		return
	}

	p.writing.Lock()
	defer p.writing.Unlock()

	var (
		custom                 map[string]any
		anonymousSet, reserved bool
	)

	if current := p.over.Load(); current != nil {
		custom = make(map[string]any, len(current.custom)+1)
		maps.Copy(custom, current.custom)
		anonymousSet, reserved = current.anonymous, current.protected
	} else {
		baseCustom := p.base.GetCustom()
		custom = make(map[string]any, len(baseCustom)+1)
		maps.Copy(custom, baseCustom)
	}

	custom[name] = value

	p.over.Store(&overlayContext{
		base:      p.base,
		custom:    custom,
		anonymous: anonymousSet || name == anonymous,
		protected: reserved || name == ffcontext.ReservedKey || name == ffcontext.LegacyReservedKey,
	})
}

// Fork returns a prepared context that shares the prepared data of p and starts with what p holds now, with a private
// copy of the attributes of its own: a write on the fork is seen by nothing that is evaluated with p or with another
// fork. It is cheap (no attribute is copied before the first write). Use it for a flag of a request that needs its own
// attributes.
func (p *PreparedContext) Fork() *PreparedContext {
	forked := &PreparedContext{base: p.base}

	if current := p.over.Load(); current != nil {
		forked.over.Store(&overlayContext{
			base: current.base, custom: current.custom, anonymous: current.anonymous, protected: current.protected,
		})
	}
	// with no write, the fork builds its map of the base when a query asks for it: the base is immutable, so it is
	// the map that p holds, and a write that lands on p after the read above is not part of this fork

	return forked
}

// ExtractProtectedFields reads the protected fields of the context, enrichment included.
func (p *PreparedContext) ExtractProtectedFields() ffcontext.ContextSpecifics {
	if over := p.over.Load(); over != nil {
		return over.ExtractProtectedFields()
	}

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

// attributes returns the attribute map of the queries, built on the first call (or of the last write). The map is
// READ-ONLY and shared by every flag that is evaluated with this value.
func (p *PreparedContext) attributes() map[string]any {
	if over := p.over.Load(); over != nil {
		return over.attributes()
	}

	return p.baseAttributes()
}

// baseAttributes is the attribute map of the prepared data, with no write of this value in it.
func (p *PreparedContext) baseAttributes() map[string]any {
	p.once.Do(func() {
		p.attrs = evalcore.ContextToMap(p.base)
	})

	return p.attrs
}

// querySource is the attribute source of the queries over the map of this value, shared by every flag of the request
// while nothing was written to it.
func (p *PreparedContext) querySource() parser.Source {
	if over := p.over.Load(); over != nil {
		return parser.Source{
			Attrs: over.custom, Key: over.GetKey(), Anonymous: over.IsAnonymous(), Reserved: true, Box: &p.keyBox,
		}
	}

	return parser.Source{
		Attrs: p.base.GetCustom(), Key: p.base.GetKey(), Anonymous: p.base.IsAnonymous(), Reserved: true,
		Box: &p.keyBox,
	}
}

// jsonData is the attribute map of the queries in its JSON form, as the JsonLogic queries read it: made once for the
// attributes that this value holds, and shared, read only, by every flag of the request (a write makes a snapshot with
// its own). It is false when the attributes have values that only a real JSON round trip can read.
func (p *PreparedContext) jsonData() (any, bool) {
	if over := p.over.Load(); over != nil {
		return over.json.getFrom(over.custom, over.GetKey(), over.IsAnonymous())
	}

	return p.json.getFrom(p.base.GetCustom(), p.base.GetKey(), p.base.IsAnonymous())
}
