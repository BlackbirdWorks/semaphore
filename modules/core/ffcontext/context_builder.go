package ffcontext

// EvaluationContextBuilder is a builder to create an EvaluationContext.
type EvaluationContextBuilder struct {
	custom value
	// Key is the only mandatory attribute
	key string
}

// NewEvaluationContextBuilder constructs a new EvaluationContextBuilder, specifying the user targetingKey.
//
// For authenticated users, the targetingKey may be a username or e-mail address. For anonymous users,
// this could be an IP address or session ID.
func NewEvaluationContextBuilder(key string) *EvaluationContextBuilder {
	return NewSizedEvaluationContextBuilder(key, 0)
}

// NewSizedEvaluationContextBuilder is [NewEvaluationContextBuilder] for a caller that knows how many custom
// attributes it will add: the map is made with that room, so it does not grow while it is filled.
func NewSizedEvaluationContextBuilder(key string, size int) *EvaluationContextBuilder {
	return &EvaluationContextBuilder{
		key:    key,
		custom: make(map[string]any, max(size, 0)),
	}
}

// AddCustom allows you to add an attributes attribute to the EvaluationContext.
func (u *EvaluationContextBuilder) AddCustom(
	key string,
	value any,
) *EvaluationContextBuilder {
	u.custom[key] = value

	return u
}

// Build is creating the EvaluationContext.
func (u *EvaluationContextBuilder) Build() EvaluationContext {
	return EvaluationContext{
		targetingKey: u.key,
		attributes:   u.custom,
	}
}

// AdoptEvaluationContext is an EvaluationContext whose attributes ARE the map: nothing is copied. The caller gives the
// map up (nobody else may read or write it from now on, until the evaluation ends); a nil map is an empty one.
//
// Because the map is shared, a write through the context ([EvaluationContext.AddCustomAttribute]) is a write in the
// map of the caller, and a write by the caller is seen by the context. Use [NewEvaluationContextBuilder] when the
// caller keeps the map.
func AdoptEvaluationContext(key string, attributes map[string]any) EvaluationContext {
	if attributes == nil {
		attributes = map[string]any{}
	}

	return EvaluationContext{targetingKey: key, attributes: attributes}
}
