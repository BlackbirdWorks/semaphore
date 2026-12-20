package service

// FlagSetCapable is the part of [FlagSet] that states its optional behaviour.
type FlagSetCapable interface {
	// Capabilities returns the optional behaviour of the flag set. A flag set that has none embeds
	// [NoFlagSetCapabilities]; a wrapper states what it forwards, and does not forward a capability whose answer it
	// would change.
	Capabilities() FlagSetCapabilities
}

// ResolverCapable is the part of [FlagSetResolver] that states its optional behaviour.
type ResolverCapable interface {
	// Capabilities returns the optional behaviour of the resolver. A resolver that has none embeds
	// [NoResolverCapabilities].
	Capabilities() ResolverCapabilities
}

// FlagSetCapabilities is the optional behaviour of a [FlagSet]: a nil field is a behaviour that the flag set has not,
// and the handler that needs it does without, or refuses, as its description says. The value is cheap and made on each
// call; the fields point to the flag set itself.
type FlagSetCapabilities struct {
	// Public is set for the public flag set, see [PublicScope].
	Public PublicScope
	// Segments is set for a flag set that knows the segments of its flags, see [SegmentUser].
	Segments SegmentUser
	// Versioned is set for a flag set that knows its configuration, see [ConfigVersioned].
	Versioned ConfigVersioned
	// Events is set for a flag set that tells whether it accepted an event, see [EventAcceptor].
	Events EventAcceptor
	// Changes is set for a flag set that keeps the hashes of its flags, see [FlagChanger].
	Changes FlagChanger
	// ChangeTags is set for a flag set that knows the tag of the flag change body, see [FlagChangeTagger].
	ChangeTags FlagChangeTagger
	// ChangeBodies is set for a flag set that keeps the flag change body, see [FlagChangeBodier].
	ChangeBodies FlagChangeBodier
	// ConfigTags is set for a flag set that knows the tag of the configuration answer, see [ConfigTagger].
	ConfigTags ConfigTagger
	// ConfigBodies is set for a flag set that keeps the encodings of the configuration answer, see [ConfigBodier].
	ConfigBodies ConfigBodier
	// Tagger is set for a flag set that tags its bulk evaluations, see [EvaluationTagger].
	Tagger EvaluationTagger
	// Values is set for a flag set that keeps the encodings of its values, see [ValueEncoder].
	Values ValueEncoder
	// Ordered is set for a flag set that evaluates in key order, see [OrderedEvaluator].
	Ordered OrderedEvaluator
	// Counters is set for a flag set that counts its evaluations on series resolved when the flag set was built, see
	// [FlagCounter].
	Counters FlagCounter
	// Spans is set for a flag set that knows the attributes of its evaluation spans, see [SpanAttributer].
	Spans SpanAttributer
	// Usage is set for a flag set that counts the answers that hold its flags for the usage records, see
	// [UsageCounter].
	Usage UsageCounter
	// Refresh is set for a flag set that names what a refresh for it looks at, see [RefreshScoped].
	Refresh RefreshScoped
}

// NoFlagSetCapabilities is the default of the method Capabilities of [FlagSet]: a flag set that has no optional
// behaviour embeds it. A type that has some defines the method itself, which wins over the embedded one.
type NoFlagSetCapabilities struct{}

// Capabilities returns none.
func (NoFlagSetCapabilities) Capabilities() FlagSetCapabilities { return FlagSetCapabilities{} }

// ResolverCapabilities is the optional behaviour of a [FlagSetResolver]: a nil field is a behaviour that the resolver
// has not.
type ResolverCapabilities struct {
	// Refresher is set for a resolver that polls its flag sources on request.
	Refresher Refresher
	// RefreshUnsupported is set for a resolver whose flag sets can not be refreshed on request.
	RefreshUnsupported RefreshUnsupported
}

// NoResolverCapabilities is the default of the method Capabilities of [FlagSetResolver].
type NoResolverCapabilities struct{}

// Capabilities returns none.
func (NoResolverCapabilities) Capabilities() ResolverCapabilities { return ResolverCapabilities{} }
