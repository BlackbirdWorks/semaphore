package bootstrap

// ConfigSync is what a client may ask of the flag sources: the OFREP bulk evaluation with the flagConfigEtag or
// flagConfigLastModified of a change notification makes the relay check its flag sources before it answers.
type ConfigSync struct {
	// MinInterval is the shortest time between two checks that requests start, for the whole relay. Default 1s; at
	// least 1s and at most the poll interval of the flag sets.
	MinInterval *Duration `json:"minInterval,omitempty" validate:"-" yaml:"minInterval,omitempty"`
	// AllowAnonymous lets a caller without an API key (the public flag set) start a check. Default false: its
	// parameters are ignored and it is answered from what the relay has.
	AllowAnonymous bool `json:"allowAnonymous,omitzero" validate:"-" yaml:"allowAnonymous,omitempty"`
}
