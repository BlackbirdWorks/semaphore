package bootstrap

// pathEvaluationMaxBodySize is the path of the limit of the body of the evaluation endpoints.
const pathEvaluationMaxBodySize = "server.evaluation.maxBodySize"

// EvaluationEndpoints is the limits of a request of the evaluation endpoints: OFREP single and bulk, POST
// /v1/feature/{flagKey}/eval and POST /v1/allflags.
type EvaluationEndpoints struct {
	// MaxBodySize is the largest request body. Default 64KiB. A body over it is answered 413 and is not read past the
	// limit. Zero and a negative value are refused.
	MaxBodySize *ByteSize `json:"maxBodySize,omitempty" validate:"-" yaml:"maxBodySize,omitempty"`
}

// evaluation checks the limits of the evaluation endpoints.
func (v *validator) evaluation(evaluation *EvaluationEndpoints) {
	if evaluation.MaxBodySize != nil && *evaluation.MaxBodySize <= 0 {
		v.failf(pathEvaluationMaxBodySize, ErrInvalidValue, "expected a size of at least one byte, such as \"64KiB\"")
	}
}
