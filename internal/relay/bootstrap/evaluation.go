package bootstrap

// pathEvaluationMaxBodySize is the path of the limit of the body of the evaluation endpoints.
const pathEvaluationMaxBodySize = "server.evaluation.maxBodySize"

// MaxEvaluationBodySize is the largest value of server.evaluation.maxBodySize: 16 MiB, what the endpoint of the data
// collector takes by default. A body is read into memory, so the setting has an upper bound.
const MaxEvaluationBodySize = 16 << 20

// EvaluationEndpoints is the limits of a request of the evaluation endpoints: OFREP single and bulk, POST
// /v1/feature/{flagKey}/eval and POST /v1/allflags.
type EvaluationEndpoints struct {
	// MaxBodySize is the largest request body. Default 64KiB. A body over it is not read past the limit. The
	// two GO Feature Flag routes (/v1/feature/{flagKey}/eval and /v1/allflags) answer 413; the OFREP routes (single and
	// bulk) answer 400 with the error code INVALID_CONTEXT, as the OFREP document defines no 413. Zero, a negative
	// value and a value over [MaxEvaluationBodySize] are refused.
	MaxBodySize *ByteSize `json:"maxBodySize,omitempty" validate:"-" yaml:"maxBodySize,omitempty"`
}

// evaluation checks the limits of the evaluation endpoints.
func (v *validator) evaluation(evaluation *EvaluationEndpoints) {
	if evaluation.MaxBodySize != nil &&
		(*evaluation.MaxBodySize <= 0 || *evaluation.MaxBodySize > MaxEvaluationBodySize) {
		v.failf(pathEvaluationMaxBodySize, ErrInvalidValue,
			"expected a size from one byte up to 16MiB, such as \"64KiB\"")
	}
}
