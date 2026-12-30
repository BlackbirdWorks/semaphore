// Package ofrepconformance validates HTTP responses from the Semaphore relay proxy
// against the vendored OpenFeature Remote Evaluation Protocol (OFREP) OpenAPI specification.
// See testdata/README.md for the pinned upstream commit and evaluationSuccess oneOf notes.
// Its tests also run the provider images of ../compose.yaml against the same in-process relay (build tag docker).
package ofrepconformance
