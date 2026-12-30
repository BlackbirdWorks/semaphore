// Package ofrepconformance validates HTTP responses from the Semaphore relay proxy
// against the vendored OpenFeature Remote Evaluation Protocol (OFREP) OpenAPI specification.
// See testdata/README.md for the pinned upstream commit and evaluationSuccess oneOf notes.
// With the build tag docker its tests also drive the provider clients of the images of ../compose.yaml against an
// in-process relay.
package ofrepconformance
