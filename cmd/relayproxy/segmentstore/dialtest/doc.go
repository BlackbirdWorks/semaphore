// Package dialtest is the test support of the kinds of segment store (`segmentstore.Kind`): a loopback store that
// speaks enough RESP for go-redis and valkey-go, and the cases that every kind must pass, run by the tests of each
// kind (`redisdial`, `valkeydial`) in its own package, so that each is measured by its own tests.
package dialtest
