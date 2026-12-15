// Package connectcheck checks each connection of the bootstrap file once at the start and logs one line for it: it can
// connect, or it cannot and why. The check never stops the relay and never delays it: the checks run in the
// background, each under its own bound, and a failure is a warning. It has no client library: the adapter of each kind
// supplies the call ([Target.Check]) and reports a failure with [Fail] or lets [Classify] read the typed errors of the
// standard library.
//
// No line, metric or error holds a secret: the endpoint is built by the caller from typed fields, and the cause of a
// failure is a fixed phrase of its class, never the text of the client (which may echo an address or a credential).
package connectcheck
