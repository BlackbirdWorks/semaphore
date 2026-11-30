// Package archtest holds the architecture checks of the repository: rules about the shape of the code that the
// compiler and the linters do not enforce, run as Go tests so that the existing CI job finds them.
//
// [CheckAssertions] is the first one: optional behaviour of a port (a store, a retriever, an exporter, a notifier, a
// segment provider) is part of the port, not discovered by a type assertion at the place of use. See
// docs/dev/architecture.md for the rule and for how to add a capability to a port.
package archtest
