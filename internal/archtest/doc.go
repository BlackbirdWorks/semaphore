// Package archtest holds the architecture checks of the repository: rules about the shape of the code that the
// compiler and the linters do not enforce, run as Go tests so that the existing CI job finds them.
//
// [CheckAssertions] is the first one: optional behaviour of a port (a store, a retriever, an exporter, a notifier, a
// segment provider) is part of the port, not discovered by a type assertion at the place of use. See
// docs/dev/architecture.md (rule 2 of "The rules") and docs/dev/ports-and-capabilities.md for the rule and for how
// to add a capability to a port.
//
// [CheckLayers] is the second: the packages are in layers, and an import goes inward only. The layers are data (a
// [LayerSpec]), and an import that breaks the rule is listed in an allow-list with its reason, which only shrinks.
package archtest
