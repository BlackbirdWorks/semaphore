// Package schemadoc turns the JSON Schemas of the repository into the Markdown schema reference of the documentation.
//
// Keys flattens a schema into one entry per key path. Render writes the reference page from the schemas of the
// bootstrap file, the flag set file and the segments file. ControlPlaneSchemas generates the schemas of the last two
// from the Go types of the flagsource and controlplane packages and their comments.
package schemadoc
