// Package mongoschema is for the MongoDB usage store adapter and the MongoDB usage exporter, not for application code:
// it is what they share, so that a document that one writes is the document that the other reads (the collection
// names, the ordered _id keys, the field paths, the bounds on names) and the reduction of a driver error to a class of
// package store. It carries no compatibility promise: import package store for the classes and the adapter package
// mongostore to read.
package mongoschema
