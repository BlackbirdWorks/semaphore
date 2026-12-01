// Package filestore is the [objectstore.ObjectStore] and [objectstore.Lister] on a directory of the local file system
// (a volume mount, a ConfigMap). A key is a clean relative path below the root; a read is one streaming pass and a
// listing is a walk of the directory of the prefix.
package filestore
