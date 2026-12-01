// Package filebatch writes a batch of evaluation events to a file: the file name from a template, and the content in
// JSON lines, CSV or Parquet. The file exporter writes the file where it is wanted; the exporters of the object
// stores (S3, Google Cloud Storage, Azure Blob Storage) write it to a temporary directory and upload it. The package
// is theirs to share: no exporter imports another.
package filebatch
