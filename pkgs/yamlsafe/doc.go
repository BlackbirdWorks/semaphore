// Package yamlsafe reads YAML with the library's panics given back as errors. yaml.v3 panics on a few documents that
// are well formed but cannot be built, for example a merge key (`<<`) whose mapping holds a key that is not hashable
// (`1: {<<,000,{}}`: "hash of unhashable type"). A document from a flag source, or from a file that is read again while
// the process runs, must not stop the work that reads it.
package yamlsafe
