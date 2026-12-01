// Package storekit holds what several object stores share and that names no cloud SDK: the rules of a key, the bounded
// read of a body, the whole-second time rule of S3, and the rules and the transport of the HTTP and the cloud stores
// (settings limits, redirect policy, Retry-After, the mapping of a status to a result). The bootstrap file checks its
// settings against the same rules.
package storekit
