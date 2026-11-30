// Package directsource lets a relay run straight from flag files: it computes the manifest itself.
//
// A [Source] is a [manifestreader.ObjectStore] for one virtual manifest key. A read of that key runs a round: it
// lists the prefixes of the discovered sources, reads the objects whose marker moved, validates what it read with the
// code of the publisher (package controlplane) and returns the manifest that a publisher would have written for the
// same objects. The manifest reader polls it like a stored manifest, so the polling, the backoff, the cache directory,
// the last known good content, the swap and the readiness are the ones of the published way.
//
// A failure of one flag set file, or of a listing of one of its prefixes, is a problem of that file only: it keeps its
// last good version and the others go on. A failure of the listing of a source fails the round and keeps the previous
// generation (see [Source.Get]).
package directsource
