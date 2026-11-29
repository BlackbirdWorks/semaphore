// Package statedir keeps the last accepted manifest and its verified objects in a directory, so a restart serves
// the last content even when the store is unreachable, and costs one conditional GET (a 304) and no object GET
// when it is not.
//
// It plugs into the manifest reader through [Store.Hooks]: the reader stays ignorant of the file system. The
// design in short:
//
//   - Layout: VERSION, LOCK, manifest.json (an envelope: the ETag, the manifest, the checksums of its objects and
//     a digest of all of it) and objects/<sha256> (content addressed, mode 0600, directory 0700).
//   - With signature verification on, the envelope also holds the signature document that verified the manifest, so
//     a restart can verify the saved manifest offline. The digest is a check against damage, not against an attacker.
//   - Every file is written to a temporary file in its own directory, fsynced, renamed and the directory is
//     fsynced. Objects go first and the manifest last, so the manifest on disk never names an object that is not
//     there; garbage collection runs after the manifest rename.
//   - Everything read back is verified: the manifest by its digest and every object by its sha256. A file that
//     fails is ignored on its own: a bad object costs one GET, a bad manifest a cold start. Nothing unverified is
//     ever returned to the reader.
//   - The writes happen on one background writer fed latest-wins ([Store.Run]): [Store.Hooks] Save only queues,
//     so a slow disk never delays a poll. A failed write is reported in the state status, never stops polling and
//     is retried with the next snapshot.
//   - A directory has one owner at a time: an exclusive advisory lock (flock, on systems that have it) makes a
//     second process fail with [ErrLocked]. Without the lock two writers can delete each other's objects, and the
//     restore is then partial; nothing is corrupted, because every file is complete or absent and everything read
//     back is verified.
//   - A directory that is not ours is never touched: a symbolic link, a world-writable directory, foreign files
//     and no VERSION ([ErrUnsafe]), another layout version ([ErrForeignVersion]). [OpenOrDisable] turns those
//     refusals into hooks that only report them, so the relay runs without a state directory and never fails to
//     start.
//   - A restart publishes the restored snapshot first: names that were stale when the state was saved come back
//     stale with their old bytes.
//
// All file system access goes through the small [FS] and [Root] interfaces, so tests inject failures.
package statedir
