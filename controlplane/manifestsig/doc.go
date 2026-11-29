// Package manifestsig signs and verifies the bytes of a control-plane manifest with ed25519 (standard library
// only). A signature is a detached document stored next to the manifest at [KeyFor] (the manifest key plus
// ".sig"); the publisher writes it, the relay reader verifies it when it is told to.
//
// What is signed: the exact bytes of the manifest as stored, never a re-marshalled form. The manifest lists the
// SHA-256 checksum of every object it names and the reader checks each download against it, so a valid
// signature over the manifest covers the whole generation.
//
// The signature document is JSON, versioned, and holds a short list of signatures (see [Document]): the
// publisher writes it before the manifest and keeps the signatures of the last few manifests in it, so a reader
// that sees the old manifest, or the new one, finds a signature of the bytes it holds. Each entry names the
// SHA-256 of the manifest it signs (a lookup hint: the signature itself is always checked over the bytes read),
// the algorithm, a key id and the signature in base64. Rotation: publish with a new key while the readers trust
// both ids.
//
// A signature does not give rollback protection: an old manifest keeps its valid signature.
package manifestsig
