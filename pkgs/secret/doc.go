// Package secret holds a value that must never reach a log line, an error, a dump or an encoded document. [Sealed]
// wraps a value of any type, and [Secret] is the form for a string credential. Whatever the fmt verb, the JSON, text
// or YAML encoder or the slog handler, a sealed value prints a fixed marker. The content comes out of [Sealed.Reveal]
// only, where the caller really needs it.
package secret
