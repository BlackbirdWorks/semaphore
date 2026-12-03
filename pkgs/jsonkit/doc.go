// Package jsonkit is the JSON house style of the repository: the few named option sets that every call of
// encoding/json/v2 takes, and the [Number] type that keeps a number as it was written.
//
// encoding/json/v2 differs from the old encoding/json (v1) by default, and what a client, an SDK, another replica or a
// stored file can see must not change with the move. The sets are built from the options of the v2 and jsontext
// packages only, one reason each, and a call site uses a set instead of its own list:
//
//   - [Wire]: everything that leaves the process (HTTP bodies, exporter and notifier payloads, files, ids and ETags
//     that are hashes of an encoding).
//   - [Lenient]: input from clients, SDKs, flag files and the admin API, as lenient as v1 and GO Feature Flag are.
//   - [Strict]: configuration input that rejects what it does not know, where the code was strict before.
//
// The standard library is used as it is: calls read as [jsonv2.Marshal](value, jsonkit.Wire()). A test of
// internal/archtest fails for a call of Marshal or Unmarshal (and their Read, Write, Encode and Decode forms) with
// no option.
package jsonkit
