// Package valkeystore is the flag source of a Valkey (or Redis) server through valkey-go: a string key is an object (a
// flag set file or a flag file), read with STRLEN and GETRANGE and listed with SCAN. It lays the keys out as
// the redis store of the relay does, so a server that is filled for a connection of type redis reads the same through
// type valkey. It
// can also present the keys under a prefix, one flag for each key as GO Feature Flag lays them out, as one flag file.
// It builds no client of its own: the client is made by the connection (valkeydial), with the settings of the
// connection, pipelining included, and every multi-key read goes to it as one batch (DoMulti).
package valkeystore
