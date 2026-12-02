// Package valkeyadmin is the valkey-go implementation of the [segmentadmin.Store] port: the write side of a dynamic
// segment on a Valkey node, a sentinel set or a cluster. It is an adapter: the port, the import and the edit logic
// are in segmentadmin, the Lua scripts too, so that this package and redisadmin run the same ones and never import
// each other.
package valkeyadmin
