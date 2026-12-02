// Package redisadmin is the go-redis implementation of the [segmentadmin.Store] port: the write side of a dynamic
// segment on a single Redis node or a cluster. It is an adapter: the port, the import and the edit logic are in
// segmentadmin, the Lua scripts too, so that this package and valkeyadmin run the same ones and never import each
// other.
package redisadmin
