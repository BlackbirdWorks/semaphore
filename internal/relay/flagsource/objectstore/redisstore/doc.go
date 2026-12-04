// Package redisstore is the flag source of a Redis server: a string key is an object (a flag set file or a flag file),
// read with GET and listed with SCAN. It can also present the keys under a prefix, one flag for each key as GO Feature
// Flag lays them out, as one flag file. It builds no client: the client comes from the connection (redisdial).
package redisstore
