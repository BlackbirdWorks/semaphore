package bootstrap

// StoreTLS is the TLS setting of a redis or valkey connection. TLS is off unless Enable is true.
type StoreTLS struct {
	// ServerName overrides the name the server certificate is checked against.
	ServerName string `json:"serverName,omitempty" yaml:"serverName,omitempty"`
	// CABundleFile is a PEM file of certificate authorities trusted in addition to the system roots.
	CABundleFile string `json:"caBundleFile,omitempty" yaml:"caBundleFile,omitempty"`
	Enable       bool   `json:"enable,omitzero"        yaml:"enable,omitempty"`
}

// RedisTimeouts are the go-redis timeouts of a redis connection. An unset timeout keeps the go-redis default.
type RedisTimeouts struct {
	// Connect is the dial timeout (TCP and TLS), 1s or more.
	Connect *Duration `json:"connect,omitempty" yaml:"connect,omitempty"`
	// Read is the timeout of a socket read, 1s or more. It also bounds the handshake that opens a connection.
	Read *Duration `json:"read,omitempty" yaml:"read,omitempty"`
	// Write is the timeout of a socket write, 1s or more. It also bounds the handshake that opens a connection.
	Write *Duration `json:"write,omitempty" yaml:"write,omitempty"`
}

// ValkeyTimeouts are the valkey-go timeouts of a valkey connection. An unset timeout keeps the valkey-go default.
type ValkeyTimeouts struct {
	// Connect is the dial timeout.
	Connect *Duration `json:"connect,omitempty" yaml:"connect,omitempty"`
	// IO is the read and write timeout of each connection (valkey-go `ConnWriteTimeout`), from 1s to 1m, and not
	// below lookupTimeout. It also bounds the handshake that opens a connection (together with the connect timeout).
	// Unset means ten lookup timeouts, at least 1s.
	IO *Duration `json:"io,omitempty" yaml:"io,omitempty"`
}

// StoreSentinel is the Sentinel setting of a redis or valkey connection: the master is found through the sentinels
// that watch it, and the connection follows it when a failover moves it. The connection reads and writes the master
// only, never a replica. The sentinels and the master share the tls setting of the connection; the password of the
// connection is the one of the master, and the sentinel has its own below.
type StoreSentinel struct {
	// Password is the secret reference of the password of the sentinels (never inline). Unset means the sentinels need
	// none.
	Password Secret `json:"password,omitzero" yaml:"password,omitempty"`
	// Addresses are the host:port of the sentinels, at least one. Three or more keep a failover possible when one is
	// down.
	Addresses []string `json:"addresses" yaml:"addresses"`
	// MasterName is the name of the master that the sentinels monitor (the first word of the sentinel monitor line).
	MasterName string `json:"masterName" yaml:"masterName"`
	// Username is the ACL user of the sentinels. Unset means the default user.
	Username string `json:"username,omitempty" yaml:"username,omitempty"`
}

// IsSet reports whether the connection says anything about sentinels: a connection with a sentinel setting finds its
// master through them. The setting is a value, not a pointer, so that no formatting verb can print the secret inside.
func (s *StoreSentinel) IsSet() bool {
	return s.MasterName != "" || len(s.Addresses) > 0 || s.Username != "" || s.Password.IsSet()
}

// RedisConnection is a connection of type redis: a store of dynamic segments and of flag set files and flag files,
// reached through go-redis. One connection serves the segments and the flags.
type RedisConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *StoreTLS      `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *RedisTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	// Client sets any other option of the go-redis client (`UniversalOptions`) of this connection, by the name go-redis
	// gives it (MinIdleConns or minIdleConns). The decoding is strict and typed. A key that has a setting of its own
	// above (addresses, sentinel, db, cluster, username, password, tls, poolSize, maxRetries, timeouts) is refused, and so is
	// every credential. A different client behaviour is a second connection.
	Client map[string]any `json:"client,omitempty" yaml:"client,omitempty"`
	// Atomic sends the existence check and SMISMEMBER of a set segment in one MULTI/EXEC. Unset means on; it only
	// matters with segments.missingKey unknown. On a cluster each set is a transaction of its own.
	Atomic *bool `json:"atomic,omitempty" yaml:"atomic,omitempty"`
	// MaxRetries is the go-redis `MaxRetries`: -1 turns the retries off. Unset keeps the go-redis default.
	MaxRetries *int `json:"maxRetries,omitempty" jsonschema:"minimum=-1" yaml:"maxRetries,omitempty"`
	// PoolSize is the go-redis `PoolSize`. Unset keeps the go-redis default.
	PoolSize *int `json:"poolSize,omitempty" jsonschema:"minimum=1" yaml:"poolSize,omitempty"`
	// LookupTimeout bounds one lookup call to the store. Unset means 100ms.
	LookupTimeout *Duration `json:"lookupTimeout,omitempty" yaml:"lookupTimeout,omitempty"`
	Type          string    `json:"type"                    jsonschema:"enum=redis"        yaml:"type"`
	Username      string    `json:"username,omitempty"      yaml:"username,omitempty"`
	// KeyPrefix is the default prefix of the keys of the segments. Unset means semaphore:segment:.
	KeyPrefix string `json:"keyPrefix,omitempty" yaml:"keyPrefix,omitempty"`
	Password  Secret `json:"password,omitzero"   yaml:"password,omitempty"`
	// FlagFiles are the flag files of the layout of GO Feature Flag: one flag for each key under a prefix. They are for
	// flag sources only.
	FlagFiles []RedisFlagFile `json:"flagFiles,omitempty" yaml:"flagFiles,omitempty"`
	// Sentinel finds the master through Redis Sentinel instead of addresses: the two exclude each other, and so does
	// cluster. Reads and writes go to the master.
	Sentinel StoreSentinel `json:"sentinel,omitzero" yaml:"sentinel,omitempty"`
	// Addresses are host:port. One address is a single node; several are a cluster.
	Addresses []string `json:"addresses,omitempty" yaml:"addresses,omitempty"`
	// DB is the database number. It does not apply to a cluster.
	DB int `json:"db,omitzero" jsonschema:"minimum=0" yaml:"db,omitempty"`
	// Cluster makes a single address a cluster (a configuration endpoint). Several addresses are a cluster already.
	Cluster bool `json:"cluster,omitzero" yaml:"cluster,omitempty"`
	// Script makes the atomic check one Lua script instead of MULTI/EXEC. It has no effect with atomic false.
	Script bool `json:"script,omitzero" yaml:"script,omitempty"`
}

// Pipelining modes of a valkey connection.
const (
	PipeliningAlways = "always"
	PipeliningAuto   = "auto"
)

// ValkeyConnection is a connection of type valkey: a store of dynamic segments and of flag set files and flag files,
// reached through valkey-go. One connection serves the segments and the flags: both are dialled from its settings, so
// the pipelining, the pools and the timeouts of the connection are the ones of the flag source too.
type ValkeyConnection struct {
	RequestLimit `yaml:",inline"`

	TLS      *StoreTLS       `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *ValkeyTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	// Client sets any other option of the valkey-go client (`ClientOption`) of this connection, by the name valkey-go
	// gives it (MaxFlushDelay or maxFlushDelay). The decoding is strict and typed. A key that has a setting of its own
	// above (addresses, sentinel, username, password, tls, pipelining, blockingPipeline, retry, forceSingleClient, timeouts)
	// is refused, and so is every credential. A different client behaviour is a second connection.
	Client map[string]any `json:"client,omitempty" yaml:"client,omitempty"`
	// Atomic sends the existence check and SMISMEMBER of a set segment in one MULTI/EXEC. Unset means on; it only
	// matters with segments.missingKey unknown. The transaction goes to the primary.
	Atomic *bool `json:"atomic,omitempty" yaml:"atomic,omitempty"`
	// LookupTimeout bounds one lookup call to the store. Unset means 100ms.
	LookupTimeout *Duration `json:"lookupTimeout,omitempty" yaml:"lookupTimeout,omitempty"`
	Type          string    `json:"type"                    jsonschema:"enum=valkey"       yaml:"type"`
	Username      string    `json:"username,omitempty"      yaml:"username,omitempty"`
	// Pipelining is auto (default) or always. auto is the valkey-go default: a call that is alone on a connection is
	// sent and read directly, and the background pipeline starts under concurrent load. always reads in the background
	// even for a lone call.
	Pipelining string `json:"pipelining,omitempty" yaml:"pipelining,omitempty"`
	// KeyPrefix is the default prefix of the keys of the segments. Unset means semaphore:segment:.
	KeyPrefix string `json:"keyPrefix,omitempty" yaml:"keyPrefix,omitempty"`
	Password  Secret `json:"password,omitzero"   yaml:"password,omitempty"`
	// FlagFiles are the flag files of the layout of GO Feature Flag: one flag for each key under a prefix. They are for
	// flag sources only.
	FlagFiles []RedisFlagFile `json:"flagFiles,omitempty" yaml:"flagFiles,omitempty"`
	// Sentinel finds the master through Redis Sentinel instead of addresses: the two exclude each other. Reads and
	// writes go to the master.
	Sentinel StoreSentinel `json:"sentinel,omitzero" yaml:"sentinel,omitempty"`
	// Addresses are host:port. valkey-go finds out whether they are a cluster.
	Addresses []string `json:"addresses,omitempty" yaml:"addresses,omitempty"`
	// DB is the database number. It does not apply to a cluster.
	DB int `json:"db,omitzero" jsonschema:"minimum=0" yaml:"db,omitempty"`
	// BlockingPipeline is the number of commands of one call from which valkey-go uses a dedicated connection.
	// Zero (default) means never.
	BlockingPipeline int `json:"blockingPipeline,omitzero" jsonschema:"minimum=0" yaml:"blockingPipeline,omitempty"`
	// ForceSingleClient keeps valkey-go from probing for a cluster when one address is given.
	ForceSingleClient bool `json:"forceSingleClient,omitzero" yaml:"forceSingleClient,omitempty"`
	// Retry lets valkey-go send a read again after a network error (and keep trying while a server is loading, until the
	// deadline of the read). Default false.
	Retry bool `json:"retry,omitzero" yaml:"retry,omitempty"`
}
