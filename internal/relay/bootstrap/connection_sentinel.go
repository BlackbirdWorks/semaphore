package bootstrap

// StoreSentinel is the Sentinel setting of a redis or valkey connection: the master is found through the sentinels
// that watch it, and the connection follows it when a failover moves it. The connection reads and writes the master
// only, never a replica. The sentinels and the master share the tls setting of the connection; the password of the
// connection is the one of the master, and the sentinel has its own below.
type StoreSentinel struct {
	// Addresses are the host:port of the sentinels, at least one. Three or more keep a failover possible when one is
	// down.
	Addresses []string `json:"addresses" validate:"filled,dive,nospace,excludes=@,hostport" yaml:"addresses"`
	// MasterName is the name of the master that the sentinels monitor (the first word of the sentinel monitor line).
	MasterName string `json:"masterName" validate:"required,printable" yaml:"masterName"`
	// Username is the ACL user of the sentinels. Unset means the default user.
	Username string `json:"username,omitempty" validate:"-" yaml:"username,omitempty"`
	// Password is the secret reference of the password of the sentinels (never inline). Unset means the sentinels need
	// none.
	Password Secret `json:"password,omitzero" yaml:"password,omitempty"`
}

// IsSet reports whether the connection says anything about sentinels: a connection with a sentinel setting finds its
// master through them. The setting is a value, not a pointer, so that no formatting verb can print the secret inside.
func (s *StoreSentinel) IsSet() bool {
	return s.MasterName != "" || len(s.Addresses) > 0 || s.Username != "" || s.Password.IsSet()
}
