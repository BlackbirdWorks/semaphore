package bootstrap

import (
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// storeConnection checks a redis or valkey connection.
func (v *validator) storeConnection(path string, conn Connection) {
	var (
		addresses []string
		tlsCfg    *StoreTLS
		password  Secret
		prefix    string
		sentinel  StoreSentinel
	)

	switch {
	case conn.Redis != nil:
		r := conn.Redis
		addresses, tlsCfg, password, prefix, sentinel = r.Addresses, r.TLS, r.Password, r.KeyPrefix, r.Sentinel

		v.redisSettings(path, r)

		if sentinel.IsSet() && r.Cluster {
			v.failf(path+".cluster", ErrNotAllowed, "not with sentinel: sentinel mode is not a cluster")
		}
	case conn.Valkey != nil:
		valkeyConn := conn.Valkey
		addresses, tlsCfg = valkeyConn.Addresses, valkeyConn.TLS
		password, prefix, sentinel = valkeyConn.Password, valkeyConn.KeyPrefix, valkeyConn.Sentinel

		v.valkeySettings(path, valkeyConn)
		v.redisFlagFiles(path, valkeyConn.FlagFiles)

		if sentinel.IsSet() && valkeyConn.ForceSingleClient {
			v.failf(path+".forceSingleClient", ErrNotAllowed, "not with sentinel: the sentinels find the master")
		}
	}

	switch {
	case sentinel.IsSet() && len(addresses) > 0:
		v.failf(path+".addresses", ErrNotAllowed,
			"not with sentinel: the sentinels are sentinel.addresses and the master is found through them")
	case sentinel.IsSet():
		v.sentinel(path+".sentinel", &sentinel)
	case len(addresses) == 0:
		v.fail(path+".addresses", ErrMissingValue)
	}

	v.hostPorts(path+".addresses", addresses)
	v.secret(path+".password", password)
	v.storeTLS(path+".tls", tlsCfg)

	if strings.ContainsAny(prefix, " \t\r\n") {
		v.failf(path+".keyPrefix", ErrInvalidValue, "expected no white space")
	}
}

// sentinel checks the Sentinel setting of a connection: a master name, at least one sentinel address, and no inline
// secret.
func (v *validator) sentinel(path string, sentinel *StoreSentinel) {
	unprintable := func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }

	switch {
	case sentinel.MasterName == "":
		v.fail(path+".masterName", ErrMissingValue)
	case strings.ContainsFunc(sentinel.MasterName, unprintable):
		v.failf(path+".masterName", ErrInvalidValue, "expected a name without white space")
	}

	if len(sentinel.Addresses) == 0 {
		v.fail(path+".addresses", ErrMissingValue)
	}

	v.hostPorts(path+".addresses", sentinel.Addresses)
	v.secret(path+".password", sentinel.Password)
}

// hostPorts checks a list of host:port addresses: each is well formed and none repeats.
func (v *validator) hostPorts(path string, addresses []string) {
	seen := map[string]int{}

	for i, address := range addresses {
		base := path + "[" + strconv.Itoa(i) + "]"

		if strings.ContainsFunc(address, unicode.IsSpace) {
			v.failf(base, ErrInvalidValue, "expected host:port without white space")
		} else {
			v.hostPort(base, address)
		}

		if first, dup := seen[address]; dup {
			v.failf(base, ErrDuplicateName, "same address as addresses[%d]", first)
		}

		seen[address] = i
	}
}

func (v *validator) redisSettings(path string, r *RedisConnection) {
	if r.DB < 0 {
		v.failf(path+".db", ErrInvalidValue, "expected a number from 0")
	}

	if r.PoolSize != nil && *r.PoolSize < 1 {
		v.failf(path+".poolSize", ErrInvalidValue, "expected an integer from 1")
	}

	if r.MaxRetries != nil && *r.MaxRetries < -1 {
		v.failf(path+".maxRetries", ErrInvalidValue, "expected an integer from -1 (-1 turns the retries off)")
	}

	if tm := r.Timeouts; tm != nil {
		for _, timeout := range []struct {
			value *Duration
			name  string
		}{{tm.Connect, "connect"}, {tm.Read, "read"}, {tm.Write, "write"}} {
			if timeout.value != nil && time.Duration(*timeout.value) < redisproto.MinSocketTimeout {
				v.failf(path+".timeouts."+timeout.name, ErrInvalidValue, "expected a duration of at least %s",
					redisproto.MinSocketTimeout)
			}
		}
	}

	if r.DB != 0 && (r.Cluster || len(r.Addresses) > 1) {
		v.failf(path+".db", ErrNotAllowed, "a cluster has no database number")
	}

	v.redisFlagFiles(path, r.FlagFiles)
}

// redisFlagFiles checks the virtual flag files of a redis connection: each has its own clean key, which ends in .json.
func (v *validator) redisFlagFiles(path string, files []RedisFlagFile) {
	seen := map[string]int{}

	for i, file := range files {
		base := path + ".flagFiles[" + strconv.Itoa(i) + "]"

		switch {
		case file.Key == "":
			v.fail(base+".key", ErrMissingValue)
		case !storekit.ValidCloudKey(file.Key) || !strings.HasSuffix(strings.ToLower(file.Key), ".json"):
			v.failf(base+".key", ErrInvalidValue, "expected a clean relative key that ends in .json")
		}

		if len(file.Prefix) > storekit.MaxCloudKeyBytes || strings.ContainsFunc(file.Prefix, unicode.IsControl) {
			v.failf(base+".prefix", ErrInvalidValue, "expected a prefix without control characters, at most %d bytes",
				storekit.MaxCloudKeyBytes)
		}

		if first, dup := seen[file.Key]; dup && file.Key != "" {
			v.failf(base+".key", ErrDuplicateKey, "same key as flagFiles[%d]", first)
		}

		seen[file.Key] = i
	}
}

func (v *validator) valkeySettings(path string, conn *ValkeyConnection) {
	v.oneOf(path+".pipelining", conn.Pipelining, PipeliningAlways, PipeliningAuto)

	if conn.BlockingPipeline < 0 {
		v.failf(path+".blockingPipeline", ErrInvalidValue, "expected an integer from 0")
	}

	if tm := conn.Timeouts; tm != nil && tm.IO != nil {
		if d := time.Duration(*tm.IO); d < redisproto.MinConnWriteTimeout || d > redisproto.MaxConnWriteTimeout {
			v.failf(path+".timeouts.io", ErrInvalidValue, "expected a duration from 1s to 1m")
		} else if look := lookupTimeoutOf(conn.LookupTimeout); d < look {
			v.failf(path+".timeouts.io", ErrInvalidValue,
				"expected at least lookupTimeout (%s): a connection deadline below it cuts healthy replies", look)
		}
	}

	if conn.DB < 0 {
		v.failf(path+".db", ErrInvalidValue, "expected a number from 0")
	}

	if conn.DB != 0 && len(conn.Addresses) > 1 {
		v.failf(path+".db", ErrNotAllowed, "a cluster has no database number")
	}

	if conn.ForceSingleClient && len(conn.Addresses) > 1 {
		v.failf(path+".forceSingleClient", ErrNotAllowed, "one address only")
	}
}

func (v *validator) storeTLS(path string, t *StoreTLS) {
	if t == nil || t.Enable {
		return
	}

	if t.CABundleFile != "" {
		v.failf(path+".caBundleFile", ErrNotAllowed, "tls.enable is false")
	}

	if t.ServerName != "" {
		v.failf(path+".serverName", ErrNotAllowed, "tls.enable is false")
	}
}

func (v *validator) positiveInt(path string, n *int) {
	if n != nil && *n < 1 {
		v.failf(path, ErrInvalidValue, "expected an integer from 1")
	}
}

// segments checks the segments section.
func (v *validator) segments() {
	segs := v.cfg.Segments
	if segs == nil {
		return
	}

	res := segs.Resolver
	v.positiveInt("segments.resolver.maxOverdue", res.MaxOverdue)
	v.positiveInt("segments.resolver.maxIdBytes", res.MaxIDBytes)
	v.tuning("segments.resolver.default", &res.Default)
}

func (v *validator) tuning(path string, t *SegmentTuning) {
	if t.Normalize != "" {
		v.oneOf(path+".normalize", t.Normalize, NormalizeNone, NormalizeTrimLower)
	}

	v.positiveInt(path+".maxEntries", t.MaxEntries)
	v.positiveInt(path+".shards", t.Shards)
	v.positiveInt(path+".breakerFailures", t.BreakerFailures)
}

// lookupTimeoutOf is the lookup timeout of a connection with the default applied.
func lookupTimeoutOf(d *Duration) time.Duration {
	if d == nil {
		return DefaultLookupTimeout
	}

	return time.Duration(*d)
}
