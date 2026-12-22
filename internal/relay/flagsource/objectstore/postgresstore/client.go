package postgresstore

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// The ends of the ranges of the section.
const (
	poolMax        = 64
	lifetimeMax    = 24 * time.Hour
	jitterMax      = time.Hour
	healthMax      = time.Hour
	connectMax     = time.Minute
	secondFloor    = time.Second
	applicationMax = 63
)

// The values that the startup parameters of the section take, compiled once.
var (
	timeoutValue         = regexp.MustCompile(`^\d{1,9}(ms|s|min|h)?$`)
	applicationNameValue = regexp.MustCompile(`^[\x20-\x7e]{1,` + strconv.Itoa(applicationMax) + `}$`)
)

// ClientSettings are the keys of the client section of a postgresql connection: the plain values of the pool of the
// driver and the startup parameters of the session that are safe for a store that only reads. The section is decoded
// into this struct, not into the driver configuration: the host, the port, the database, the user, the password, TLS,
// the fallbacks, the target session attributes (a replica read can answer with an older state), the Kerberos name, the
// functions and the hooks are not fields of it, so no key reaches them, and the decoder lists the valid keys.
type ClientSettings struct {
	// RuntimeParams are startup parameters of the session. Only the names of [allowedRuntimeParams] are accepted.
	RuntimeParams map[string]string
	// MaxConns is the largest number of connections of the pool; MinConns and MinIdleConns are the numbers that the
	// pool keeps open and idle.
	MaxConns     int32
	MinConns     int32
	MinIdleConns int32
	// MaxConnLifetime closes a connection after that age (plus up to MaxConnLifetimeJitter); MaxConnIdleTime closes one
	// that stayed idle that long.
	MaxConnLifetime       time.Duration
	MaxConnLifetimeJitter time.Duration
	MaxConnIdleTime       time.Duration
	// HealthCheckPeriod is the time between the checks of the idle connections.
	HealthCheckPeriod time.Duration
	// ConnectTimeout bounds the opening of one connection.
	ConnectTimeout time.Duration
}

// allowedRuntimeParams are the startup parameters that the section may set, with what each one takes.
func allowedRuntimeParams() map[string]*regexp.Regexp {
	return map[string]*regexp.Regexp{
		"application_name":                    applicationNameValue,
		"statement_timeout":                   timeoutValue,
		"lock_timeout":                        timeoutValue,
		"idle_in_transaction_session_timeout": timeoutValue,
	}
}

// ClientPolicy gives every number of [ClientSettings] its range. A test walks the struct and fails for a numeric field
// without one.
func ClientPolicy() optyaml.Policy {
	return optyaml.Policy{
		Bounds: map[string]optyaml.Range{
			"MaxConns":              {Min: 1, Max: poolMax},
			"MinConns":              {Min: 0, Max: poolMax},
			"MinIdleConns":          {Min: 0, Max: poolMax},
			"MaxConnLifetime":       {Min: int64(secondFloor), Max: int64(lifetimeMax)},
			"MaxConnLifetimeJitter": {Min: 0, Max: int64(jitterMax)},
			"MaxConnIdleTime":       {Min: int64(secondFloor), Max: int64(lifetimeMax)},
			"HealthCheckPeriod":     {Min: int64(secondFloor), Max: int64(healthMax)},
			"ConnectTimeout":        {Min: int64(secondFloor), Max: int64(connectMax)},
		},
	}
}

// ApplyClient sets the pool and the session of the driver configuration from the client section, all or nothing: the
// keys that the section does not name keep the value the setting already has. The errors name the path of the key and
// never a value.
func ApplyClient(poolCfg *pgxpool.Config, raw map[string]any) error {
	if len(raw) == 0 {
		return nil
	}

	conn := poolCfg.ConnConfig
	settings := ClientSettings{
		MaxConns: poolCfg.MaxConns, MinConns: poolCfg.MinConns, MinIdleConns: poolCfg.MinIdleConns,
		MaxConnLifetime: poolCfg.MaxConnLifetime, MaxConnLifetimeJitter: poolCfg.MaxConnLifetimeJitter,
		MaxConnIdleTime: poolCfg.MaxConnIdleTime, HealthCheckPeriod: poolCfg.HealthCheckPeriod,
		ConnectTimeout: conn.ConnectTimeout,
	}

	err := optyaml.Decode(&settings, raw, ClientPolicy())
	if err != nil {
		return fmt.Errorf("decode client settings: %w", err)
	}

	err = checkClient(&settings)
	if err != nil {
		return err
	}

	poolCfg.MaxConns, poolCfg.MinConns, poolCfg.MinIdleConns = settings.MaxConns, settings.MinConns, settings.MinIdleConns
	poolCfg.MaxConnLifetime, poolCfg.MaxConnLifetimeJitter = settings.MaxConnLifetime, settings.MaxConnLifetimeJitter
	poolCfg.MaxConnIdleTime, poolCfg.HealthCheckPeriod = settings.MaxConnIdleTime, settings.HealthCheckPeriod
	conn.ConnectTimeout = settings.ConnectTimeout

	if conn.RuntimeParams == nil {
		conn.RuntimeParams = map[string]string{}
	}

	maps.Copy(conn.RuntimeParams, settings.RuntimeParams)

	return nil
}

// CheckSettings checks a client section as the store does when it starts, on the pool setting that the store starts
// from (the defaults of the store; the pool sizes of a URI are checked when the store starts), with no URI, secret or
// connection. It is for the check of a file before the relay starts.
func CheckSettings(poolCfg *pgxpool.Config, raw map[string]any) error {
	poolCfg.MaxConns, poolCfg.MinConns = maxConns, 0

	// A section without maxConns meets the maximum of the URI at start-up (pool_max_conns), which is not known here: the
	// comparison of the minimums with it is left to the start; the bounds of each field are checked.
	if _, set := raw["maxConns"]; !set {
		poolCfg.MaxConns = poolMax
	}

	return ApplyClient(poolCfg, raw)
}

// checkClient checks what the ranges cannot say: the pool sizes against each other and the startup parameters.
func checkClient(settings *ClientSettings) error {
	if settings.MinConns > settings.MaxConns {
		return fmt.Errorf("client.minConns: %w: expected at most maxConns", optyaml.ErrSetting)
	}

	if settings.MinIdleConns > settings.MaxConns {
		return fmt.Errorf("client.minIdleConns: %w: expected at most maxConns", optyaml.ErrSetting)
	}

	allowed := allowedRuntimeParams()

	for _, name := range slices.Sorted(maps.Keys(settings.RuntimeParams)) {
		pattern, ok := allowed[name]
		if !ok {
			return fmt.Errorf("client.runtimeParams.%s: %w: refused: only %s can be set", name, optyaml.ErrSetting,
				strings.Join(slices.Sorted(maps.Keys(allowed)), ", "))
		}

		if !pattern.MatchString(settings.RuntimeParams[name]) {
			return fmt.Errorf(
				"client.runtimeParams.%s: %w: the value is not valid for this parameter",
				name,
				optyaml.ErrSetting,
			)
		}
	}

	return nil
}
