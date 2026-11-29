package publish

import (
	"errors"
	"fmt"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/internal/connection"
)

// Defaults of the explicit target flags.
const (
	defaultChannel    = "stable"
	defaultConnection = "control"
)

// Errors of the target resolution. Test them with [errors.Is].
var (
	// ErrNoControlPlane is returned when the bootstrap file has no controlPlane section.
	ErrNoControlPlane = errors.New("the bootstrap file has no controlPlane section")
	// ErrNotS3 is returned when the control-plane connection is neither an S3 nor a file connection.
	ErrNotS3 = errors.New("the controlPlane connection is neither an s3 nor a file connection")
)

// targetFlags are the flags that say where to publish.
type targetFlags struct {
	config      string
	bucket      string
	prefix      string
	region      string
	endpoint    string
	channel     string
	connection  string
	manifestKey string
	signKeyID   string
	signKeyFile string
	signKeyEnv  string
	// trustedKeys are "id=file" entries: public keys that rollback and promote trust besides the one of the signer.
	trustedKeys []string
}

// explicit lists the flags that only make sense without --config.
func (flags *targetFlags) explicit() []string {
	var set []string

	for _, p := range []struct{ name, value string }{
		{"--bucket", flags.bucket}, {"--region", flags.region}, {"--endpoint", flags.endpoint},
		{"--connection", flags.connection}, {"--manifest-key", flags.manifestKey},
	} {
		if p.value != "" {
			set = append(set, p.name)
		}
	}

	return set
}

// target is where to publish and how to reach it.
type target struct {
	spec *connection.S3Spec
	// root is the directory of a file store; empty for S3.
	root string
	name string
	// configChannel and configKey are the channel and the manifest key of the bootstrap file; empty without --config.
	configChannel string
	configKey     string
	cfg           s3publish.Config
}

// keyFor returns the manifest key of a channel for s3publish.PromoteRequest.FromManifestKey: the key of the
// bootstrap file for its own channel, empty (the default key of the channel) for any other.
func (t *target) keyFor(channel string) string {
	if t.configChannel != "" && channel == t.configChannel {
		return t.configKey
	}

	return ""
}

// sourceLimits returns the limits that the loader applies while it reads the tree: the ones of the publisher.
func (t *target) sourceLimits() SourceLimits {
	return SourceLimits{
		MaxObjects: t.cfg.MaxObjects, MaxObjectBytes: t.cfg.MaxObjectBytes, MaxTotalBytes: t.cfg.MaxTotalBytes,
	}
}

// resolveTarget builds the target from the bootstrap file (--config) or from the explicit flags.
func resolveTarget(flags *targetFlags, deps *Deps) (*target, error) {
	tgt, err := resolveWhere(flags, deps)
	if err != nil {
		return nil, err
	}

	err = applySigning(flags, deps, &tgt.cfg)
	if err != nil {
		return nil, err
	}

	return tgt, nil
}

func resolveWhere(flags *targetFlags, deps *Deps) (*target, error) {
	if flags.config != "" {
		if set := flags.explicit(); len(set) > 0 {
			return nil, fmt.Errorf("%w: %s cannot be combined with --config (the file says where to publish)",
				helper.ErrUsage, strings.Join(set, ", "))
		}

		return targetFromConfig(flags, deps)
	}

	return targetFromFlags(flags)
}

func targetFromFlags(flags *targetFlags) (*target, error) {
	if flags.bucket == "" || flags.region == "" {
		return nil, fmt.Errorf("%w: give --config, or --bucket and --region", helper.ErrUsage)
	}

	channel := orDefault(flags.channel, defaultChannel)
	name := orDefault(flags.connection, defaultConnection)
	spec := &connection.S3Spec{
		Region:      flags.region,
		Endpoint:    flags.endpoint,
		Credentials: connection.Credentials{Type: connection.CredentialsChain},
		Bucket:      flags.bucket,
		// A custom endpoint (an emulator, an S3 compatible store) rarely serves virtual-hosted bucket names.
		PathStyle: flags.endpoint != "",
	}

	return &target{
		spec: spec, name: name,
		cfg: s3publish.Config{
			Bucket:      flags.bucket,
			Prefix:      flags.prefix,
			Channel:     channel,
			Connection:  name,
			ManifestKey: flags.manifestKey,
		},
	}, nil
}

func targetFromConfig(flags *targetFlags, deps *Deps) (*target, error) {
	opts := bootstrap.LoadOptions{LookupEnv: deps.LookupEnv, ReadFile: deps.ReadFile, SkipRelayChecks: true}

	cfg, err := bootstrap.Load(&bootstrap.Overrides{Config: flags.config}, opts)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", flags.config, err)
	}

	plane := cfg.ControlPlane
	if plane == nil {
		return nil, fmt.Errorf("%s: %w", flags.config, ErrNoControlPlane)
	}

	conn := cfg.Connections[plane.Connection]
	if conn.File != nil {
		return fileTarget(flags, plane, conn.File), nil
	}

	if conn.S3 == nil {
		return nil, fmt.Errorf("%s: connection %q: %w", flags.config, plane.Connection, ErrNotS3)
	}

	spec, err := bootstrap.S3Spec(conn.S3, opts)
	if err != nil {
		return nil, fmt.Errorf("%s: connection %q: %w", flags.config, plane.Connection, err)
	}

	out := s3publish.Config{
		Bucket: conn.S3.Bucket, Prefix: flags.prefix, Channel: plane.Manifest.Channel, Connection: plane.Connection,
		ManifestKey: plane.Manifest.Key,
	}
	if plane.Manifest.MaxObjects != nil {
		out.MaxObjects = *plane.Manifest.MaxObjects
	}

	return withChannel(&target{spec: spec, name: plane.Connection, cfg: out}, flags.channel), nil
}

// withChannel records the channel and key of the bootstrap file, and applies --channel over them: another channel
// than the one of the file has the default manifest key of that channel, because the key of the file belongs to its
// own channel.
func withChannel(t *target, channel string) *target {
	t.configChannel, t.configKey = t.cfg.Channel, t.cfg.ManifestKey

	if channel != "" && channel != t.cfg.Channel {
		t.cfg.Channel = channel
		t.cfg.ManifestKey = ""
	}

	return t
}

// fileTarget is the target of a file connection: the root directory stands for the bucket.
func fileTarget(flags *targetFlags, plane *bootstrap.ControlPlane, conn *bootstrap.FileConnection) *target {
	out := s3publish.Config{
		Bucket: conn.Path, Prefix: flags.prefix, Channel: plane.Manifest.Channel, Connection: plane.Connection,
		ManifestKey: plane.Manifest.Key,
	}
	if plane.Manifest.MaxObjects != nil {
		out.MaxObjects = *plane.Manifest.MaxObjects
	}

	return withChannel(&target{root: conn.Path, name: plane.Connection, cfg: out}, flags.channel)
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}

	return v
}

// applySigning sets the signer of the publisher from the signing flags: the key id and where the private key is
// (a file or an environment variable, never a value on the command line). No flag leaves signing off.
func applySigning(flags *targetFlags, deps *Deps, cfg *s3publish.Config) error {
	if flags.signKeyID == "" && flags.signKeyFile == "" && flags.signKeyEnv == "" {
		if len(flags.trustedKeys) > 0 {
			return fmt.Errorf("%w: --trusted-key applies only with a signing key", helper.ErrUsage)
		}

		return nil
	}

	if flags.signKeyID == "" || (flags.signKeyFile == "") == (flags.signKeyEnv == "") {
		return fmt.Errorf(
			"%w: signing needs --signing-key-id and exactly one of --signing-key-file and --signing-key-env",
			helper.ErrUsage,
		)
	}

	var pemBytes []byte

	if flags.signKeyFile != "" {
		data, err := deps.ReadFile(flags.signKeyFile)
		if err != nil {
			return fmt.Errorf("signing key: %w", err)
		}

		pemBytes = data
	} else {
		value, found := deps.LookupEnv(flags.signKeyEnv)
		if !found || value == "" {
			return fmt.Errorf("%w: signing key: environment variable %s is not set", helper.ErrUsage, flags.signKeyEnv)
		}

		pemBytes = []byte(value)
	}

	signer, err := manifestsig.NewSigner(flags.signKeyID, pemBytes)
	if err != nil {
		return fmt.Errorf("%w: signing key: %w", helper.ErrUsage, err)
	}

	cfg.Signer = signer

	return applyTrustedKeys(flags, deps, cfg)
}

// applyTrustedKeys reads the public keys of --trusted-key (id=file) into the configuration.
func applyTrustedKeys(flags *targetFlags, deps *Deps, cfg *s3publish.Config) error {
	for _, entry := range flags.trustedKeys {
		id, file, found := strings.Cut(entry, "=")
		if !found || id == "" || file == "" {
			return fmt.Errorf("%w: --trusted-key wants ID=FILE, got %q", helper.ErrUsage, entry)
		}

		data, err := deps.ReadFile(file)
		if err != nil {
			return fmt.Errorf("trusted key %s: %w", id, err)
		}

		key, err := manifestsig.ParsePublicKey(data)
		if err != nil {
			return fmt.Errorf("%w: trusted key %s: %w", helper.ErrUsage, id, err)
		}

		cfg.TrustedKeys = append(cfg.TrustedKeys, manifestsig.PublicKey{ID: id, Key: key})
	}

	return nil
}
