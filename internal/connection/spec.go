package connection

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"net/url"
	"strconv"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

const fieldCredentials = "credentials"

// Kind names of the AWS backed connections the factory builds.
const (
	// KindS3 is an S3 (or S3 compatible) bucket.
	KindS3 = "s3"
	// KindKinesis is a Kinesis stream backend.
	KindKinesis = "kinesis"
	// KindSQS is an SQS backend.
	KindSQS = "sqs"
	// KindRedshift is a Redshift data API backend.
	KindRedshift = "redshift"
	// KindDynamoDB is a DynamoDB backend.
	KindDynamoDB = "dynamodb"
)

// The credentials types.
const (
	// CredentialsChain is the SDK default chain (environment, shared files, container, instance role).
	// It is the default when the type is empty.
	CredentialsChain CredentialsType = "chain"
	// CredentialsStatic is a fixed access key.
	CredentialsStatic CredentialsType = "static"
	// CredentialsAssumeRole assumes a role with the chain credentials as the source.
	CredentialsAssumeRole CredentialsType = "assumeRole"
	// CredentialsWebIdentity assumes a role with a web identity token file.
	CredentialsWebIdentity CredentialsType = "webIdentity"
)

// The checksum modes. The empty value keeps the SDK default.
const (
	// ChecksumDefault keeps the SDK default.
	ChecksumDefault ChecksumMode = ""
	// ChecksumWhenSupported computes (or validates) a checksum whenever the operation supports it.
	ChecksumWhenSupported ChecksumMode = "whenSupported"
	// ChecksumWhenRequired computes (or validates) a checksum only when the operation requires it.
	ChecksumWhenRequired ChecksumMode = "whenRequired"
)

// Spec describes one connection. The AWS backed kinds ([S3Spec], [AWSSpec]) live in this package and are the
// only ones the [Factory] can build clients for; a backend that is not AWS gets its own spec type and its own
// factory method later, without changing the callers of the existing ones.
type Spec interface {
	// Kind is the connection type (s3, kinesis, sqs, redshift, ...).
	Kind() string
	// Identity is a stable fingerprint of everything but the secret values that affects the client: two specs with
	// the same identity and the same secrets build interchangeable clients. It holds nothing of the secrets.
	Identity() string
	// Validate reports the first invalid field, as a [SpecError].
	Validate() error
	// common is the settings that the factory turns into an [aws.Config], nil for a spec that is not backed by AWS. The
	// method is unexported: the specs of the package are the only ones, and the factory can build each of them.
	common() *Common
}

// CredentialsType selects how the credentials of a connection are resolved.
type CredentialsType string

// Credentials holds the credentials settings of a connection. secret.Secret material is already resolved.
type Credentials struct {
	// Type defaults to chain.
	Type CredentialsType `json:"type"`
	// AccessKeyID, SecretAccessKey and SessionToken are the static credentials (SessionToken is optional).
	// With assumeRole they are the source credentials; without them the chain is the source.
	AccessKeyID     secret.Secret `json:"accessKeyId"`
	SecretAccessKey secret.Secret `json:"secretAccessKey"`
	SessionToken    secret.Secret `json:"sessionToken"`
	// RoleARN is the role of assumeRole and webIdentity.
	RoleARN string `json:"roleArn"`
	// SessionName is the role session name (assumeRole, webIdentity); optional.
	SessionName string `json:"sessionName"`
	// ExternalID is the external id of assumeRole; optional.
	ExternalID string `json:"externalId"`
	// TokenFile is the web identity token file path.
	TokenFile string `json:"tokenFile"`
	// STSEndpoint overrides the STS endpoint of assumeRole and webIdentity; optional.
	STSEndpoint string `json:"stsEndpoint"`
}

// ChecksumMode is the value of a checksum setting.
type ChecksumMode string

// Retry holds the retry settings. A zero value keeps the SDK default.
type Retry struct {
	// MaxAttempts is the maximum number of attempts of one operation, the first one included.
	MaxAttempts int `json:"maxAttempts"`
	// MaxBackoff is the longest wait between two attempts.
	MaxBackoff time.Duration `json:"maxBackoff"`
}

// Common holds the settings shared by every AWS backed connection.
type Common struct {
	// Client is the client section of the connection: more settings of the AWS client, see [ClientSettings], and the
	// options of the HTTP transport under http. The section is checked when the spec is accepted.
	Client      map[string]any `json:"client"`
	Credentials Credentials    `json:"credentials"`
	// Endpoint is the service endpoint (emulators, S3 compatible stores); empty means the AWS endpoint of
	// the region. Environment endpoint variables (AWS_ENDPOINT_URL, AWS_ENDPOINT_URL_S3, ...) are ignored.
	Endpoint string `json:"endpoint"`
	// Region is the AWS region. It is required: a connection never takes its region from the process
	// environment or the shared config files.
	Region string `json:"region"`
	// CABundleFile is a PEM file of certificate authorities trusted in addition to the system roots, for TLS
	// emulators and private S3 compatible stores. Empty means the system roots only. The identity holds the
	// path, not the content.
	CABundleFile string `json:"caBundleFile"`
	Retry        Retry  `json:"retry"`
	// ConnectTimeout bounds the TCP connect only; zero means 30s. The TLS handshake is bounded by 10s.
	// It is ignored when the factory has an HTTP client or round tripper override.
	ConnectTimeout time.Duration `json:"connectTimeout"`
	// RequestTimeout bounds the wait for the response headers of one HTTP attempt, once the request is
	// written; zero means no limit besides the context. It does not bound the reading of the body, which
	// only the context of the caller cancels. It is ignored when the factory has an HTTP client or round
	// tripper override.
	RequestTimeout time.Duration `json:"requestTimeout"`
}

// S3Spec is the spec of an S3 connection. Pass it to the factory as a pointer and do not change it after.
//
//nolint:govet // fieldalignment: the embedded Common must come first (embeddedstructfieldcheck)
type S3Spec struct {
	Common

	// Bucket is the bucket of the connection; it is not required by the factory, the users of the
	// connection require it when they need one.
	Bucket string `json:"bucket"`
	// RequestChecksumCalculation and ResponseChecksumValidation default to the SDK default.
	RequestChecksumCalculation ChecksumMode `json:"requestChecksumCalculation"`
	ResponseChecksumValidation ChecksumMode `json:"responseChecksumValidation"`
	PathStyle                  bool         `json:"pathStyle"`
}

// AWSSpec is the spec of a Kinesis, SQS, Redshift or DynamoDB connection. Pass it to the factory as a pointer and do
// not change it after.
//
//nolint:govet // fieldalignment: the embedded Common must come first (embeddedstructfieldcheck)
type AWSSpec struct {
	Common

	// Type is the connection kind: [KindKinesis], [KindSQS], [KindRedshift] or [KindDynamoDB].
	Type string `json:"type"`
	// DAXEndpoint is the endpoint of the DAX cluster of a [KindDynamoDB] connection (dax://host:port, daxs://host:port or
	// host:port); empty means no DAX. Only [Factory.DAX] reads it.
	DAXEndpoint string `json:"daxEndpoint"`
}

// fingerprint writes length prefixed fields (so no two field lists collide) to a SHA-256. No secret enters it:
// the factory compares the secret values apart, see [Credentials.secretValues].
type fingerprint struct {
	h hash.Hash
}

// Kind implements [Spec].
func (*S3Spec) Kind() string { return KindS3 }

// Kind implements [Spec].
func (s *AWSSpec) Kind() string {
	if s == nil {
		return ""
	}

	return s.Type
}

// Validate implements [Spec].
func (s *S3Spec) Validate() error {
	if s == nil {
		return errNilSpec()
	}

	err := s.Common.validate(KindS3)
	if err != nil {
		return err
	}

	err = validateChecksum("requestChecksumCalculation", s.RequestChecksumCalculation)
	if err != nil {
		return err
	}

	return validateChecksum("responseChecksumValidation", s.ResponseChecksumValidation)
}

// Validate implements [Spec].
func (s *AWSSpec) Validate() error {
	if s == nil {
		return errNilSpec()
	}

	switch s.Type {
	case KindKinesis, KindSQS, KindRedshift, KindDynamoDB:
	default:
		return &SpecError{
			Field:  "type",
			Reason: fmt.Sprintf("must be kinesis, sqs, redshift or dynamodb, got %q", s.Type),
		}
	}

	if s.DAXEndpoint != "" && s.Type != KindDynamoDB {
		return &SpecError{Field: "daxEndpoint", Reason: "is only for a dynamodb connection"}
	}

	return s.Common.validate(s.Type)
}

// Identity implements [Spec].
func (s *S3Spec) Identity() string {
	if s == nil {
		return ""
	}

	fprint := newFingerprint(KindS3)
	s.Common.fingerprint(fprint)
	fprint.str("bucket", s.Bucket)
	fprint.str("pathStyle", strconv.FormatBool(s.PathStyle))
	fprint.str("requestChecksumCalculation", string(s.RequestChecksumCalculation))
	fprint.str("responseChecksumValidation", string(s.ResponseChecksumValidation))

	return fprint.sum()
}

// Identity implements [Spec].
func (s *AWSSpec) Identity() string {
	if s == nil {
		return ""
	}

	fprint := newFingerprint(s.Type)
	s.Common.fingerprint(fprint)
	fprint.str("daxEndpoint", s.DAXEndpoint)

	return fprint.sum()
}

func (s *S3Spec) common() *Common { return &s.Common }

func (s *AWSSpec) common() *Common { return &s.Common }

func errNilSpec() error { return &SpecError{Field: "spec", Reason: "is nil"} }

func validateChecksum(field string, mode ChecksumMode) error {
	switch mode {
	case ChecksumDefault, ChecksumWhenSupported, ChecksumWhenRequired:
		return nil
	}

	return &SpecError{Field: field, Reason: fmt.Sprintf("must be whenSupported or whenRequired, got %q", string(mode))}
}

func (c *Common) validate(kind string) error {
	if c.Region == "" {
		return &SpecError{Field: "region", Reason: "is required"}
	}

	err := validateURL("endpoint", c.Endpoint)
	if err != nil {
		return err
	}

	if c.ConnectTimeout < 0 || c.RequestTimeout < 0 {
		return &SpecError{Field: "timeouts", Reason: "must not be negative"}
	}

	if c.Retry.MaxAttempts < 0 || c.Retry.MaxBackoff < 0 {
		return &SpecError{Field: "retry", Reason: "must not be negative"}
	}

	section, err := decodeClient(kind, c.Client)
	if err != nil {
		return err
	}

	err = section.settings.checkEndpoint(c.Endpoint)
	if err != nil {
		return err
	}

	return c.Credentials.validate()
}

func validateURL(field, raw string) error {
	if raw == "" {
		return nil
	}

	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return &SpecError{Field: field, Reason: "must be an http or https URL"}
	}

	return nil
}

func (c *Credentials) validateAssumeRole() error {
	if c.RoleARN == "" {
		return &SpecError{Field: fieldCredentials, Reason: "assumeRole needs roleArn"}
	}

	if c.AccessKeyID.IsZero() != c.SecretAccessKey.IsZero() || (c.AccessKeyID.IsZero() && !c.SessionToken.IsZero()) {
		return &SpecError{
			Field:  fieldCredentials,
			Reason: "assumeRole source credentials need accessKeyId and secretAccessKey together",
		}
	}

	return nil
}

func (c *Credentials) validate() error {
	switch c.Type {
	case "", CredentialsChain:
	case CredentialsStatic:
		if c.AccessKeyID.IsZero() || c.SecretAccessKey.IsZero() {
			return &SpecError{
				Field:  fieldCredentials,
				Reason: "static credentials need accessKeyId and secretAccessKey",
			}
		}
	case CredentialsAssumeRole:
		err := c.validateAssumeRole()
		if err != nil {
			return err
		}
	case CredentialsWebIdentity:
		if c.RoleARN == "" || c.TokenFile == "" {
			return &SpecError{Field: fieldCredentials, Reason: "webIdentity needs roleArn and tokenFile"}
		}
	default:
		return &SpecError{Field: "credentials.type", Reason: fmt.Sprintf("unknown type %q", string(c.Type))}
	}

	return validateURL("credentials.stsEndpoint", c.STSEndpoint)
}

func (c *Common) fingerprint(fprint *fingerprint) {
	fprint.str("endpoint", c.Endpoint)
	fprint.str("region", c.Region)
	fprint.str("caBundleFile", c.CABundleFile)
	fprint.str("connectTimeout", c.ConnectTimeout.String())
	fprint.str("requestTimeout", c.RequestTimeout.String())
	fprint.str("retry.maxAttempts", strconv.Itoa(c.Retry.MaxAttempts))
	fprint.str("retry.maxBackoff", c.Retry.MaxBackoff.String())
	// fmt prints the keys of a map in order, so the same section has one text
	fprint.str("client", fmt.Sprint(c.Client))

	c.Credentials.fingerprint(fprint)
}

// fingerprint writes the credential settings that matter for the type: leftover fields of another type do
// not change the identity, and an empty type is chain.
func (c *Credentials) fingerprint(fprint *fingerprint) {
	credType := c.Type
	if credType == "" {
		credType = CredentialsChain
	}

	fprint.str("credentials.type", string(credType))

	switch credType {
	case CredentialsAssumeRole:
		fprint.str("credentials.roleArn", c.RoleARN)
		fprint.str("credentials.sessionName", c.SessionName)
		fprint.str("credentials.stsEndpoint", c.STSEndpoint)
	case CredentialsWebIdentity:
		fprint.str("credentials.roleArn", c.RoleARN)
		fprint.str("credentials.sessionName", c.SessionName)
		fprint.str("credentials.tokenFile", c.TokenFile)
		fprint.str("credentials.stsEndpoint", c.STSEndpoint)
	case CredentialsStatic, CredentialsChain:
	}
}

// secretValues returns the secret values that matter for the type, each with its length, for the constant time
// comparison of the factory. They are never hashed, printed or written.
func (c *Credentials) secretValues() []byte {
	var values []string

	switch c.Type {
	case CredentialsStatic:
		values = []string{c.AccessKeyID.Reveal(), c.SecretAccessKey.Reveal(), c.SessionToken.Reveal()}
	case CredentialsAssumeRole:
		values = []string{c.AccessKeyID.Reveal(), c.SecretAccessKey.Reveal(), c.SessionToken.Reveal(), c.ExternalID}
	case "", CredentialsChain, CredentialsWebIdentity:
	}

	var out []byte

	for _, value := range values {
		out = fmt.Appendf(out, "%d:%s", len(value), value)
	}

	return out
}

func newFingerprint(kind string) *fingerprint {
	f := &fingerprint{h: sha256.New()}
	f.str("kind", kind)

	return f
}

func (f *fingerprint) str(key, value string) {
	//nolint:errcheck // hash.Hash.Write never returns an error
	_, _ = fmt.Fprintf(f.h, "%d:%s=%d:%s;", len(key), key, len(value), value)
}

func (f *fingerprint) sum() string {
	return hex.EncodeToString(f.h.Sum(nil))
}
