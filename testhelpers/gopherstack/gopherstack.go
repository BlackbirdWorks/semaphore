// Package gopherstack starts the gopherstack AWS emulator (https://github.com/blackbirdworks/gopherstack)
// in a Docker container, to run end-to-end tests of the AWS-backed components (S3, Kinesis, SQS).
//
// One emulator is shared by all the tests of a package: the TestMain of the package runs Main, which
// starts it and removes it when the tests are done, and the tests get it with Connect.
//
// Environment variables:
//   - GOPHERSTACK_ENDPOINT reuses an already running instance (ex: http://127.0.0.1:8000)
//     instead of starting a container.
//   - GOPHERSTACK_IMAGE overrides Image.
package gopherstack

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

const (
	// Timeouts of the gopherstack container and the longest prefix of the generated names.
	startupTimeout = 60 * time.Second
	probeTimeout   = 5 * time.Second
	probeInterval  = 200 * time.Millisecond
	maxNameBase    = 30
)

const (
	// Image is the pinned gopherstack image (sha256:e73ac5c6c4f31285f6122ce396aa503a65778b348f4db3518b812d521386cce0).
	Image = "ghcr.io/blackbirdworks/gopherstack:1.10.3"
	// Port is the port gopherstack listens on in the container.
	Port = "8000/tcp"
	// HealthPath is the health check endpoint.
	HealthPath = "/_gopherstack/health"

	// Region is the region used by the tests.
	Region = "us-east-1"
	// AccessKey is the (not validated) access key id used by the tests.
	AccessKey = "test"
	// SecretKey is the (not validated) secret access key used by the tests.
	SecretKey = "test"

	// EnvEndpoint is the env var to reuse a running instance.
	EnvEndpoint = "GOPHERSTACK_ENDPOINT"
	// EnvImage is the env var to override Image.
	EnvImage = "GOPHERSTACK_IMAGE"
	// bindAttempts is the number of starts when Docker cannot bind the host port it chose.
	bindAttempts = 5
	// bindInUse is the text of the Docker error for a host port that another process took.
	bindInUse = "address already in use"
	// logLines is the number of lines of the log of the emulator that Main prints when the tests failed.
	logLines = 200
	// logMaxLine is the longest line of the log that is kept whole.
	logMaxLine = 64 << 10
	// logTimeout bounds the reading of that log.
	logTimeout = 20 * time.Second
)

var nonDNS = regexp.MustCompile(`[^a-z0-9]+`)

// Server is a running gopherstack instance.
type Server struct {
	container testcontainers.Container
	// dax forwards the DAX port of an emulator made with [StartDAX].
	dax *forwarder
	// Endpoint is the base URL (ex: http://127.0.0.1:49153). An IP host makes the AWS SDK use
	// path-style S3 addressing, so no DNS is needed.
	Endpoint string
	// DAXEndpoint is the address of the DAX data plane (host:port, ex: 127.0.0.1:41871) of an emulator made with
	// [StartDAX]; empty for the others.
	DAXEndpoint string
}

// Start starts a container (or attaches to GOPHERSTACK_ENDPOINT) and waits until it is healthy.
func Start(ctx context.Context) (*Server, error) {
	if endpoint := strings.TrimRight(os.Getenv(EnvEndpoint), "/"); endpoint != "" {
		err := waitHealthy(ctx, endpoint)
		if err != nil {
			return nil, err
		}

		return &Server{Endpoint: endpoint}, nil
	}

	return StartIsolated(ctx)
}

// StartIsolated always starts a new container, ignoring GOPHERSTACK_ENDPOINT, so that a test can have a second
// emulator whose buckets are not those of the shared one (the same bucket name then names two distinct stores).
// The caller removes it with [Server.Terminate].
func StartIsolated(ctx context.Context) (*Server, error) {
	return startContainer(ctx, nil, nil)
}

// startContainer starts the emulator with the extra ports and environment of a caller. Docker picks the host
// port itself from the ephemeral range of the host and binds it a moment later: another process of the host can
// take that very port in between ("failed to bind host port ...: address already in use"). The container never
// started then, so a new start gets a new port; the number of starts is bounded.
func startContainer(ctx context.Context, extraPorts []string, env map[string]string) (*Server, error) {
	var (
		srv *Server
		err error
	)

	for range bindAttempts {
		srv, err = startContainerOnce(ctx, extraPorts, env)
		//idioms:allow errtext: Docker daemon returns port-in-use as untyped text
		if err == nil || !strings.Contains(err.Error(), bindInUse) {
			return srv, err
		}
	}

	return nil, err
}

// startContainerOnce starts one container.
func startContainerOnce(ctx context.Context, extraPorts []string, env map[string]string) (*Server, error) {
	image := Image
	if v := os.Getenv(EnvImage); v != "" {
		image = v
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        image,
		ExposedPorts: append([]string{Port}, extraPorts...),
		Env:          env,
		WaitingFor: wait.ForHTTP(HealthPath).
			WithPort(Port).
			WithStartupTimeout(startupTimeout),
		Started: true,
	})
	if err != nil {
		if container != nil {
			//nolint:errcheck // best-effort test container cleanup
			_ = testcontainers.TerminateContainer(container)
		}

		return nil, fmt.Errorf("start gopherstack: %w", err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		//nolint:errcheck // best-effort test container cleanup
		_ = testcontainers.TerminateContainer(container)

		return nil, fmt.Errorf("get gopherstack host: %w", err)
	}

	if host == "localhost" {
		host = "127.0.0.1" // keep an IP host for path-style S3
	}

	port, err := container.MappedPort(ctx, Port)
	if err != nil {
		//nolint:errcheck // best-effort test container cleanup
		_ = testcontainers.TerminateContainer(container)

		return nil, fmt.Errorf("get gopherstack mapped port: %w", err)
	}

	u := url.URL{Scheme: "http", Host: net.JoinHostPort(host, port.Port())}

	return &Server{Endpoint: u.String(), container: container}, nil
}

func waitHealthy(ctx context.Context, endpoint string) error {
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	client := &http.Client{Timeout: probeTimeout}

	for {
		//nolint:gosec // own container or GOPHERSTACK_ENDPOINT
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+HealthPath, http.NoBody)
		if err != nil {
			return fmt.Errorf("create gopherstack health request: %w", err)
		}

		//nolint:gosec // G107/G704: probes the testcontainer or GOPHERSTACK_ENDPOINT health URL
		resp, err := client.Do(req)
		if err == nil {
			//nolint:errcheck // best-effort HTTP body close after reading or on error path
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}

		err = ctxwait.Sleep(ctx, probeInterval)
		if err != nil {
			return fmt.Errorf("gopherstack at %s is not healthy: %w", endpoint, err)
		}
	}
}

// Terminate removes the container (no-op for an external instance).
func (s *Server) Terminate() error {
	if s == nil || s.container == nil {
		return nil
	}

	if s.dax != nil {
		s.dax.close()
	}

	err := testcontainers.TerminateContainer(s.container)
	if err != nil {
		return fmt.Errorf("terminate gopherstack container: %w", err)
	}

	return nil
}

// AwsConfig returns an AWS config with static credentials, the region and the emulator endpoint.
func (s *Server) AwsConfig(ctx context.Context) (aws.Config, error) {
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(Region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(AccessKey, SecretKey, "")),
		config.WithBaseEndpoint(s.Endpoint),
	)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load gopherstack AWS config: %w", err)
	}

	return cfg, nil
}

// MustAwsConfig is AwsConfig failing the test on error.
func (s *Server) MustAwsConfig(tb testing.TB) aws.Config {
	tb.Helper()
	cfg, err := s.AwsConfig(tb.Context())
	require.NoError(tb, err)

	return cfg
}

// Main is the body of the TestMain of a package that runs end-to-end tests against the emulator. It
// starts one emulator for the package (unless GOPHERSTACK_ENDPOINT already points to one) when Docker
// is available, publishes its endpoint in GOPHERSTACK_ENDPOINT for Connect, runs the tests and removes
// the container. When Docker is not available the tests that call Connect are skipped.
//
// When the tests fail and Main started the container, it prints the last 200 lines of the log of the emulator to
// stderr, read through the Docker API, before it removes the container. For an external instance
// (GOPHERSTACK_ENDPOINT) it has no container and prints nothing.
//
//	func TestMain(m *testing.M) { os.Exit(gopherstack.Main(m)) }
func Main(m *testing.M) int {
	ctx := context.Background()

	if os.Getenv(EnvEndpoint) == "" {
		provider, err := testcontainers.NewDockerProvider()
		if err != nil || provider.Health(ctx) != nil {
			return m.Run() // Connect skips the tests
		}

		//nolint:errcheck // best-effort close in test fake/helper
		_ = provider.Close()

		srv, err := Start(ctx)
		if err != nil {
			_, _ = fmt.Fprintln(os.Stderr, "gopherstack:", err)

			return 1
		}

		//nolint:errcheck // best-effort test container cleanup
		defer func() { _ = srv.Terminate() }()

		setenvErr := os.Setenv(EnvEndpoint, srv.Endpoint)
		if setenvErr != nil {
			_, _ = fmt.Fprintln(os.Stderr, "gopherstack:", setenvErr)

			return 1
		}

		code := m.Run()
		if code != 0 {
			printLog(ctx, srv)
		}

		return code
	}

	return m.Run()
}

// Connect returns the emulator that Main started (or that GOPHERSTACK_ENDPOINT points to). The test is
// skipped if there is none, because Docker is not available.
func Connect(tb testing.TB) *Server {
	tb.Helper()

	endpoint := strings.TrimRight(os.Getenv(EnvEndpoint), "/")
	if endpoint == "" {
		tb.Skip("gopherstack is not available: Docker is not healthy and " + EnvEndpoint + " is not set")
	}

	return &Server{Endpoint: endpoint}
}

// printLog writes the end of the log of the container of srv to stderr, or why it cannot.
func printLog(ctx context.Context, srv *Server) {
	ctx, cancel := context.WithTimeout(ctx, logTimeout)
	defer cancel()

	logs, err := srv.container.Logs(ctx)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "gopherstack: cannot read the log of the emulator:", err)

		return
	}

	//nolint:errcheck // best-effort close in test fake/helper
	defer func() { _ = logs.Close() }()

	_, _ = fmt.Fprintln(os.Stderr, "gopherstack:", TailLog(logs, logLines, logMaxLine))
}

// UniqueName returns a name unique to the test and the run (lowercase, DNS valid, <= 63 chars),
// usable as bucket, queue or stream name.
func UniqueName(tb testing.TB, prefix string) string {
	tb.Helper()

	base := strings.Trim(nonDNS.ReplaceAllString(strings.ToLower(tb.Name()), "-"), "-")
	if len(base) > maxNameBase {
		base = strings.Trim(base[:maxNameBase], "-")
	}

	suffix := fmt.Sprintf("%08x", randUint32())

	return strings.Trim(prefix+"-"+base, "-") + "-" + suffix
}
