package tlscert_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io/fs"
	"math/big"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/tlscert"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/tlstest"
)

const (
	certName = "/tls/cert.pem"
	keyName  = "/tls/key.pem"
)

// memFS is the files of a test: ReadFile counts the reads, a test replaces or removes a file.
type memFS struct {
	files map[string][]byte
	// once holds, per file, the content of the next reads, before the files are used: a read that races a rename.
	once map[string][][]byte
	// gate, when set, is called by every read of the named file before it answers.
	gate  func(name string)
	reads atomic.Int64
	mu    sync.Mutex
}

// testClock is the clock of the interval: it moves only when a test says so.
type testClock struct{ offset atomic.Int64 }

// errorLog collects the errors of OnReload.
type errorLog struct {
	errs []error
	mu   sync.Mutex
}

// step is one handshake of a scenario: the test changes the files and the clock, then a client connects.
type step struct {
	change       func(files *memFS)
	wantSerial   int64
	wantFailures int64
	wantReads    int64
	advance      time.Duration
}

func newMemFS(p tlstest.Pair) *memFS {
	return &memFS{files: map[string][]byte{certName: p.CertPEM, keyName: p.KeyPEM}}
}

func (m *memFS) ReadFile(name string) ([]byte, error) {
	m.reads.Add(1)

	if m.gate != nil {
		m.gate(name)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if queue := m.once[name]; len(queue) > 0 {
		m.once[name] = queue[1:]

		return queue[0], nil
	}

	data, ok := m.files[name]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}

	return data, nil
}

func (m *memFS) set(name string, data []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if data == nil {
		delete(m.files, name)

		return
	}

	m.files[name] = data
}

func (c *testClock) Now() time.Time { return clocktest.Instant().Add(time.Duration(c.offset.Load())) }

func (c *testClock) advance(d time.Duration) { c.offset.Add(int64(d)) }

// servedSerial makes a real handshake with the store as the certificate source of the server and returns the serial
// of the leaf the client received.
func servedSerial(t *testing.T, store *tlscert.Store, trust ...tlstest.Pair) *big.Int {
	t.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = listener.Close() })

	serverCfg := store.TLSConfig(tls.VersionTLS12)
	done := make(chan error, 1)

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			done <- acceptErr

			return
		}

		//nolint:errcheck // best-effort cleanup in defer
		defer func() { _ = conn.Close() }()

		done <- tls.Server(conn, serverCfg).HandshakeContext(context.Background())
	}()

	dialer := &tls.Dialer{Config: tlstest.ClientConfig(trust...)}

	conn, err := dialer.DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	require.NoError(t, <-done)

	client, ok := conn.(*tls.Conn)
	require.True(t, ok)

	return client.ConnectionState().PeerCertificates[0].SerialNumber
}

func (l *errorLog) add(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.errs = append(l.errs, err)
}

func (l *errorLog) all() []error {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.errs)
}

func TestNew(t *testing.T) {
	t.Parallel()

	good := tlstest.NewPair(t, 1)
	other := tlstest.NewPair(t, 2)

	tests := []struct {
		name    string
		wantErr string
		cert    []byte
		key     []byte
		noCert  bool
		noKey   bool
	}{
		{name: "a valid pair", cert: good.CertPEM, key: good.KeyPEM},
		{name: "cert file missing", noCert: true, key: good.KeyPEM, wantErr: "certificate file"},
		{name: "key file missing", cert: good.CertPEM, noKey: true, wantErr: "key file"},
		{name: "not PEM", cert: []byte("nope"), key: []byte("nope"), wantErr: "not a valid pair"},
		{name: "key of another certificate", cert: good.CertPEM, key: other.KeyPEM, wantErr: "not a valid pair"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := &memFS{files: map[string][]byte{}}
			if !tt.noCert {
				files.set(certName, tt.cert)
			}

			if !tt.noKey {
				files.set(keyName, tt.key)
			}

			store, err := tlscert.New(tlscert.Config{
				CertFile: certName, KeyFile: keyName, ReadFile: files.ReadFile,
			})

			if tt.wantErr != "" {
				require.ErrorIs(t, err, tlscert.ErrLoad)
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, store)
				assert.NotContains(t, err.Error(), "PRIVATE KEY")
				assert.NotContains(t, err.Error(), string(other.KeyPEM))

				return
			}

			require.NoError(t, err)
			assert.Equal(t, int64(1), servedSerial(t, store, good).Int64())
		})
	}
}

func TestNew_defaults(t *testing.T) {
	t.Parallel()

	pair := tlstest.NewPair(t, 7)
	certFile, keyFile := pair.WriteFiles(t, t.TempDir())

	store, err := tlscert.New(tlscert.Config{CertFile: certFile, KeyFile: keyFile})
	require.NoError(t, err)

	assert.Equal(t, int64(7), servedSerial(t, store, pair).Int64())
	assert.Equal(t, 30*time.Second, tlscert.DefaultInterval)
}

func TestStore_TLSConfig(t *testing.T) {
	t.Parallel()

	first := tlstest.NewPair(t, 1)
	second := tlstest.NewPair(t, 2)
	third := tlstest.NewPair(t, 3)
	replace := func(p tlstest.Pair) func(*memFS) {
		return func(m *memFS) {
			m.set(certName, p.CertPEM)
			m.set(keyName, p.KeyPEM)
		}
	}
	// the files are replaced between the read of the certificate and the read of the key: the first look gets the new
	// certificate with the old key
	swapWhileReading := func(m *memFS) {
		m.once = map[string][][]byte{keyName: {first.KeyPEM}}
		replace(second)(m)
	}
	garbage := func(m *memFS) {
		m.set(certName, []byte("broken"))
		m.set(keyName, []byte("broken"))
	}

	tests := []struct {
		name        string
		steps       []step
		interval    time.Duration
		wantReloads int64
	}{
		{
			name:        "the files are not read before the interval is over",
			wantReloads: 0,
			steps: []step{
				{advance: 0, wantSerial: 1, wantReads: 2},
				{advance: 29 * time.Second, change: replace(second), wantSerial: 1, wantReads: 2},
			},
		},
		{
			name:        "a replaced pair is served to the next handshake after the interval",
			wantReloads: 1,
			steps: []step{
				{advance: 30 * time.Second, change: replace(second), wantSerial: 2, wantReads: 4},
				{advance: 10 * time.Second, wantSerial: 2, wantReads: 4},
			},
		},
		{
			name:        "an unchanged pair is read once per interval and kept",
			wantReloads: 0,
			steps: []step{
				{advance: 30 * time.Second, wantSerial: 1, wantReads: 4},
				{advance: 29 * time.Second, wantSerial: 1, wantReads: 4},
				{advance: 1 * time.Second, wantSerial: 1, wantReads: 6},
			},
		},
		{
			name:        "a broken replacement keeps the last good pair and counts once",
			wantReloads: 1,
			steps: []step{
				{advance: 30 * time.Second, change: garbage, wantSerial: 1, wantReads: 6, wantFailures: 1},
				{advance: 30 * time.Second, wantSerial: 1, wantReads: 8, wantFailures: 1},
				{advance: 30 * time.Second, change: replace(third), wantSerial: 3, wantReads: 10, wantFailures: 1},
			},
		},
		{
			name:        "files replaced between the two reads are read again, not counted",
			wantReloads: 1,
			steps: []step{
				{advance: 30 * time.Second, change: swapWhileReading, wantSerial: 2, wantReads: 6},
				{advance: 30 * time.Second, wantSerial: 2, wantReads: 8},
			},
		},
		{
			name:        "a certificate without its key is refused",
			wantReloads: 1,
			steps: []step{
				{
					advance:    30 * time.Second,
					change:     func(m *memFS) { m.set(certName, second.CertPEM) },
					wantSerial: 1, wantReads: 6, wantFailures: 1,
				},
				{advance: 30 * time.Second, change: replace(second), wantSerial: 2, wantReads: 8, wantFailures: 1},
			},
		},
		{
			name:        "a file that can not be read is counted at every look",
			wantReloads: 1,
			steps: []step{
				{
					advance: 30 * time.Second, change: func(m *memFS) { m.set(certName, nil) },
					wantSerial: 1, wantReads: 3, wantFailures: 1,
				},
				{advance: 30 * time.Second, wantSerial: 1, wantReads: 4, wantFailures: 2},
				{advance: 30 * time.Second, change: replace(third), wantSerial: 3, wantReads: 6, wantFailures: 2},
			},
		},
		{
			name:        "an unreadable key file is counted",
			wantReloads: 0,
			steps: []step{
				{
					advance: 30 * time.Second, change: func(m *memFS) { m.set(keyName, nil) },
					wantSerial: 1, wantReads: 4, wantFailures: 1,
				},
			},
		},
		{
			name:        "the interval of the config replaces the default",
			wantReloads: 1,
			interval:    time.Minute,
			steps: []step{
				{advance: 59 * time.Second, change: replace(second), wantSerial: 1, wantReads: 2},
				{advance: 1 * time.Second, wantSerial: 2, wantReads: 4},
			},
		},
		{
			name:        "zero interval uses DefaultInterval",
			wantReloads: 1,
			interval:    0,
			steps: []step{
				{
					advance: tlscert.DefaultInterval - time.Nanosecond,
					change:  replace(second), wantSerial: 1, wantReads: 2,
				},
				{advance: time.Nanosecond, wantSerial: 2, wantReads: 4},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := newMemFS(first)
			clk := &testClock{}

			var (
				failures atomic.Int64
				reloads  atomic.Int64
				errs     errorLog
			)

			store, err := tlscert.New(tlscert.Config{
				CertFile: certName, KeyFile: keyName, ReadFile: files.ReadFile, Now: clk.Now,
				Interval: tt.interval,
				OnReload: func(err error) {
					if err == nil {
						reloads.Add(1)

						return
					}

					failures.Add(1)
					errs.add(err)
				},
			})
			require.NoError(t, err)

			for i, stp := range tt.steps {
				clk.advance(stp.advance)

				if stp.change != nil {
					stp.change(files)
				}

				got := servedSerial(t, store, first, second, third)

				assert.Equal(t, stp.wantSerial, got.Int64(), "serial of step %d", i)
				assert.Equal(t, stp.wantReads, files.reads.Load(), "reads of step %d", i)
				assert.Equal(t, stp.wantFailures, failures.Load(), "failures of step %d", i)
			}

			assert.Equal(t, tt.wantReloads, reloads.Load(), "reloads")

			for _, err := range errs.all() {
				require.ErrorIs(t, err, tlscert.ErrLoad)
				assert.NotContains(t, err.Error(), "PRIVATE KEY")
			}
		})
	}
}

func TestStore_TLSConfig_concurrent(t *testing.T) {
	t.Parallel()

	first := tlstest.NewPair(t, 1)
	second := tlstest.NewPair(t, 2)

	tests := []struct {
		name       string
		handshakes int
		wantReads  int64
	}{
		{name: "one handshake", handshakes: 1, wantReads: 4},
		{name: "many handshakes at the edge of the interval", handshakes: 64, wantReads: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := newMemFS(first)
			clk := &testClock{}

			var reloads atomic.Int64

			store, err := tlscert.New(tlscert.Config{
				CertFile: certName, KeyFile: keyName, ReadFile: files.ReadFile, Now: clk.Now,
				OnReload: func(error) { reloads.Add(1) },
			})
			require.NoError(t, err)

			files.set(certName, second.CertPEM)
			files.set(keyName, second.KeyPEM)
			clk.advance(tlscert.DefaultInterval)

			cfg := store.TLSConfig(tls.VersionTLS12)
			serials := make(chan int64, tt.handshakes)

			var wg sync.WaitGroup

			for range tt.handshakes {
				wg.Go(func() {
					cert, certErr := cfg.GetCertificate(&tls.ClientHelloInfo{})
					if certErr != nil {
						serials <- -1

						return
					}

					leaf, parseErr := x509.ParseCertificate(cert.Certificate[0])
					if parseErr != nil {
						serials <- -1

						return
					}

					serials <- leaf.SerialNumber.Int64()
				})
			}

			wg.Wait()
			close(serials)

			// every handshake that started after the look got the new pair, the one that did the look included; the
			// others raced it and may have got the old one, none got an error
			for serial := range serials {
				assert.Contains(t, []int64{1, 2}, serial)
			}

			assert.Equal(t, tt.wantReads, files.reads.Load(), "reads")
			assert.Equal(t, int64(1), reloads.Load(), "reloads")
		})
	}
}

func TestStore_TLSConfig_slowRead(t *testing.T) {
	t.Parallel()

	first := tlstest.NewPair(t, 1)
	second := tlstest.NewPair(t, 2)

	tests := []struct {
		name     string
		slowFile string
	}{
		{name: "slow certificate file", slowFile: certName},
		{name: "slow key file", slowFile: keyName},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := newMemFS(first)
			clk := &testClock{}
			store, err := tlscert.New(tlscert.Config{
				CertFile: certName, KeyFile: keyName, ReadFile: files.ReadFile, Now: clk.Now,
			})
			require.NoError(t, err)

			// from now on, the first read of the slow file waits for the test
			entered, release := make(chan struct{}), make(chan struct{})

			var once sync.Once

			files.gate = func(name string) {
				if name != tt.slowFile {
					return
				}

				once.Do(func() {
					close(entered)
					<-release
				})
			}

			files.set(certName, second.CertPEM)
			files.set(keyName, second.KeyPEM)
			clk.advance(tlscert.DefaultInterval)

			cfg := store.TLSConfig(tls.VersionTLS12)
			looked := make(chan *tls.Certificate, 1)

			go func() {
				//nolint:errcheck // error ignored; test checks side effects or faults
				cert, _ := cfg.GetCertificate(&tls.ClientHelloInfo{})
				looked <- cert
			}()

			<-entered

			// the interval is over again while the look is still reading: this handshake must not wait for it
			clk.advance(tlscert.DefaultInterval)

			cert, err := cfg.GetCertificate(&tls.ClientHelloInfo{})
			require.NoError(t, err)

			leaf, err := x509.ParseCertificate(cert.Certificate[0])
			require.NoError(t, err)
			assert.Equal(t, int64(1), leaf.SerialNumber.Int64(), "the pair in use while the look runs")

			close(release)

			got, err := x509.ParseCertificate((<-looked).Certificate[0])
			require.NoError(t, err)
			assert.Equal(t, int64(2), got.SerialNumber.Int64(), "the handshake that looked got the new pair")
		})
	}
}
