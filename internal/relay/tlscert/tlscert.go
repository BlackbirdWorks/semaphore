// Package tlscert serves the certificate of a TLS listener and reloads it when its files change, without a restart and
// without touching the connections that are open.
package tlscert

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// DefaultInterval is the time between two looks at the files, when [Config.Interval] is zero.
const DefaultInterval = 30 * time.Second

// ErrLoad is wrapped by every error about the certificate files. The messages name the files and never hold key
// material.
var ErrLoad = errors.New("tlscert: cannot load the certificate")

// Config is what [New] needs.
type Config struct {
	// ReadFile reads a file, [os.ReadFile] when nil.
	ReadFile func(name string) ([]byte, error)
	// Now is the clock of the interval and of the dates of the certificate; nil is [clock.Now] for the dates and
	// [clock.Mono] for the interval, and a clock that is set is read for both.
	Now func() time.Time
	// OnReload, when set, is called after each reload that found a change: with nil when the new pair is in use, and
	// with the error (it wraps [ErrLoad]) when the reload failed and the last good pair stays. The caller logs and
	// counts. It runs on the handshake that found the interval over: keep it short.
	OnReload func(err error)
	// CertFile and KeyFile are the PEM files of the certificate chain and of its private key.
	CertFile, KeyFile string
	// Interval is the shortest time between two looks at the files, [DefaultInterval] when zero. A handshake reads
	// the files only when the interval has passed since the last look.
	Interval time.Duration
}

// Store holds the current certificate of a listener. It is safe for concurrent use.
type Store struct {
	read func(string) ([]byte, error)
	now  func() time.Time
	// elapsed and base measure the pacing of the looks at the files (and the retry of a renewal): elapsed time, so a
	// step of the system clock does not stall them. now is the date, compared with the dates of the certificate.
	elapsed  func() time.Time
	base     time.Time
	onReload func(error)
	// gen, when set, makes the certificate of a self-signed store, see [NewSelfSigned].
	gen      *generator
	current  atomic.Pointer[tls.Certificate]
	source   Source
	certFile string
	keyFile  string
	// lastCert and lastKey are the content of the last look at the files, guarded by mu.
	lastCert []byte
	lastKey  []byte
	// nextAt is the next look at the files (elapsed nanoseconds from base, plus one) of a files store, and the date
	// (unix nanoseconds) at which a generated certificate is renewed.
	nextAt atomic.Int64
	// retryAt is the elapsed time (as nextAt) before which a failed renewal is not tried again; zero is none.
	retryAt  atomic.Int64
	interval time.Duration
	// mu orders the looks at the files.
	mu sync.Mutex
}

// New reads the files once and returns the store, or an error when they can not be read or do not form a pair.
func New(cfg Config) (*Store, error) {
	store := &Store{
		source:   SourceFiles,
		read:     cfg.ReadFile,
		now:      cfg.Now,
		onReload: cfg.OnReload,
		certFile: cfg.CertFile,
		keyFile:  cfg.KeyFile,
		interval: cfg.Interval,
	}

	if store.read == nil {
		store.read = os.ReadFile
	}

	store.setClocks()

	if store.interval <= 0 {
		store.interval = DefaultInterval
	}

	certPEM, keyPEM, err := store.readFiles()
	if err != nil {
		return nil, err
	}

	cert, err := parse(certPEM, keyPEM, cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, err
	}

	store.lastCert, store.lastKey = certPEM, keyPEM
	store.current.Store(cert)
	store.nextAt.Store(store.pace() + store.interval.Nanoseconds())

	return store, nil
}

// TLSConfig is the configuration of a TLS listener: the cached pair is its certificate, and the lowest version is
// minVersion. At most once per interval, the handshake that finds the interval over looks at the files first.
func (s *Store) TLSConfig(minVersion uint16) *tls.Config {
	return &tls.Config{
		MinVersion: minVersion,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			s.refresh()

			cert := s.current.Load()
			if s.gen != nil && s.now().After(cert.Leaf.NotAfter) {
				return nil, ErrExpired
			}

			return cert, nil
		},
	}
}

// setClocks sets the readings of the date and of the elapsed time from the one clock that the caller gave, or from the
// clock of the module.
func (s *Store) setClocks() {
	s.elapsed = s.now
	if s.now == nil {
		s.now, s.elapsed = clock.Now, clock.Mono
	}

	s.base = s.elapsed()
}

// pace is the elapsed time in nanoseconds since the store was made, plus one so that zero stays free for "none".
func (s *Store) pace() int64 { return int64(s.elapsed().Sub(s.base)) + 1 }

func (s *Store) refresh() {
	switch {
	case s.gen != nil:
		s.renew()

		return
	case s.source != SourceFiles:
		return
	}

	now := s.pace()

	due := s.nextAt.Load()
	if now >= due && s.nextAt.CompareAndSwap(due, now+s.interval.Nanoseconds()) {
		s.reload()
	}
}

// reload looks at the files and swaps the pair when their content changed and parses. A failure keeps the pair and is
// reported to OnReload; the same failing content is counted once, a file that can not be read at every look.
// A look that is still running (a slow disk) is not joined by the next one: the handshake that finds the interval over
// again keeps the current pair and moves on.
func (s *Store) reload() {
	if !s.mu.TryLock() {
		return
	}
	defer s.mu.Unlock()

	certPEM, keyPEM, err := s.readFiles()
	if err != nil {
		s.fail(err)

		return
	}

	if bytes.Equal(certPEM, s.lastCert) && bytes.Equal(keyPEM, s.lastKey) {
		return
	}

	cert, err := parse(certPEM, keyPEM, s.certFile, s.keyFile)
	if err != nil {
		// the two files are read one after the other: a rename or a symbolic link swap between the two reads gives a
		// certificate of one generation and a key of the other. Read once more before calling it a failure.
		certPEM, keyPEM, err = s.readFiles()
		if err != nil {
			s.fail(err)

			return
		}

		cert, err = parse(certPEM, keyPEM, s.certFile, s.keyFile)
		if err != nil {
			// remembered, so that the same bad content is counted once
			s.lastCert, s.lastKey = certPEM, keyPEM
			s.fail(err)

			return
		}
	}

	s.lastCert, s.lastKey = certPEM, keyPEM
	s.current.Store(cert)

	if s.onReload != nil {
		s.onReload(nil)
	}
}

func (s *Store) fail(err error) {
	if s.onReload != nil {
		s.onReload(err)
	}
}

func (s *Store) readFiles() ([]byte, []byte, error) {
	certPEM, err := s.read(s.certFile)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: certificate file %q: %w", ErrLoad, s.certFile, err)
	}

	keyPEM, err := s.read(s.keyFile)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: key file %q: %w", ErrLoad, s.keyFile, err)
	}

	return certPEM, keyPEM, nil
}

// parse builds the pair. The error of crypto/tls says what is wrong without quoting the key.
func parse(certPEM, keyPEM []byte, certFile, keyFile string) (*tls.Certificate, error) {
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("%w: %q and %q are not a valid pair: %w", ErrLoad, certFile, keyFile, err)
	}

	return &cert, nil
}
