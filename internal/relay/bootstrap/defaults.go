package bootstrap

import (
	"time"
)

// The defaults table. docs/userguide/reference/bootstrap-keys.md documents the same values.
const (
	DefaultAPIAddress = ":1031"
	// DefaultUnixSocketMode is the mode of the socket file when server.unixSocketMode is not set.
	DefaultUnixSocketMode = "0660"
	DefaultLogLevel       = "info"
	DefaultLogFormat      = "json"
	DefaultPollInterval   = 60 * time.Second
	// DefaultStartTimeout is the start timeout: one deadline for everything that must come up before ready.
	DefaultStartTimeout   = time.Minute
	DefaultJitter         = 0.1
	DefaultConnectTimeout = 10 * time.Second
	DefaultRequestTimeout = 30 * time.Second
	DefaultMaxAttempts    = 3
	DefaultMaxBackoff     = 20 * time.Second
	DefaultMaxObjects     = 20000
	DefaultFlushInterval  = 60 * time.Second
	DefaultMaxEvents      = 100000
	DefaultExportFormat   = "json"
	// DefaultShutdownTimeout bounds the stop that follows the drain delay.
	DefaultShutdownTimeout = 15 * time.Second
	// DefaultBlockTimeout is the wait of the block overflow policy of an exporter for room in its queue.
	DefaultBlockTimeout = 50 * time.Millisecond
	// MaxBlockTimeout is the upper bound of the wait of the block overflow policy.
	MaxBlockTimeout = 10 * time.Second
	// DefaultExporterDrainTimeout is the deadline of the final flush of an exporter that leaves.
	DefaultExporterDrainTimeout = 10 * time.Second
	// DefaultRetryAttempts is the attempts of a batch of an exporter, the first included.
	DefaultRetryAttempts = 5
	// DefaultRetryInitialBackoff is the wait before the first retry of an export.
	DefaultRetryInitialBackoff = 200 * time.Millisecond
	// DefaultRetryMaxBackoff caps one wait of the retry of an export.
	DefaultRetryMaxBackoff = 5 * time.Second
	// DefaultRetryMaxElapsed caps the time of the retry of one flush.
	DefaultRetryMaxElapsed = 30 * time.Second
	// MaxRetryBackoff is the upper bound of the backoff settings of the retry of an exporter.
	MaxRetryBackoff = 10 * time.Minute
	// MaxRetryElapsed is the upper bound of the time of the retry of one flush.
	MaxRetryElapsed = time.Hour
	// MaxBatchBytes is the upper bound of the byte limit of a batch of an exporter.
	MaxBatchBytes = 1 << 30
	// DefaultAcceleratorInterval is the window of a burst of notifications of the event accelerator.
	DefaultAcceleratorInterval = 10 * time.Second
	// MinAcceleratorInterval and MaxAcceleratorInterval bound that window.
	MinAcceleratorInterval = time.Second
	MaxAcceleratorInterval = time.Hour
	// MaxShutdownDuration is the upper bound of the drain delay and of the shutdown timeout.
	MaxShutdownDuration = 10 * time.Minute
)

// The bounds of the polling of the flag set sources.
const (
	// MinPollInterval is the shortest accepted poll interval.
	MinPollInterval = time.Second
	// MaxJitterFraction is the exclusive upper bound of the jitter fraction.
	MaxJitterFraction = 1.0
)

func orDefault[T comparable](v *T, def T) *T {
	if v == nil {
		return &def
	}

	return v
}

func (c *Config) applyDefaults() {
	c.StartTimeout = orDefault(c.StartTimeout, Duration(DefaultStartTimeout))
	c.Server.applyDefaults()
	c.Observability.applyDefaults()

	for name, conn := range c.Connections {
		conn.applyDefaults()
		c.Connections[name] = conn
	}

	for name := range c.Exporters {
		exporter := c.Exporters[name]
		exporter.applyDefaults()
		c.Exporters[name] = exporter
	}

	if c.Segments != nil {
		c.Segments.applyDefaults()
	}

	if c.FlagSets == nil && c.Flags != nil {
		// the settings of the polling are the ones of flagSets; with no flag set files there are no sources there
		c.FlagSets = &FlagSets{}
	}

	if c.FlagSets != nil {
		sets := c.FlagSets
		sets.PollInterval = orDefault(sets.PollInterval, Duration(DefaultPollInterval))
		sets.Jitter = orDefault(sets.Jitter, DefaultJitter)
		sets.MaxObjects = orDefault(sets.MaxObjects, DefaultMaxObjects)

		if sets.EventAccelerator != nil {
			sets.EventAccelerator.MinInterval = orDefault(
				sets.EventAccelerator.MinInterval,
				Duration(DefaultAcceleratorInterval),
			)
		}
	}
}

func (s *Server) applyDefaults() {
	s.Shutdown.DrainDelay = orDefault(s.Shutdown.DrainDelay, Delay(0))
	s.Shutdown.Timeout = orDefault(s.Shutdown.Timeout, Duration(DefaultShutdownTimeout))
	s.Streams.inFile = StreamLimitsGiven{
		MaxConnections: s.Streams.MaxConnections != nil,
		ReconnectMin:   s.Streams.ReconnectMin != nil,
		ReconnectMax:   s.Streams.ReconnectMax != nil,
	}
	s.Streams.MaxConnections = orDefault(s.Streams.MaxConnections, DefaultMaxStreams)
	s.Streams.ReconnectMin = orDefault(s.Streams.ReconnectMin, Delay(DefaultReconnectMinimum))
	s.Streams.ReconnectMax = orDefault(s.Streams.ReconnectMax, Delay(DefaultReconnectMax))

	if s.UnixSocketPath != "" && s.UnixSocketMode == "" {
		s.UnixSocketMode = DefaultUnixSocketMode
	}

	// a unix socket replaces the api listener: it is the default one only when there is no socket
	if len(s.Listeners) == 0 && s.UnixSocketPath == "" {
		s.Listeners = []Listener{{Name: RoleAPI, Address: DefaultAPIAddress}}
	}

	for i := range s.Listeners {
		listener := &s.Listeners[i]
		if listener.Role == "" {
			listener.Role = RoleAPI
		}

		if len(listener.Protocols) == 0 {
			listener.Protocols = []string{ProtocolHTTP1}
		}

		if listener.TLS != nil && listener.TLS.MinVersion == "" {
			listener.TLS.MinVersion = TLSVersion12
		}
	}
}

func (o *Observability) applyDefaults() {
	if o.Logging.Level == "" {
		o.Logging.Level = DefaultLogLevel
	}

	if o.Logging.Format == "" {
		o.Logging.Format = DefaultLogFormat
	}

	o.Metrics.Enabled = orDefault(o.Metrics.Enabled, true)
	// tracing.serviceName and tracing.sampler have no default here: a value left out lets OTEL_SERVICE_NAME and
	// OTEL_TRACES_SAMPLER apply, and then the defaults of the OpenTelemetry package (semaphore, parentbased_always_on)
}

func (a *AWS) applyDefaults() {
	if a.Credentials == nil {
		a.Credentials = &Credentials{}
	}

	if a.Credentials.Type == "" {
		a.Credentials.Type = CredentialsChain
	}

	if a.Timeouts == nil {
		a.Timeouts = &Timeouts{}
	}

	a.Timeouts.Connect = orDefault(a.Timeouts.Connect, Duration(DefaultConnectTimeout))
	a.Timeouts.Request = orDefault(a.Timeouts.Request, Duration(DefaultRequestTimeout))

	if a.Retry == nil {
		a.Retry = &Retry{}
	}

	a.Retry.MaxAttempts = orDefault(a.Retry.MaxAttempts, DefaultMaxAttempts)
	a.Retry.MaxBackoff = orDefault(a.Retry.MaxBackoff, Duration(DefaultMaxBackoff))
}

func (c Connection) applyDefaults() {
	if h := c.HTTP; h != nil {
		h.applyDefaults()
	}

	c.Cloud.applyDefaults()

	if k := c.Valkey; k != nil && k.Pipelining == "" {
		k.Pipelining = PipeliningAuto
	}

	if a := c.aws(); a != nil {
		a.applyDefaults()
	}

	if s3Conn := c.S3; s3Conn != nil {
		if s3Conn.RequestChecksumCalculation == "" {
			s3Conn.RequestChecksumCalculation = ChecksumWhenSupported
		}

		if s3Conn.ResponseChecksumValidation == "" {
			s3Conn.ResponseChecksumValidation = ChecksumWhenSupported
		}
	}
}

func (e *Exporter) applyDefaults() {
	e.FlushInterval = orDefault(e.FlushInterval, Duration(DefaultFlushInterval))
	e.MaxEventInMemory = orDefault(e.MaxEventInMemory, DefaultMaxEvents)
	e.BlockTimeout = orDefault(e.BlockTimeout, Duration(DefaultBlockTimeout))
	e.DrainTimeout = orDefault(e.DrainTimeout, Duration(DefaultExporterDrainTimeout))

	if e.OverflowPolicy == "" {
		e.OverflowPolicy = OverflowDropNewest
	}

	if e.Retry == nil {
		e.Retry = &ExporterRetry{}
	}

	e.Retry.MaxAttempts = orDefault(e.Retry.MaxAttempts, DefaultRetryAttempts)
	e.Retry.InitialBackoff = orDefault(e.Retry.InitialBackoff, Duration(DefaultRetryInitialBackoff))
	e.Retry.MaxBackoff = orDefault(e.Retry.MaxBackoff, Duration(DefaultRetryMaxBackoff))
	e.Retry.MaxElapsed = orDefault(e.Retry.MaxElapsed, Duration(DefaultRetryMaxElapsed))

	if e.Retry.OnExhausted == "" {
		e.Retry.OnExhausted = RetryKeep
	}

	switch e.Kind {
	case ExporterFile, ExporterS3, ExporterGoogleStorage, ExporterAzure:
		if e.Format == "" {
			e.Format = DefaultExportFormat
		}
	}
}
