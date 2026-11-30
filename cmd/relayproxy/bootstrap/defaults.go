package bootstrap

import "time"

// The defaults table. docs/relay-proxy/bootstrap-config.md documents the same values.
const (
	DefaultAPIAddress = ":1031"
	// DefaultUnixSocketMode is the mode of the socket file when server.unixSocketMode is not set.
	DefaultUnixSocketMode = "0660"
	DefaultLogLevel       = "info"
	DefaultLogFormat      = "json"
	DefaultServiceName    = "semaphore"
	DefaultSampler        = "parentbased_always_off"
	DefaultPollInterval   = 60 * time.Second
	// DefaultClaimGrace is the default of controlPlane.direct.claimGrace.
	DefaultClaimGrace = 10 * time.Minute
	DefaultJitter         = 0.1
	DefaultConnectTimeout = 10 * time.Second
	DefaultRequestTimeout = 30 * time.Second
	DefaultMaxAttempts    = 3
	DefaultMaxBackoff     = 20 * time.Second
	DefaultChannel        = "stable"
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

func orDefault[T comparable](v *T, def T) *T {
	if v == nil {
		return &def
	}

	return v
}

func (c *Config) applyDefaults() {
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

	if c.ControlPlane != nil {
		if c.FlagSets != nil {
			direct := &c.ControlPlane.Direct
			direct.PollInterval = orDefault(direct.PollInterval, Duration(DefaultPollInterval))
			direct.Jitter = orDefault(direct.Jitter, DefaultJitter)
			direct.MaxObjects = orDefault(direct.MaxObjects, DefaultMaxObjects)
			direct.ClaimGrace = orDefault(direct.ClaimGrace, Duration(DefaultClaimGrace))
		}

		manifest := &c.ControlPlane.Manifest
		if manifest.Channel == "" {
			manifest.Channel = DefaultChannel
		}

		manifest.PollInterval = orDefault(manifest.PollInterval, Duration(DefaultPollInterval))
		manifest.Jitter = orDefault(manifest.Jitter, DefaultJitter)
		manifest.MaxObjects = orDefault(manifest.MaxObjects, DefaultMaxObjects)

		if manifest.Accelerator != nil {
			manifest.Accelerator.MinInterval = orDefault(
				manifest.Accelerator.MinInterval,
				Duration(DefaultAcceleratorInterval),
			)
		}
	}
}

func (s *Server) applyDefaults() {
	s.Shutdown.DrainDelay = orDefault(s.Shutdown.DrainDelay, Delay(0))
	s.Shutdown.Timeout = orDefault(s.Shutdown.Timeout, Duration(DefaultShutdownTimeout))
	s.Streams.MaxConnections = orDefault(s.Streams.MaxConnections, DefaultMaxStreams)
	s.Streams.ReconnectMin = orDefault(s.Streams.ReconnectMin, Delay(DefaultReconnectMin))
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

	if o.Tracing.ServiceName == "" {
		o.Tracing.ServiceName = DefaultServiceName
	}

	if o.Tracing.Sampler == "" {
		o.Tracing.Sampler = DefaultSampler
	}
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

	if g := c.Cloud.GoogleStorage(); g != nil {
		g.applyDefaults()
	}

	if a := c.Cloud.AzureBlobStorage(); a != nil {
		a.applyDefaults()
	}

	if k := c.Valkey; k != nil && k.Pipelining == "" {
		k.Pipelining = PipeliningAlways
	}

	if a := c.aws(); a != nil {
		a.applyDefaults()
	}

	if s3Conn := c.S3; s3Conn != nil {
		if s3Conn.Poll == nil {
			s3Conn.Poll = &Poll{}
		}

		s3Conn.Poll.Interval = orDefault(s3Conn.Poll.Interval, Duration(DefaultPollInterval))
		s3Conn.Poll.Jitter = orDefault(s3Conn.Poll.Jitter, DefaultJitter)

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
