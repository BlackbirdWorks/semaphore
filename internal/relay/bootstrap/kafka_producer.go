package bootstrap

// KafkaMetadata is sarama `Metadata`.
type KafkaMetadata struct {
	Retry *KafkaRetry `json:"retry,omitzero" yaml:"retry,omitempty"`
	// RefreshFrequency and Timeout are the sarama fields of the same names.
	RefreshFrequency *Duration `json:"refreshFrequency,omitempty" validate:"-" yaml:"refreshFrequency,omitempty"`
	Timeout          *Duration `json:"timeout,omitempty"          validate:"-" yaml:"timeout,omitempty"`
	// Full, AllowAutoTopicCreation and SingleFlight are the sarama fields of the same names.
	Full *bool `json:"full,omitempty" validate:"-" yaml:"full,omitempty"`

	AllowAutoTopicCreation *bool `json:"allowAutoTopicCreation,omitempty" yaml:"allowAutoTopicCreation,omitempty"`

	SingleFlight *bool `json:"singleFlight,omitempty" validate:"-" yaml:"singleFlight,omitempty"`
}

// KafkaProducer is sarama `Producer`. `Return.Successes` and `Return.Errors` are always true, as in version 1.
type KafkaProducer struct {
	Retry       *KafkaProducerRetry `json:"retry,omitzero"       yaml:"retry,omitempty"`
	Flush       *KafkaFlush         `json:"flush,omitzero"       yaml:"flush,omitempty"`
	Transaction *KafkaTransaction   `json:"transaction,omitzero" yaml:"transaction,omitempty"`
	// Timeout is sarama `Producer.Timeout`.
	Timeout *Duration `json:"timeout,omitempty" validate:"-" yaml:"timeout,omitempty"`
	// Idempotent is sarama `Producer.Idempotent`.
	Idempotent *bool `json:"idempotent,omitempty" validate:"-" yaml:"idempotent,omitempty"`
	// RequiredAcks is sarama `Producer.RequiredAcks`: none, local or all.
	RequiredAcks string `json:"requiredAcks,omitempty" validate:"omitempty,oneof=none local all" yaml:"requiredAcks,omitempty"` //nolint:lll // struct tags can not be wrapped

	// Compression is sarama `Producer.Compression`.
	Compression string `json:"compression,omitempty" validate:"omitempty,oneof=none gzip snappy lz4 zstd" yaml:"compression,omitempty"` //nolint:lll // struct tags can not be wrapped

	// Partitioner picks the sarama `Producer.Partitioner` constructor.
	Partitioner string `json:"partitioner,omitempty" validate:"omitempty,oneof=hash random roundrobin" yaml:"partitioner,omitempty"` //nolint:lll // struct tags can not be wrapped

	// MaxMessageBytes and CompressionLevel are the sarama fields of the same names.
	MaxMessageBytes int `json:"maxMessageBytes,omitzero" validate:"min=0" yaml:"maxMessageBytes,omitempty"`

	CompressionLevel int `json:"compressionLevel,omitzero" validate:"-" yaml:"compressionLevel,omitempty"`
}

// KafkaFlush is sarama `Producer.Flush`.
type KafkaFlush struct {
	Frequency *Duration `json:"frequency,omitempty" validate:"-" yaml:"frequency,omitempty"`

	Bytes int `json:"bytes,omitzero" validate:"min=0" yaml:"bytes,omitempty"`

	Messages int `json:"messages,omitzero" validate:"min=0" yaml:"messages,omitempty"`

	MaxMessages int `json:"maxMessages,omitzero" validate:"min=0" yaml:"maxMessages,omitempty"`
}

// KafkaTransaction is sarama `Producer.Transaction`.
type KafkaTransaction struct {
	Retry *KafkaRetry `json:"retry,omitzero" yaml:"retry,omitempty"`
	// Timeout is sarama `Producer.Transaction.Timeout`.
	Timeout *Duration `json:"timeout,omitempty" validate:"-" yaml:"timeout,omitempty"`
	// ID is sarama `Producer.Transaction.ID`.
	ID string `json:"id,omitempty" validate:"-" yaml:"id,omitempty"`
}
