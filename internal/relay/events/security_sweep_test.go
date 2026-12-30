package events_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

func TestNewExporterDef_AuthAndKafkaKeyScrubbing(t *testing.T) {
	t.Parallel()

	const (
		pemCA   = "/ca.pem"
		pemCert = "/cert.pem"
		pemKey  = "/key.pem"
	)

	bearerTok := testsecret.Decode("Y2FuYXJ5LWJlYXJlci10b2tlbi03YTFm")
	basicPass := testsecret.Decode("Y2FuYXJ5LWJhc2ljLXBhc3MtM2M5ZA==")
	basicPair := "svc:" + basicPass
	basicB64 := base64.StdEncoding.EncodeToString([]byte(basicPair))

	tests := []struct {
		name      string
		errText   string
		forbidden string
		secrets   []string
	}{
		{
			name:      "bare bearer token",
			secrets:   []string{"Bearer " + bearerTok},
			errText:   "token=" + bearerTok,
			forbidden: bearerTok,
		},
		{
			name:      "basic base64 credential",
			secrets:   []string{"Basic " + basicB64},
			errText:   "auth=" + basicB64,
			forbidden: basicB64,
		},
		{
			name:      "basic decoded password",
			secrets:   []string{"Basic " + basicB64},
			errText:   "password=" + basicPass,
			forbidden: basicPass,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "auth",
				Kind:     kindWebhook,
				Identity: "id-1",
				Exporter: echoExporter{err: fmt.Errorf("%s: %w", tt.errText, errRemote)},
				Config: exporter.Config{
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxEventInMemory: 0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
				Secrets: tt.secrets,
			})

			err := def.Config.Exporter.Export(context.Background(), nil)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), tt.forbidden)
			assert.Contains(t, err.Error(), redacted)
		})
	}

	t.Run("kafka tls key PEM is not exposed in exporter def or mismatch error", func(t *testing.T) {
		t.Parallel()

		certPEM, keyPEM := pemPair(t)
		_, def, err := buildKafka(t, kafkaTLSFull, map[string][]byte{
			pemCA:   certPEM,
			pemCert: certPEM,
			pemKey:  keyPEM,
		})
		require.NoError(t, err)
		assert.NotContains(t, def.Identity, string(keyPEM))
		assert.NotContains(t, def.String(), string(keyPEM))
		assert.NotContains(t, def.GoString(), string(keyPEM))

		_, otherKeyPEM := pemPair(t)
		_, _, err = buildKafka(t, kafkaTLSFull, map[string][]byte{
			pemCA:   certPEM,
			pemCert: certPEM,
			pemKey:  otherKeyPEM,
		})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), string(otherKeyPEM))
	})
}
