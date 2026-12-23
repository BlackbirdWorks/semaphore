package events_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

func TestBuilder_IdentityKeyHMAC(t *testing.T) {
	t.Parallel()

	cfg, opts := parseDoc(t, "version: 2\n"+kafkaBase, map[string]string{})
	specs := events.SpecsFrom(cfg)

	var keyA, keyB [sha256.Size]byte
	copy(keyA[:], bytes.Repeat([]byte{0x11}, sha256.Size))
	copy(keyB[:], bytes.Repeat([]byte{0x22}, sha256.Size))

	specsA := specs
	specsA.IdentityKey = &keyA
	specsB := specs
	specsB.IdentityKey = &keyB

	firstA, err := events.Builder{Secrets: opts}.Exporters(t.Context(), specsA)
	require.NoError(t, err)
	secondA, err := events.Builder{Secrets: opts}.Exporters(t.Context(), specsA)
	require.NoError(t, err)
	firstB, err := events.Builder{Secrets: opts}.Exporters(t.Context(), specsB)
	require.NoError(t, err)

	require.Len(t, firstA, 1)
	require.Len(t, secondA, 1)
	require.Len(t, firstB, 1)

	assert.Equal(t, firstA[0].Identity, secondA[0].Identity)
	assert.NotEqual(t, firstA[0].Identity, firstB[0].Identity)
	assert.NotContains(t, firstA[0].String(), firstA[0].Identity[:8])
	assert.NotContains(t, firstA[0].GoString(), firstA[0].Identity[:8])
}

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
