package corehttp_test

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readLog is what a client got: the bodies of the answers, and what failed.
type readLog struct {
	answers  []string
	failures []string
}

// readUntil is one client of the read endpoints that runs until it is stopped and keeps every answer it got.
func readUntil(tb testing.TB, stop <-chan struct{}, rig *v2, method, target, body string) readLog {
	tb.Helper()

	var log readLog

	for {
		select {
		case <-stop:
			return log
		default:
		}

		req, err := http.NewRequestWithContext(tb.Context(), method, rig.url+target, strings.NewReader(body))
		if err != nil {
			log.failures = append(log.failures, err.Error())

			continue
		}

		req.Header.Set(xAPIKey, tenantKey)
		req.Header.Set(contentType, applicationJSON)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			log.failures = append(log.failures, err.Error())

			continue
		}

		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		switch {
		case err != nil:
			log.failures = append(log.failures, err.Error())
		case resp.StatusCode != http.StatusOK:
			log.failures = append(log.failures, resp.Status+" "+string(data))
		default:
			log.answers = append(log.answers, string(data))
		}
	}
}

// The answers that are served from stored bytes are the answers of one generation, never a mix of two: clients read
// the flag change and the configuration without stopping while the relay swaps between two generations again and
// again, and every answer is the whole body of one of the two.
func TestE2E_ReadAnswersAreOfOneGenerationDuringSwaps(t *testing.T) {
	t.Parallel()

	const (
		readers = 4
		swaps   = 8
	)

	tests := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "flag change", method: http.MethodGet, path: pathChange},
		{name: "configuration of every flag", method: http.MethodPost, path: pathConfig, body: configAll},
		{name: "configuration of a list", method: http.MethodPost, path: pathConfig, body: configList},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)
			generationA := flagsYAML
			generationB := strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1)

			read := func() string {
				status, _, body := do(t, tt.method, rig.url+tt.path, tt.body, keyHeader(tenantKey))
				require.Equal(t, http.StatusOK, status)

				return string(body)
			}

			bodyA := read()

			rig.flags[flagsObject] = []byte(generationB)
			rig.publish(t)
			rig.poll(t)

			bodyB := read()
			require.NotEqual(t, bodyA, bodyB, "the two generations answer differently")

			stop := make(chan struct{})
			logs := make([]readLog, readers)

			var group sync.WaitGroup

			for i := range readers {
				group.Go(func() {
					logs[i] = readUntil(t, stop, rig, tt.method, tt.path, tt.body)
				})
			}

			for i := range swaps {
				next := generationA
				if i%2 == 1 {
					next = generationB
				}

				rig.flags[flagsObject] = []byte(next)
				rig.publish(t)
				rig.poll(t)
			}

			close(stop)
			group.Wait()

			total := 0

			for i := range readers {
				assert.Empty(t, logs[i].failures, "reader %d failed", i)

				for _, answer := range logs[i].answers {
					total++

					if answer != bodyA && answer != bodyB {
						assert.Failf(t, "a body of neither generation", "%s", answer)
					}
				}
			}

			assert.Positive(t, total, "the readers got answers during the swaps")
		})
	}
}
