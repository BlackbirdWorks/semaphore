package corehttp_test

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readAnswer is what a client got: the body of an answer and its tag.
type readAnswer struct {
	body string
	tag  string
}

// readLog is what a client got: its answers, and what failed.
type readLog struct {
	answers  []readAnswer
	failures []string
}

// readOnce is one request of a client: its answer, or what failed. A request that the end of ctx cut short is neither.
func readOnce(ctx context.Context, rig *v2, method, target, body string) (readAnswer, string, bool) {
	req, err := http.NewRequestWithContext(ctx, method, rig.url+target, strings.NewReader(body))
	if err != nil {
		return readAnswer{}, err.Error(), false
	}

	req.Header.Set(xAPIKey, tenantKey)
	req.Header.Set(contentType, applicationJSON)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return readAnswer{}, "", false
		}

		return readAnswer{}, err.Error(), false
	}

	data, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	switch {
	case err != nil:
		if ctx.Err() != nil {
			return readAnswer{}, "", false
		}

		return readAnswer{}, err.Error(), false
	case resp.StatusCode != http.StatusOK:
		return readAnswer{}, resp.Status + " " + string(data), false
	default:
		return readAnswer{body: string(data), tag: resp.Header.Get("ETag")}, "", true
	}
}

// readUntil is one client of the read endpoints that runs until ctx ends and keeps every answer it got. It reports
// through what it returns, never through the test, so it is safe off the test goroutine. It sends on started once,
// after its first request has ended.
func readUntil(ctx context.Context, started chan<- struct{}, rig *v2, method, target, body string) readLog {
	var log readLog

	for first := true; ctx.Err() == nil; first = false {
		answer, failure, ok := readOnce(ctx, rig, method, target, body)

		switch {
		case ok:
			log.answers = append(log.answers, answer)
		case failure != "":
			log.failures = append(log.failures, failure)
		}

		if first {
			started <- struct{}{}
		}
	}

	return log
}

// The answers that are served from stored bytes are the answers of one generation, never a mix of two: clients read
// the flag change and the configuration without stopping while the relay swaps between two generations again and
// again. The generations differ in every flag (the name of its default rule), in a variation and in the flags they
// hold, so an answer that took a piece of one and a piece of the other equals neither whole answer; each answer is
// the body and the tag of one generation. The enrichment is part of the bootstrap file, which a reload of the flags
// does not change, so it is the same in both and is covered by the byte-identity fixtures.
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
			generationB := strings.Replace(
				strings.ReplaceAll(flagsYAML, "name: default", "name: other-default"), "a: alpha", stringFlagEdited, 1,
			) + addedFlagYAML

			read := func() readAnswer {
				status, header, body := do(t, tt.method, rig.url+tt.path, tt.body, keyHeader(tenantKey))
				require.Equal(t, http.StatusOK, status)

				return readAnswer{body: string(body), tag: header.Get("ETag")}
			}

			answerA := read()

			rig.flags[flagsObject] = []byte(generationB)
			rig.publish(t)
			rig.poll(t)

			answerB := read()
			require.NotEqual(t, answerA.body, answerB.body, "the two generations answer differently")
			require.NotEqual(t, answerA.tag, answerB.tag, "the two generations have different tags")

			// the readers stop on every way out of the test, the failing require of publish or poll included
			ctx, stop := context.WithCancel(t.Context())
			logs := make([]readLog, readers)
			started := make(chan struct{}, readers)

			var group sync.WaitGroup

			t.Cleanup(func() {
				stop()
				group.Wait()
			})

			for i := range readers {
				group.Go(func() {
					logs[i] = readUntil(ctx, started, rig, tt.method, tt.path, tt.body)
				})
			}

			// the swaps begin when every reader has had an answer of the first generation
			for range readers {
				<-started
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

			stop()
			group.Wait()

			total := 0

			for i := range readers {
				assert.Empty(t, logs[i].failures, "reader %d failed", i)

				for _, answer := range logs[i].answers {
					total++

					if answer != answerA && answer != answerB {
						assert.Failf(
							t, "an answer that is the body and the tag of neither generation", "tag %s: %s",
							answer.tag, answer.body,
						)
					}
				}
			}

			assert.Positive(t, total, "the readers got answers during the swaps")
		})
	}
}
