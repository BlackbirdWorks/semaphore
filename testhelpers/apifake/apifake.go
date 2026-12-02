// Package apifake holds what the fakes of the repository APIs (githubfake, gitlabfake, bitbucketfake) share: the
// record of the requests a fake saw, the access token a private repository requires, and the answers of an exhausted
// request limit. A fake keeps its own routing and its own answers for a missing file or a wrong token, which differ
// by service.
package apifake

import (
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Journal is the record of the requests a fake saw, in order. The zero value is ready.
type Journal[T any] struct {
	seen []T
	mu   sync.Mutex
}

// Add appends a request.
func (j *Journal[T]) Add(request T) {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.seen = append(j.seen, request)
}

// All returns a copy of the requests, in order.
func (j *Journal[T]) All() []T {
	j.mu.Lock()
	defer j.mu.Unlock()

	return append([]T(nil), j.seen...)
}

// Gate is the access token and the request limit of a fake. The zero value is a public repository without a limit.
type Gate struct {
	token      string
	prefix     string
	retryAfter string
	reset      time.Time
	status     int
	mu         sync.Mutex
}

// RequireToken makes the repository private: Token returns the token that a request must carry. Empty makes it
// public.
func (g *Gate) RequireToken(token string) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.token = token
}

// Token returns the token that a request must carry, empty for a public repository.
func (g *Gate) Token() string {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.token
}

// Throttle makes the fake answer every request with the status and the headers of an exhausted limit: <prefix>Remaining
// 0 and <prefix>Reset when reset is set, and a Retry-After of that many seconds when it is positive. Zero reset and no
// wait end the throttling.
func (g *Gate) Throttle(status int, prefix string, reset time.Time, retryAfterSeconds int) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.status, g.prefix, g.reset, g.retryAfter = status, prefix, reset, ""
	if retryAfterSeconds > 0 {
		g.retryAfter = strconv.Itoa(retryAfterSeconds)
	}

	if reset.IsZero() && g.retryAfter == "" {
		g.status = 0
	}
}

// Answered writes the throttling answer and reports true while the fake is throttled.
func (g *Gate) Answered(w http.ResponseWriter) bool {
	g.mu.Lock()
	status, prefix, reset, retry := g.status, g.prefix, g.reset, g.retryAfter
	g.mu.Unlock()

	if status == 0 {
		return false
	}

	if !reset.IsZero() {
		w.Header().Set(prefix+"Remaining", "0")
		w.Header().Set(prefix+"Reset", strconv.FormatInt(reset.Unix(), 10))
	}

	if retry != "" {
		w.Header().Set("Retry-After", retry)
	}

	http.Error(w, "request limit reached", status)

	return true
}
