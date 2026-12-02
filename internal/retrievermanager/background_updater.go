package retrievermanager

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

const (
	// jitterFraction is the share of the polling interval that the jitter can add or remove.
	jitterFraction = 0.1
)

// backgroundUpdater contains what is needed to manage the
// background update of the flags.
type backgroundUpdater struct {
	// ticks delivers the moments of the polls; stopTicks releases whatever delivers them.
	ticks     <-chan time.Time
	stopTicks func()
	// stopped ends when the updater is closed; it is the stop of the poller loop, which the context of Init does not
	// end.
	stopped    context.Context
	stopCancel context.CancelFunc
}

// Ticker is the source of the moments at which the manager polls its retrievers: it returns the channel of the
// ticks for an interval, and the function that stops them. The default is a [time.Ticker].
type Ticker func(interval time.Duration) (ticks <-chan time.Time, stop func())

// realTicker is the default [Ticker].
func realTicker(interval time.Duration) (<-chan time.Time, func()) {
	return poller.NewTicker(interval)
}

// newBackgroundUpdater init default value for the ticker and the channel.
func newBackgroundUpdater(pollingInterval time.Duration, useJitter bool, newTicker Ticker) backgroundUpdater {
	if newTicker == nil {
		newTicker = realTicker
	}

	tickerDuration := pollingInterval
	if useJitter {
		// we accept a deviation of maximum 10% of the polling interval
		maxJitter := float64(pollingInterval) * jitterFraction

		jitter := time.Duration(0)
		if int64(maxJitter) > 0 {
			jitter = time.Duration(rand.Int64N(int64(maxJitter))) //nolint:gosec // jitter, not security sensitive
		}

		if jitter%2 == 0 {
			tickerDuration = pollingInterval + jitter
		} else {
			tickerDuration = pollingInterval - jitter
		}
	}

	ticks, stop := newTicker(tickerDuration)

	stopped, stopCancel := context.WithCancel(context.Background())

	return backgroundUpdater{ticks: ticks, stopTicks: stop, stopped: stopped, stopCancel: stopCancel}
}

// close stops the ticker and closes the channel.
func (bgu *backgroundUpdater) close() {
	if bgu.stopCancel != nil {
		bgu.stopCancel()
	}

	if bgu.stopTicks != nil {
		bgu.stopTicks()
	}
}
