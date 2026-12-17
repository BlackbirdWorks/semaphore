package retrievermanager

import (
	"context"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/jitter"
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
	// loop is the context of the loop of the poll: it has the values of the context that created the updater but not
	// its end, and it ends when the updater is closed (cancel).
	loop   context.Context
	cancel context.CancelFunc
}

// Ticker is the source of the moments at which the manager polls its retrievers: it returns the channel of the
// ticks for an interval, and the function that stops them. The default is a [time.Ticker].
type Ticker func(interval time.Duration) (ticks <-chan time.Time, stop func())

// realTicker is the default [Ticker].
func realTicker(interval time.Duration) (<-chan time.Time, func()) {
	return poller.NewTicker(interval)
}

// newBackgroundUpdater init default value for the ticker and the channel.
func newBackgroundUpdater(parent context.Context, pollingInterval time.Duration, useJitter bool, newTicker Ticker) backgroundUpdater {
	if newTicker == nil {
		newTicker = realTicker
	}

	tickerDuration := pollingInterval
	if useJitter {
		// we accept a deviation of maximum 10% of the polling interval
		maxJitter := float64(pollingInterval) * jitterFraction

		jitterDelay := time.Duration(0)
		if int64(maxJitter) > 0 {
			jitterDelay = time.Duration(jitter.Fraction() * maxJitter)
		}

		if jitterDelay%2 == 0 {
			tickerDuration = pollingInterval + jitterDelay
		} else {
			tickerDuration = pollingInterval - jitterDelay
		}
	}

	ticks, stop := newTicker(tickerDuration)

	loop, cancel := context.WithCancel(context.WithoutCancel(parent))

	return backgroundUpdater{ticks: ticks, stopTicks: stop, loop: loop, cancel: cancel}
}

// close stops the ticker and ends the loop of the poll.
func (bgu *backgroundUpdater) close() {
	if bgu.cancel != nil {
		bgu.cancel()
	}

	if bgu.stopTicks != nil {
		bgu.stopTicks()
	}
}
