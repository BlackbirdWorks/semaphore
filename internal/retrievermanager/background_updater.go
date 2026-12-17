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
	// updaterChan is closed with the updater; the loop of the poll ends with it, not with the context of the caller.
	updaterChan chan struct{}
}

// loopContext returns the context of the loop of the poll: it has the values of parent but not its end, and it ends
// when the updater is closed. The returned function releases it, and must be called when the loop returns.
func (bgu *backgroundUpdater) loopContext(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	watched := make(chan struct{})

	go func() {
		defer close(watched)

		select {
		case <-bgu.updaterChan:
			cancel()
		case <-ctx.Done():
		}
	}()

	return ctx, func() {
		cancel()
		<-watched
	}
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

	return backgroundUpdater{ticks: ticks, stopTicks: stop, updaterChan: make(chan struct{})}
}

// close stops the ticker and ends the loop of the poll.
func (bgu *backgroundUpdater) close() {
	if bgu.updaterChan != nil {
		close(bgu.updaterChan)
	}

	if bgu.stopTicks != nil {
		bgu.stopTicks()
	}
}
