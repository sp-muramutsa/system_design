package main

import (
	"sync"
	"time"
)

type slidingWindowCounter struct {
	currentCounter, prevCounter int
	resetTicker                 *time.Ticker
	startOfCurrentWindow        time.Time
	windowLength                time.Duration
	capacity                    int
	done                        chan struct{}
	mu 							sync.Mutex
}

func newSlidingWindowCounter(windowLength time.Duration, capacity int) *slidingWindowCounter {
	counter := slidingWindowCounter{
		resetTicker: time.NewTicker(windowLength),
		windowLength: windowLength,
		capacity:     capacity,
		done:         make(chan struct{}),
	}
	counter.startOfCurrentWindow = time.Now()
	return &counter
}

func (c *slidingWindowCounter) resetWindow() {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.resetTicker.Stop()
	for {
		select {
		case <-c.resetTicker.C:
			c.startOfCurrentWindow = time.Now()
			c.prevCounter = c.currentCounter
			c.currentCounter = 0
		case <-c.done:
			return
	}
	}
}

func (c *slidingWindowCounter) canHandleRequest() bool {
	now := time.Now()
	timeElapsed := float64(now.Sub(c.startOfCurrentWindow))
	windowLength := float64(c.windowLength)

	ratioOfPrevRequests := (windowLength - timeElapsed) / windowLength
	if ratioOfPrevRequests < 0 { ratioOfPrevRequests = 0 }
	
	estimatedNumberOfRequests := int(ratioOfPrevRequests * float64(c.prevCounter)) + c.currentCounter

	if estimatedNumberOfRequests >= c.capacity {
		return false
	}
	c.currentCounter++
	return true
}
