package main

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
)

type lamportClock struct {
	id      int
	counter int
	mu      sync.Mutex
}

func newLamportClock(id int) *lamportClock {
	return &lamportClock{
		id: id,
	}
}

func (c *lamportClock) handleRequest(w http.ResponseWriter, req *http.Request) {
	timestamp, err := strconv.Atoi(req.Header.Get("X-Lamport-Timestamp"))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	c.counter = 1 + max(c.counter, timestamp)
	curr := c.counter
	c.mu.Unlock()

	w.Header().Set("X-Lamport-Timestamp", strconv.Itoa(curr))
	w.WriteHeader(http.StatusOK)
	fmt.Printf("Clock %d: %d\n", c.id, curr)
}

func (c *lamportClock) status() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fmt.Sprintf("Server %d: %d", c.id, c.counter)
}
