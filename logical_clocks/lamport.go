package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
)

type lamportClock struct {
	id      int
	counter []int
	mu      sync.Mutex
}

func newLamportClock(id int) *lamportClock {
	return &lamportClock{
		id: id,
		counter: make([]int, 1),
	}
}

func (c *lamportClock) handleRequest(w http.ResponseWriter, req *http.Request) {
	var timestamp []int
	
	if err := json.Unmarshal([]byte(req.Header.Get("X-Logical-Timestamp")), &timestamp);
	err != nil || len(timestamp) != 1 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	
	curr := c.receive(timestamp)
	encoded, err := json.Marshal(curr)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	
	w.Header().Set("X-Logical-Timestamp", string(encoded))
	w.WriteHeader(http.StatusOK)
	fmt.Printf("Clock %d: %d\n", c.id, curr)
}

func (c *lamportClock) status() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fmt.Sprintf("Server %d: %d", c.id, c.counter[0])
}

func (c *lamportClock) localEvent() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counter[0]++
	return slices.Clone(c.counter)
}

func (c *lamportClock) send() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counter[0]++
	return slices.Clone(c.counter)
}

func (c *lamportClock) receive(timestamp []int) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counter[0] = 1 + max(c.counter[0], timestamp[0])
	return slices.Clone(c.counter)
}
