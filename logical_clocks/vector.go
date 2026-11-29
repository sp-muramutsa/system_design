package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sync"
)

type vectorClock struct {
	id int
	localCounter []int
	mu sync.Mutex
}

func newVectorClock(id int, quorumLength int) *vectorClock {
	return &vectorClock{
		id: id,
		localCounter: make([]int, quorumLength),
	}
}

func (c *vectorClock) handleRequest(w http.ResponseWriter, req *http.Request) {
	var incoming []int

	if err := json.Unmarshal([]byte(req.Header.Get("X-Logical-Timestamp")), &incoming); 
	err != nil || len(incoming) != len(c.localCounter) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	curr := c.receive(incoming)
	encoded, err := json.Marshal(curr)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	w.Header().Set("X-Logical-Timestamp", string(encoded))
	w.WriteHeader(http.StatusOK)
	fmt.Printf("Server %d( local : %d) %v\n", c.id, curr[c.id], c.localCounter)
}

func (c *vectorClock) status() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fmt.Sprintf("Server %d( local : %d) %v\n", c.id, c.localCounter[c.id], c.localCounter)
}

func (c *vectorClock) localEvent() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.localCounter[c.id]++ 
	return slices.Clone(c.localCounter)
}

func (c *vectorClock) send() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.localCounter[c.id]++ 
	return slices.Clone(c.localCounter)
}

func (c *vectorClock) receive(globalVector []int) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	numberOfClocks := len(c.localCounter)
	for i := range numberOfClocks {
		c.localCounter[i] = max(c.localCounter[i], globalVector[i])
	}
	c.localCounter[c.id]++
	return slices.Clone(c.localCounter)
}