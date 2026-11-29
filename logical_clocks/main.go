package main

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type clock interface {
	handleRequest(w http.ResponseWriter, req *http.Request)
	status() string
	localEvent() int
	send() int
	receive(int) int
}

func main() {
	var numberOfServers int
	numberOfServers = 5
	clocks := make([]clock, numberOfServers)
	servers := make([]*http.Server, numberOfServers)

	for i := range numberOfServers {
		clock := newLamportClock(i)
		clocks[i] = clock

		mux := http.NewServeMux()
		mux.HandleFunc("/", clock.handleRequest)

		s := &http.Server{Addr: fmt.Sprintf(":%d", 8080+i), Handler: mux}
		servers[i] = s
		go s.ListenAndServe()
	}

	experimentEnd := time.After(20 * time.Second)
	meanGapBetweenRequests := time.Duration(4 * time.Millisecond)
	timer := time.NewTimer(0)
	defer timer.Stop()

	var requests sync.WaitGroup

	for {
		// Simulate Poisson distribution of mean requests per unit time
		randomSleep := time.Duration(rand.ExpFloat64() * float64(meanGapBetweenRequests))
		timer.Reset(randomSleep)

		select {
		case <-experimentEnd:
			requests.Wait()

			for _, c := range clocks {
				fmt.Println(c.status())
			}

			for _, s := range servers {
				s.Close()
			}
			return
		case <-timer.C:
			requests.Go(func() {
				// Random local event 
				if rand.IntN(2) == 0 {
					randomServerID := rand.IntN(numberOfServers)
					clocks[randomServerID].localEvent()
				}

				// 3-way HTTP Communication
				senderID := rand.IntN(numberOfServers)
				receiverID := rand.IntN(numberOfServers - 1)
				if receiverID >= senderID {
					receiverID++
				}

				reqTimestamp := clocks[senderID].send()
				url := fmt.Sprintf("http://localhost:%d", 8080+receiverID)

				req, err := http.NewRequest(http.MethodGet, url, nil)
				if err != nil {
					return
				}
				req.Header.Set("X-Lamport-Timestamp", strconv.Itoa(reqTimestamp))

				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return
				}
				defer resp.Body.Close()
				
				if respTimestamp, err :=  strconv.Atoi(resp.Header.Get("X-Lamport-Timestamp")); err == nil {
					clocks[senderID].receive(respTimestamp)
				}
			})
		}
	}
}
