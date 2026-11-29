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
	var clientClock int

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
			clientClock++
			timestamp := clientClock
			requests.Go(func() {
				serverID := rand.IntN(numberOfServers)
				url := fmt.Sprintf("http://localhost:%d", 8080+serverID)

				req, err := http.NewRequest(http.MethodGet, url, nil)
				if err != nil {
					return
				}
				req.Header.Set("X-Lamport-Timestamp", strconv.Itoa(timestamp))

				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					return 
				}
				defer resp.Body.Close()
			})
		}
	}
}

