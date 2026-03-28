package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/k0kubun/pp"
)

// LogLine simulates an incoming log event (think Sematext agent ingesting logs)
type LogLine struct {
	ID      int
	Message string
}

// processLog simulates doing work on a log line (parsing, enriching, forwarding to Kafka, etc.)
// This one's done for you — just simulates some work.
func processLog(line LogLine) {
	time.Sleep(200 * time.Millisecond) // simulate I/O
	fmt.Printf("[worker] processed log #%d: %s\n", line.ID, line.Message)
}

// worker reads from the jobs channel and processes each log line.
//
// TODO: Implement this function.
// Requirements:
//   - Use a for loop with select to listen on BOTH ctx.Done() and the jobs channel
//   - When ctx is cancelled, print "[worker X] shutting down" and return
//   - When a job is received, call processLog(job)
//   - When the jobs channel is closed (no more work), return
//   - Call wg.Done() when the worker exits (think about where to put this)
func worker(ctx context.Context, id int, jobs <-chan LogLine, wg *sync.WaitGroup) {
	// YOUR CODE HERE
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			pp.Printf("[worker %d]: Gracefull shutdown initiated.....", id)
			time.Sleep(50 * time.Millisecond)
			pp.Println(".")
			time.Sleep(50 * time.Millisecond)
			pp.Println(".")
			time.Sleep(50 * time.Millisecond)
			pp.Println(".")
			pp.Printf("[worker %d]: Gracefully shutting down. See ya later spacecowboy", id)
			return
		case logLine, ok := <-jobs:
			if !ok {
				pp.Println("Channel closed ")
				return
			}
			processLog(logLine)
		}
	}
}

// startPool launches n workers and returns the jobs channel you send work into.
//
// TODO: Implement this function.
// Requirements:
//   - Create a buffered jobs channel (buffer size = numWorkers)
//   - Launch numWorkers goroutines, each running the worker function
//   - Return the jobs channel so the caller can send work into it
func startPool(ctx context.Context, numWorkers int, wg *sync.WaitGroup) chan<- LogLine {
	// YOUR CODE HERE
	jobs := make(chan LogLine, numWorkers)
	for id := range numWorkers {
		wg.Add(1)
		go worker(ctx, id, jobs, wg)
	}
	return jobs // replace this
}

func main() {
	// TODO: Implement main.
	// Requirements:
	//   1. Create a context with cancel (context.WithCancel)
	//   2. Create a sync.WaitGroup
	//   3. Start a pool of 3 workers using startPool
	//   4. Simulate sending 20 log lines into the jobs channel
	//      (use a goroutine for this so it doesn't block)
	//   5. After 2 seconds, cancel the context (simulating SIGTERM / shutdown signal)
	//   6. Close the jobs channel after cancellation
	//   7. Wait for all workers to finish (wg.Wait)
	//   8. Print "[main] all workers stopped. clean shutdown."
	//
	// Think about: what happens to the logs that haven't been processed yet?
	// In an interview, this is the kind of trade-off question they'll ask.

	fmt.Println("[main] starting log processing pipeline...")

	// YOUR CODE HERE
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup

	jobs := startPool(ctx, 3, &wg)

	go func() {
		for i := 1; i <= 20; i++ {
			select {
			case <-ctx.Done():
				return
			case jobs <- LogLine{
				ID:      i,
				Message: fmt.Sprintf("log number %d.", i),
			}:
			}
		}
	}()

	time.Sleep(2 * time.Second)
	cancel()
	close(jobs)
	wg.Wait()

	fmt.Println("[main] all workers stopped. clean shutdown.")
}
