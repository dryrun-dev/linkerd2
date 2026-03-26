package servicemirror

import (
	"testing"
	"time"
)

// TestGatewayAliveRace verifies that the gatewayAlive field is safe for
// concurrent access. Before the atomic.Bool fix, this test would fail
// with `go test -race` due to unsynchronized read/write from separate
// goroutines (repair ticker writes, processEvents reads).
func TestGatewayAliveRace(t *testing.T) {
	liveness := make(chan bool, 100)
	stopper := make(chan struct{})

	watcher := &RemoteClusterServiceWatcher{
		liveness: liveness,
		stopper:  stopper,
	}
	watcher.gatewayAlive.Store(true)

	// Goroutine 1: reads gatewayAlive (simulates processEvents/repairEndpoints)
	go func() {
		for {
			select {
			case <-stopper:
				return
			default:
				_ = watcher.gatewayAlive.Load()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Goroutine 2: writes gatewayAlive (simulates repair ticker liveness handler)
	go func() {
		for {
			select {
			case alive := <-liveness:
				watcher.gatewayAlive.Store(alive)
			case <-stopper:
				return
			}
		}
	}()

	// Trigger: rapid liveness flapping
	for i := 0; i < 200; i++ {
		liveness <- (i%2 == 0)
	}

	time.Sleep(50 * time.Millisecond)
	close(stopper)
}
