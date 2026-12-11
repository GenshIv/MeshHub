package messaging

import (
	"context"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
)

// TestPollBound_OldGenerationCannotReadNewQueue verifies that a poll bound to an old
// generation cannot read messages from a new registration's queue.
func TestPollBound_OldGenerationCannotReadNewQueue(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Ensure queue exists and capture generation for A1
	generation, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue and get generation: %v", err)
	}

	// Start a poll bound to A1's generation (will block)
	pollDone := make(chan *MessageEnvelope, 1)
	go func() {
		msg, err := msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", generation, 2*time.Second)
		if err == nil && msg != nil {
			pollDone <- msg
		}
		close(pollDone)
	}()

	// Give poll time to start and block
	time.Sleep(50 * time.Millisecond)

	// Deregister A1
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	// Register A2 with same ID (new generation)
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Enqueue a message into A2's queue (generation 2)
	msgA2 := &MessageEnvelope{MessageID: "msg-a2"}
	err = msg.EnqueueDirect("svc", "inst-1", 2, msgA2)
	if err != nil {
		t.Fatalf("Failed to enqueue for A2: %v", err)
	}

	// Wait for A1's poll to timeout (should not receive A2's message)
	select {
	case m := <-pollDone:
		if m != nil && m.MessageID == "msg-a2" {
			t.Error("Old poll received message from new registration - generation isolation violated")
		}
		// If m is nil, poll timed out correctly
	case <-time.After(3 * time.Second):
		t.Error("Poll did not complete within timeout")
	}

	// Verify a new poll for A2 can receive the message
	newGen := msg.GetGeneration("svc", "inst-1")
	if newGen == generation {
		t.Error("Expected different generation for A2")
	}

	msgA2Received, err := msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", newGen, 500*time.Millisecond)
	if err != nil || msgA2Received == nil || msgA2Received.MessageID != "msg-a2" {
		t.Errorf("New poll for A2 failed to receive message: err=%v, msg=%v", err, msgA2Received)
	}
}

// TestPoll_DeregistrationWakesOldPoll verifies that deregistration wakes a blocked
// poll bound to the old generation.
func TestPoll_DeregistrationWakesOldPoll(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance A1
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	// Ensure queue exists and capture generation for A1
	generation, err := msg.EnsureQueueAndGetGeneration("svc", "inst-1")
	if err != nil {
		t.Fatalf("Failed to ensure queue and get generation: %v", err)
	}

	// Start a poll bound to A1's generation with long timeout
	startTime := time.Now()
	pollDone := make(chan struct{}, 1)
	go func() {
		msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", generation, 10*time.Second)
		close(pollDone)
	}()

	// Give poll time to start and block
	time.Sleep(50 * time.Millisecond)

	// Deregister A1 - should wake the poll
	reg.Deregister("svc", "inst-1", 0)
	msg.HandleInstanceDeregistered("svc", "inst-1", 0)

	// Poll should terminate promptly (not wait for full timeout)
	select {
	case <-pollDone:
		elapsed := time.Since(startTime)
		if elapsed > 2*time.Second {
			t.Errorf("Poll took too long to terminate after deregistration: %v", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Error("Poll did not terminate after deregistration")
	}
}

// TestConcurrentPollAndDeregister verifies that concurrent poll and deregistration
// operations don't cause data races or incorrect behavior.
func TestConcurrentPollAndDeregister(t *testing.T) {
	msg, reg := newTestMessaging()

	// Register instance
	reg.Register(registry.ServiceInfo{
		ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
	})

	var wg sync.WaitGroup

	// Multiple goroutines polling
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			generation := msg.GetGeneration("svc", "inst-1")
			if generation > 0 {
				msg.PollDirectWithGeneration(context.Background(), "svc", "inst-1", generation, 100*time.Millisecond)
			}
		}()
	}

	// Multiple goroutines deregistering/re-registering
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reg.Deregister("svc", "inst-1", 0)
			msg.HandleInstanceDeregistered("svc", "inst-1", 0)
			reg.Register(registry.ServiceInfo{
				ServiceID: "svc", InstanceID: "inst-1", Address: "localhost:8081", Methods: []string{},
			})
		}()
	}

	wg.Wait()

	// Final state should be consistent - no panics, no data races
	// (verified by -race flag)
}
