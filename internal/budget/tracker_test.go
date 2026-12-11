package budget

import (
	"sync"
	"testing"
)

func TestTracker_ReserveWithinBudget(t *testing.T) {
	tracker := NewTracker(1000)

	if !tracker.Reserve(500) {
		t.Error("expected reservation of 500 to succeed within 1000 budget")
	}
	if tracker.CurrentUsage() != 500 {
		t.Errorf("expected current usage 500, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 500 {
		t.Errorf("expected available 500, got %d", tracker.Available())
	}
}

func TestTracker_ReserveExceedsBudget(t *testing.T) {
	tracker := NewTracker(1000)

	if !tracker.Reserve(600) {
		t.Error("expected reservation of 600 to succeed within 1000 budget")
	}
	if tracker.Reserve(500) {
		t.Error("expected reservation of 500 to fail when only 400 available")
	}
	if tracker.CurrentUsage() != 600 {
		t.Errorf("expected current usage 600, got %d", tracker.CurrentUsage())
	}
}

func TestTracker_ReleaseReturnsToBudget(t *testing.T) {
	tracker := NewTracker(1000)

	tracker.Reserve(800)
	if tracker.Available() != 200 {
		t.Errorf("expected available 200 after reserving 800, got %d", tracker.Available())
	}

	tracker.Release(300)
	if tracker.Available() != 500 {
		t.Errorf("expected available 500 after releasing 300, got %d", tracker.Available())
	}
	if tracker.CurrentUsage() != 500 {
		t.Errorf("expected current usage 500 after releasing 300, got %d", tracker.CurrentUsage())
	}
}

func TestTracker_ConcurrentReserveRelease(t *testing.T) {
	tracker := NewTracker(10000)
	const goroutines = 10
	const iterations = 100

	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if tracker.Reserve(100) {
					tracker.Release(100)
				}
			}
		}()
	}
	wg.Wait()

	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected current usage 0 after all releases, got %d", tracker.CurrentUsage())
	}
	if tracker.Available() != 10000 {
		t.Errorf("expected available 10000 after all releases, got %d", tracker.Available())
	}
}

func TestTracker_ConcurrentReserveContention(t *testing.T) {
	tracker := NewTracker(1000)
	const goroutines = 20

	var wg sync.WaitGroup
	successCount := make(chan int, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if tracker.Reserve(100) {
				successCount <- 1
			}
		}()
	}
	wg.Wait()
	close(successCount)

	count := 0
	for range successCount {
		count++
	}
	// At most 10 goroutines can successfully reserve 100 each from a 1000 budget
	if count > 10 {
		t.Errorf("expected at most 10 successful reservations, got %d", count)
	}
	if tracker.CurrentUsage() != int64(count*100) {
		t.Errorf("expected current usage %d, got %d", count*100, tracker.CurrentUsage())
	}
}

func TestTracker_LimitAndExceeded(t *testing.T) {
	tracker := NewTracker(500)

	if tracker.Limit() != 500 {
		t.Errorf("expected limit 500, got %d", tracker.Limit())
	}
	if tracker.Exceeded() {
		t.Error("expected not exceeded initially")
	}

	tracker.Reserve(1000) // Should fail due to budget
	if tracker.CurrentUsage() != 0 {
		t.Errorf("expected current usage 0 after failed reservation, got %d", tracker.CurrentUsage())
	}
}
