package messaging

import (
	"fmt"
	"sync"
	"time"
)

// mockGenerationProvider is a test double for GenerationProvider.
type mockGenerationProvider struct {
	mu          sync.RWMutex
	generations map[string]uint64
}

func newMockGenerationProvider() *mockGenerationProvider {
	return &mockGenerationProvider{
		generations: make(map[string]uint64),
	}
}

func (m *mockGenerationProvider) GetGeneration(serviceID, instanceID string) uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	key := serviceID + ":" + instanceID
	return m.generations[key]
}

func (m *mockGenerationProvider) SetGeneration(serviceID, instanceID string, gen uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := serviceID + ":" + instanceID
	if gen == 0 {
		delete(m.generations, key)
	} else {
		m.generations[key] = gen
	}
}

// ValidateAndAcquire atomically validates the registration identity and executes
// the queue acquisition function under the mock lock.
func (m *mockGenerationProvider) ValidateAndAcquire(serviceID, instanceID string, generation uint64, fn func() (interface{}, error)) (interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	key := serviceID + ":" + instanceID
	currentGen := m.generations[key]
	if currentGen != generation {
		return nil, fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	return fn()
}

// ValidateAndEnqueue atomically validates the registration identity and executes
// the enqueue function under the mock lock.
func (m *mockGenerationProvider) ValidateAndEnqueue(serviceID, instanceID string, generation uint64, fn func() error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	key := serviceID + ":" + instanceID
	currentGen := m.generations[key]
	if currentGen != generation {
		return fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	return fn()
}

// ValidatePoll atomically validates the registration identity for polling.
func (m *mockGenerationProvider) ValidatePoll(serviceID, instanceID string, generation uint64) (interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	key := serviceID + ":" + instanceID
	currentGen := m.generations[key]
	if currentGen != generation {
		return nil, fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	return true, nil
}

// Heartbeat atomically validates the registration identity and updates the heartbeat.
func (m *mockGenerationProvider) Heartbeat(serviceID, instanceID string, generation uint64, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := serviceID + ":" + instanceID
	currentGen := m.generations[key]
	if currentGen != generation {
		return fmt.Errorf("stale heartbeat: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	return nil
}

// ValidateAndDeliverResponse atomically validates the registration identity and
// executes the response delivery function under the mock lock.
func (m *mockGenerationProvider) ValidateAndDeliverResponse(serviceID, instanceID string, generation uint64, fn func() bool) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	key := serviceID + ":" + instanceID
	currentGen := m.generations[key]
	if currentGen != generation {
		return false
	}

	return fn()
}

// testQueueManager creates a QueueManager with a mock generation provider for tests.
func testQueueManager(capacity int) (*QueueManager, *mockGenerationProvider) {
	mock := newMockGenerationProvider()
	return NewQueueManager(capacity, mock), mock
}
