package messaging

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"meshhub/internal/registry"
	"meshhub/internal/router"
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

// testQueueManager creates a QueueManager with a mock generation provider for tests.
func testQueueManager(capacity int) (*QueueManager, *mockGenerationProvider) {
	mock := newMockGenerationProvider()
	return NewQueueManager(capacity, mock), mock
}

// newTestMessaging builds a MessagingImpl wired to a real registry and router
// with default capacity — the standard fixture for behavior tests.
func newTestMessaging() (*MessagingImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	rtr := router.NewRouter(reg)
	msg := NewMessaging(rtr, 100, reg)
	return msg, reg
}

// newEchoResponder starts a loopback HTTP server that answers any push with an
// envelope echoing the request — the test stand-in for an SDK push handler.
// It returns the server URL, usable directly as a registration Address (the
// hub pushes to <address> + PushPath).
func newEchoResponder(t *testing.T) string {
	t.Helper()
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		req, err := ParseEnvelope(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		resp := &MessageEnvelope{
			MessageID:   "resp-" + req.MessageID,
			ParentID:    req.MessageID,
			TraceID:     req.TraceID,
			Source:      req.Destination,
			Destination: req.Source,
			Method:      req.Method,
			Type:        "response",
			Timestamp:   time.Now().Unix(),
			Payload:     req.Payload,
		}
		out, err := resp.MarshalEnvelope()
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts.URL
}
