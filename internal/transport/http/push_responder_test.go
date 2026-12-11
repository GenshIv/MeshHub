package http

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"meshhub/internal/messaging"
)

// pushTestResponder is a loopback HTTP server standing in for the SDK push
// handler: it records every envelope the hub pushes to it and answers with a
// response envelope echoing the request. Register instances with its URL as
// the address to make them live request destinations in transport tests.
type pushTestResponder struct {
	url string

	mu  sync.Mutex
	got []*messaging.MessageEnvelope
}

func newPushTestResponder(t *testing.T) *pushTestResponder {
	t.Helper()
	p := &pushTestResponder{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		req, err := messaging.ParseEnvelope(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		p.got = append(p.got, req)
		p.mu.Unlock()

		resp := &messaging.MessageEnvelope{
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
	p.url = ts.URL
	return p
}

// received returns a snapshot of the envelopes pushed to the responder.
func (p *pushTestResponder) received() []*messaging.MessageEnvelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*messaging.MessageEnvelope, len(p.got))
	copy(out, p.got)
	return out
}

// count returns the number of envelopes received so far.
func (p *pushTestResponder) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.got)
}

// findByMessageID returns the first received envelope with the given
// message_id and whether it was found.
func (p *pushTestResponder) findByMessageID(messageID string) (*messaging.MessageEnvelope, bool) {
	for _, env := range p.received() {
		if env.MessageID == messageID {
			return env, true
		}
	}
	return nil, false
}

// registerInstanceAt registers an instance with a push address via HTTP.
func (ts *authTestServer) registerInstanceAt(t *testing.T, serviceID, instanceID, apiKey, address string, methods []string) int {
	t.Helper()
	methodsJSON := `["` + strings.Join(methods, `","`) + `"]`
	body := fmt.Sprintf(`{"service_id":"%s","instance_id":"%s","name":"test-svc","address":%q,"methods":%s}`, serviceID, instanceID, address, methodsJSON)
	return ts.postRegister(t, body, apiKey)
}

// postRegister sends a raw registration body and returns the status code.
func (ts *authTestServer) postRegister(t *testing.T, body, apiKey string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.url+"/v1/services/register", strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("failed to register: %v", err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}
