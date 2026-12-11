package router

import (
	"fmt"
	"testing"
	"time"

	"meshhub/internal/registry"
)

func newTestRouter() (*RouterImpl, *registry.RegistryImpl) {
	reg := registry.NewRegistry(30 * time.Second)
	r := NewRouter(reg)
	return r, reg
}

func testRouteReq(destination, method string) *RouteRequest {
	return &RouteRequest{
		Destination: destination,
		Method:      method,
		Type:        "request",
	}
}

// Test basic routing to existing service and method
func TestRouter_BasicRouting(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get", "users.create"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	msg := testRouteReq("users", "users.get")
	result, err := r.RouteMessage(msg)
	if err != nil {
		t.Fatalf("RouteMessage failed: %v", err)
	}
	if result.ServiceID != "users" {
		t.Errorf("Expected service users, got %s", result.ServiceID)
	}
	if result.InstanceID != "users-001" {
		t.Errorf("Expected instance users-001, got %s", result.InstanceID)
	}
	if result.Address != "localhost:8081" {
		t.Errorf("Expected address localhost:8081, got %s", result.Address)
	}
}

// Test routing to non-existent service
func TestRouter_ServiceNotFound(t *testing.T) {
	r, _ := newTestRouter()

	msg := testRouteReq("unknown", "unknown.method")
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error for unknown service")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrServiceNotFound {
		t.Errorf("Expected service_not_found error, got %v", err)
	}
}

// Test routing with unregistered method
func TestRouter_MethodNotFound(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	msg := testRouteReq("users", "users.delete")
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error for unknown method")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrMethodNotFound {
		t.Errorf("Expected method_not_found error, got %v", err)
	}
}

// Test routing with empty destination
func TestRouter_EmptyDestination(t *testing.T) {
	r, _ := newTestRouter()

	msg := &RouteRequest{
		Destination: "", Method: "users.get", Type: "request",
	}
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error for empty destination")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrInvalidRouteRequest {
		t.Errorf("Expected invalid_route_request error, got %v", err)
	}
}

// Test routing with empty method
func TestRouter_EmptyMethod(t *testing.T) {
	r, _ := newTestRouter()

	msg := &RouteRequest{
		Destination: "users", Method: "", Type: "request",
	}
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error for empty method")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrInvalidRouteRequest {
		t.Errorf("Expected invalid_route_request error, got %v", err)
	}
}

// Test routing with single healthy instance
func TestRouter_SingleHealthyInstance(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	for i := 0; i < 5; i++ {
		msg := testRouteReq("users", "users.get")
		result, err := r.RouteMessage(msg)
		if err != nil {
			t.Fatalf("RouteMessage failed: %v", err)
		}
		if result.InstanceID != "users-001" {
			t.Errorf("Expected users-001, got %s", result.InstanceID)
		}
	}
}

// Test routing with only registered instances (not healthy yet)
func TestRouter_OnlyRegisteredInstances(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	// No heartbeat - still in registered state

	msg := testRouteReq("users", "users.get")
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error when only registered instances exist")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrNoHealthyInstances {
		t.Errorf("Expected no_healthy_instances error, got %v", err)
	}
}

// Test routing with only unhealthy instances
func TestRouter_OnlyUnhealthyInstances(t *testing.T) {
	// Make unhealthy by waiting for timeout (use short timeout registry)
	reg2 := registry.NewRegistry(1 * time.Second)
	reg2.Start()
	defer reg2.Stop()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg2.Register(info)
	reg2.UpdateHeartbeat("users", "users-001", time.Now())
	time.Sleep(2 * time.Second) // Wait for timeout

	r2 := NewRouter(reg2)
	msg := testRouteReq("users", "users.get")
	_, err := r2.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error when only unhealthy instances exist")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrNoHealthyInstances {
		t.Errorf("Expected no_healthy_instances error, got %v", err)
	}
}

// Test routing with mixed instance states
func TestRouter_MixedStates(t *testing.T) {
	r, reg := newTestRouter()

	// Register 3 instances: 1 registered, 1 healthy, 1 unhealthy
	for i := 1; i <= 3; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
	}

	// Make instance 2 healthy
	reg.UpdateHeartbeat("users", "users-002", time.Now())

	msg := testRouteReq("users", "users.get")
	result, err := r.RouteMessage(msg)
	if err != nil {
		t.Fatalf("RouteMessage failed: %v", err)
	}
	// Should route to healthy instance (users-002)
	if result.InstanceID != "users-002" {
		t.Errorf("Expected users-002, got %s", result.InstanceID)
	}
}

// Test Round Robin distribution across multiple instances
func TestRouter_RoundRobin(t *testing.T) {
	r, reg := newTestRouter()

	// Register 3 healthy instances
	for i := 1; i <= 3; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", fmt.Sprintf("users-00%d", i), time.Now())
	}

	// Route 9 messages and verify distribution
	counts := make(map[string]int)
	for i := 0; i < 9; i++ {
		msg := testRouteReq("users", "users.get")
		result, err := r.RouteMessage(msg)
		if err != nil {
			t.Fatalf("RouteMessage failed: %v", err)
		}
		counts[result.InstanceID]++
	}

	// Each instance should have been selected 3 times
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("users-00%d", i)
		if counts[id] != 3 {
			t.Errorf("Expected 3 routes to %s, got %d", id, counts[id])
		}
	}
}

// Test Round Robin with instance removal
func TestRouter_RoundRobinInstanceRemoval(t *testing.T) {
	r, reg := newTestRouter()

	// Register 3 healthy instances
	for i := 1; i <= 3; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", fmt.Sprintf("users-00%d", i), time.Now())
	}

	// Deregister one instance
	reg.Deregister("users", "users-002", 0)

	// Route messages - should only go to remaining instances
	for i := 0; i < 6; i++ {
		msg := testRouteReq("users", "users.get")
		result, err := r.RouteMessage(msg)
		if err != nil {
			t.Fatalf("RouteMessage failed: %v", err)
		}
		if result.InstanceID == "users-002" {
			t.Errorf("Routed to deregistered instance users-002")
		}
	}
}

// Test Round Robin with new instance addition
func TestRouter_RoundRobinInstanceAddition(t *testing.T) {
	r, reg := newTestRouter()

	// Register 2 healthy instances initially
	for i := 1; i <= 2; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", fmt.Sprintf("users-00%d", i), time.Now())
	}

	// Route some messages
	for i := 0; i < 4; i++ {
		r.RouteMessage(testRouteReq("users", "users.get"))
	}

	// Add a third instance
	info3 := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-003",
		Address:    "localhost:8181",
		Methods:    []string{"users.get"},
	}
	reg.Register(info3)
	reg.UpdateHeartbeat("users", "users-003", time.Now())

	// Route more messages - all 3 instances should be used eventually
	counts := make(map[string]int)
	for i := 0; i < 9; i++ {
		msg := testRouteReq("users", "users.get")
		result, err := r.RouteMessage(msg)
		if err != nil {
			t.Fatalf("RouteMessage failed: %v", err)
		}
		counts[result.InstanceID]++
	}

	// All 3 instances should have received some traffic
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("users-00%d", i)
		if counts[id] == 0 {
			t.Errorf("Instance %s never selected", id)
		}
	}
}

// Test event message routing (should fail - not supported in Stage 3)
func TestRouter_EventNotSupported(t *testing.T) {
	r, _ := newTestRouter()

	msg := &RouteRequest{
		Destination: "users", Method: "", Type: "event",
	}
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error for event message")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrUnsupportedMessageType {
		t.Errorf("Expected unsupported_message_type error, got %v", err)
	}
}

// Test response message routing
func TestRouter_ResponseRouting(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	msg := &RouteRequest{
		Destination: "client", Method: "users.get", Type: "response",
	}

	// Client is not a registered service, so this should fail with service_not_found
	_, err := r.RouteMessage(msg)
	if err == nil {
		t.Fatal("Expected error for response to unregistered client")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrServiceNotFound {
		t.Errorf("Expected service_not_found error, got %v", err)
	}
}

// Test CanRoute method
func TestRouter_CanRoute(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	msg := testRouteReq("users", "users.get")
	if !r.CanRoute(msg) {
		t.Error("Expected CanRoute to return true")
	}

	// Unknown service
	msg2 := testRouteReq("unknown", "unknown.method")
	if r.CanRoute(msg2) {
		t.Error("Expected CanRoute to return false for unknown service")
	}

	// Unknown method
	msg3 := testRouteReq("users", "users.delete")
	if r.CanRoute(msg3) {
		t.Error("Expected CanRoute to return false for unknown method")
	}
}

// Test concurrent routing
func TestRouter_ConcurrentRouting(t *testing.T) {
	r, reg := newTestRouter()

	for i := 1; i <= 3; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", fmt.Sprintf("users-00%d", i), time.Now())
	}

	done := make(chan bool, 30)
	for i := 0; i < 30; i++ {
		go func() {
			msg := testRouteReq("users", "users.get")
			result, err := r.RouteMessage(msg)
			if err != nil {
				t.Errorf("RouteMessage failed: %v", err)
			} else if result == nil {
				t.Error("RouteMessage returned nil result")
			}
			done <- true
		}()
	}

	for i := 0; i < 30; i++ {
		<-done
	}
}

// Test that Router doesn't modify Registry state
func TestRouter_DoesNotModifyRegistry(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	// Get instance before routing
	before, _ := reg.GetService("users", "users-001")

	// Route a message
	r.RouteMessage(testRouteReq("users", "users.get"))

	// Get instance after routing
	after, _ := reg.GetService("users", "users-001")

	// State should be unchanged
	if before.State != after.State {
		t.Errorf("Routing changed instance state from %s to %s", before.State, after.State)
	}
}

// Test that Router doesn't modify MessageEnvelope
func TestRouter_DoesNotModifyMessage(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	msg := testRouteReq("users", "users.get")
	originalDest := msg.Destination
	originalMethod := msg.Method

	r.RouteMessage(msg)

	if msg.Destination != originalDest {
		t.Errorf("Routing changed destination from %s to %s", originalDest, msg.Destination)
	}
	if msg.Method != originalMethod {
		t.Errorf("Routing changed method from %s to %s", originalMethod, msg.Method)
	}
}

// Test concurrent routing with dynamic registry changes
func TestRouter_ConcurrentDynamicRegistry(t *testing.T) {
	r, reg := newTestRouter()

	// Register initial instances
	for i := 1; i <= 3; i++ {
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: fmt.Sprintf("users-00%d", i),
			Address:    fmt.Sprintf("localhost:%d081", 8+i),
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", fmt.Sprintf("users-00%d", i), time.Now())
	}

	done := make(chan bool, 50)
	errors := make(chan error, 50)

	// Concurrent routers
	for i := 0; i < 20; i++ {
		go func() {
			msg := testRouteReq("users", "users.get")
			_, err := r.RouteMessage(msg)
			if err != nil {
				errors <- err
			}
			done <- true
		}()
	}

	// Concurrent registry changes
	go func() {
		time.Sleep(1 * time.Millisecond)
		reg.Deregister("users", "users-002", 0)
		done <- true
	}()

	go func() {
		time.Sleep(2 * time.Millisecond)
		info := registry.ServiceInfo{
			ServiceID:  "users",
			InstanceID: "users-004",
			Address:    "localhost:8481",
			Methods:    []string{"users.get"},
		}
		reg.Register(info)
		reg.UpdateHeartbeat("users", "users-004", time.Now())
		done <- true
	}()

	// Wait for all operations
	for i := 0; i < 22; i++ {
		select {
		case <-done:
			// OK
		case err := <-errors:
			t.Errorf("Routing error during concurrent test: %v", err)
		}
	}

	// Drain any remaining errors
	close(errors)
	for err := range errors {
		t.Errorf("Routing error: %v", err)
	}
}

// Test removal of last instance
func TestRouter_LastInstanceRemoval(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	// Route successfully
	_, err := r.RouteMessage(testRouteReq("users", "users.get"))
	if err != nil {
		t.Fatalf("Expected successful routing before removal: %v", err)
	}

	// Remove last instance
	reg.Deregister("users", "users-001", 0)

	// Routing should fail with service_not_found
	_, err = r.RouteMessage(testRouteReq("users", "users.get"))
	if err == nil {
		t.Fatal("Expected error after removing last instance")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrServiceNotFound {
		t.Errorf("Expected service_not_found error, got %v", err)
	}
}

// Test re-adding previously removed instance
func TestRouter_ReAddRemovedInstance(t *testing.T) {
	r, reg := newTestRouter()

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	// Remove instance
	reg.Deregister("users", "users-001", 0)

	// Re-add same instance
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	// Should route successfully again
	result, err := r.RouteMessage(testRouteReq("users", "users.get"))
	if err != nil {
		t.Fatalf("Expected successful routing after re-add: %v", err)
	}
	if result.InstanceID != "users-001" {
		t.Errorf("Expected users-001, got %s", result.InstanceID)
	}
}

// Test state transition during routing (healthy -> unhealthy)
func TestRouter_StateTransitionDuringRouting(t *testing.T) {
	reg := registry.NewRegistry(30 * time.Second)
	r := NewRouter(reg)

	info := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg.Register(info)
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	// Start routing in background
	done := make(chan bool)
	go func() {
		for i := 0; i < 100; i++ {
			r.RouteMessage(testRouteReq("users", "users.get"))
		}
		done <- true
	}()

	// Make instance unhealthy during routing
	time.Sleep(1 * time.Millisecond)
	// Simulate timeout by directly modifying (not possible through public API)
	// Instead, use a short-timeout registry for this test

	<-done

	// After routing completes, check that routing fails when unhealthy
	reg2 := registry.NewRegistry(1 * time.Second)
	reg2.Start()
	defer reg2.Stop()

	info2 := registry.ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
		Address:    "localhost:8081",
		Methods:    []string{"users.get"},
	}
	reg2.Register(info2)
	reg2.UpdateHeartbeat("users", "users-001", time.Now())

	r2 := NewRouter(reg2)
	time.Sleep(2 * time.Second) // Wait for timeout

	_, err := r2.RouteMessage(testRouteReq("users", "users.get"))
	if err == nil {
		t.Fatal("Expected error after instance becomes unhealthy")
	}
	re, ok := err.(*RoutingError)
	if !ok || re.Code != ErrNoHealthyInstances {
		t.Errorf("Expected no_healthy_instances error, got %v", err)
	}
}
