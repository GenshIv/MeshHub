package registry

import (
	"testing"
	"time"
)

func TestRegistry_Register(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		Name:       "Users Service",
		Version:    "1.0.0",
		Address:    "localhost:8081",
		InstanceID: "users-001",
		Methods:    []string{"users.get", "users.create"},
	}

	err := reg.Register(info)
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// Verify registration - initial state should be "registered"
	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Registered instance not found")
	}
	if stored.Name != "Users Service" {
		t.Errorf("Name mismatch: %s", stored.Name)
	}
	if stored.State != StateRegistered {
		t.Errorf("Expected registered state, got %s", stored.State)
	}

	// After heartbeat, state should become "healthy"
	err = reg.UpdateHeartbeat("users", "users-001", time.Now())
	if err != nil {
		t.Fatalf("UpdateHeartbeat failed: %v", err)
	}

	stored, ok = reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after heartbeat")
	}
	if stored.State != StateHealthy {
		t.Errorf("Expected healthy state after heartbeat, got %s", stored.State)
	}
}

func TestRegistry_RegisterDuplicate(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		Name:       "Users Service",
		Version:    "1.0.0",
		Address:    "localhost:8081",
		InstanceID: "users-001",
	}

	err := reg.Register(info)
	if err != nil {
		t.Fatalf("First Register failed: %v", err)
	}

	// Re-register same instance with updated version (idempotent)
	info.Version = "1.0.1"
	err = reg.Register(info)
	if err != nil {
		t.Fatalf("Second Register failed: %v", err)
	}

	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after re-registration")
	}
	if stored.Version != "1.0.1" {
		t.Errorf("Version not updated: %s", stored.Version)
	}
	// Re-registration resets state to registered
	if stored.State != StateRegistered {
		t.Errorf("Expected registered state after re-registration, got %s", stored.State)
	}
}

func TestRegistry_RegisterMissingFields(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	// Missing service_id
	info := ServiceInfo{InstanceID: "inst-001"}
	err := reg.Register(info)
	if err == nil {
		t.Error("Expected error for missing service_id")
	}

	// Missing instance_id
	info = ServiceInfo{ServiceID: "users"}
	err = reg.Register(info)
	if err == nil {
		t.Error("Expected error for missing instance_id")
	}
}

func TestRegistry_Heartbeat(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	// Update heartbeat
	err := reg.UpdateHeartbeat("users", "users-001", time.Now())
	if err != nil {
		t.Fatalf("UpdateHeartbeat failed: %v", err)
	}

	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after heartbeat")
	}
	if stored.State != StateHealthy {
		t.Errorf("Expected healthy state after heartbeat, got %s", stored.State)
	}
}

func TestRegistry_HeartbeatUnknownInstance(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	err := reg.UpdateHeartbeat("unknown", "inst-001", time.Now())
	if err == nil {
		t.Error("Expected error for unknown instance heartbeat")
	}
}

func TestRegistry_Deregister(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	err := reg.Deregister("users", "users-001", 0)
	if err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}

	_, ok := reg.GetService("users", "users-001")
	if ok {
		t.Error("Instance should not be found after deregister")
	}
}

func TestRegistry_DeregisterIdempotent(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	err := reg.Deregister("users", "users-001", 0)
	if err != nil {
		t.Fatalf("First Deregister failed: %v", err)
	}

	// Second deregister should not panic
	err = reg.Deregister("users", "users-001", 0)
	if err == nil {
		t.Log("Second deregister returned error (expected for non-existent instance)")
	}
}

func TestRegistry_GetServicesByName(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	// Register multiple instances of the same service
	for i := 1; i <= 3; i++ {
		info := ServiceInfo{
			ServiceID:  "users",
			InstanceID: "users-00" + string(rune(i)),
		}
		reg.Register(info)
	}

	instances := reg.GetServicesByName("users")
	if len(instances) != 3 {
		t.Errorf("Expected 3 instances, got %d", len(instances))
	}
}

func TestRegistry_ListServices(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	reg.Register(ServiceInfo{ServiceID: "users", InstanceID: "users-001"})
	reg.Register(ServiceInfo{ServiceID: "orders", InstanceID: "orders-001"})
	reg.Register(ServiceInfo{ServiceID: "payments", InstanceID: "payments-001"})

	services := reg.ListServices()
	if len(services) != 3 {
		t.Errorf("Expected 3 services, got %d", len(services))
	}
}

func TestRegistry_HeartbeatTimeout(t *testing.T) {
	reg := NewRegistry(2 * time.Second) // Short timeout for testing
	reg.Start()
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	// Wait for heartbeat to expire
	time.Sleep(3 * time.Second)

	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after timeout")
	}
	if stored.State != StateUnhealthy {
		t.Errorf("Expected unhealthy state after timeout, got %s", stored.State)
	}

	// Send heartbeat to recover
	reg.UpdateHeartbeat("users", "users-001", time.Now())
	stored, ok = reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after recovery heartbeat")
	}
	if stored.State != StateHealthy {
		t.Errorf("Expected healthy state after recovery, got %s", stored.State)
	}
}

func TestRegistry_ConcurrentAccess(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	done := make(chan bool)

	// Concurrent registrations
	for i := 1; i <= 5; i++ {
		go func(id int) {
			info := ServiceInfo{
				ServiceID:  "concurrent",
				InstanceID: "inst-00" + string(rune(id)),
			}
			reg.Register(info)
			done <- true
		}(i)
	}

	for i := 1; i <= 5; i++ {
		<-done
	}

	instances := reg.GetServicesByName("concurrent")
	if len(instances) != 5 {
		t.Errorf("Expected 5 instances, got %d", len(instances))
	}
}

// Test that re-registration with unchanged metadata preserves state
func TestRegistry_ReregisterUnchanged(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		Name:       "Users Service",
		Version:    "1.0.0",
		Address:    "localhost:8081",
		InstanceID: "users-001",
	}

	err := reg.Register(info)
	if err != nil {
		t.Fatalf("First Register failed: %v", err)
	}

	// Send heartbeat to make it healthy
	reg.UpdateHeartbeat("users", "users-001", time.Now())

	// Re-register with identical metadata
	err = reg.Register(info)
	if err != nil {
		t.Fatalf("Second Register failed: %v", err)
	}

	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after re-registration")
	}
	// State should reset to registered after re-registration
	if stored.State != StateRegistered {
		t.Errorf("Expected registered state, got %s", stored.State)
	}
}

// Test recovery from unhealthy state after heartbeat
func TestRegistry_RecoveryFromUnhealthy(t *testing.T) {
	reg := NewRegistry(2 * time.Second)
	reg.Start()
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	// Wait for heartbeat to expire and become unhealthy
	time.Sleep(3 * time.Second)

	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after timeout")
	}
	if stored.State != StateUnhealthy {
		t.Errorf("Expected unhealthy state after timeout, got %s", stored.State)
	}

	// Send heartbeat to recover
	err := reg.UpdateHeartbeat("users", "users-001", time.Now())
	if err != nil {
		t.Fatalf("UpdateHeartbeat failed: %v", err)
	}

	stored, ok = reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after recovery heartbeat")
	}
	if stored.State != StateHealthy {
		t.Errorf("Expected healthy state after recovery, got %s", stored.State)
	}
}

// Test that heartbeat after deregister fails
func TestRegistry_HeartbeatAfterDeregister(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	err := reg.Deregister("users", "users-001", 0)
	if err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}

	// Heartbeat should fail for deregistered instance
	err = reg.UpdateHeartbeat("users", "users-001", time.Now())
	if err == nil {
		t.Error("Expected error for heartbeat after deregister")
	}
}

// Test that deregistered instances don't appear in results
func TestRegistry_DeregisteredNotInResults(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info1 := ServiceInfo{ServiceID: "users", InstanceID: "users-001"}
	info2 := ServiceInfo{ServiceID: "users", InstanceID: "users-002"}
	reg.Register(info1)
	reg.Register(info2)

	// Deregister one instance
	err := reg.Deregister("users", "users-001", 0)
	if err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}

	// GetService should not find deregistered instance
	_, ok := reg.GetService("users", "users-001")
	if ok {
		t.Error("Deregistered instance found in GetService")
	}

	// GetServicesByName should not include deregistered instance
	instances := reg.GetServicesByName("users")
	for _, inst := range instances {
		if inst.InstanceID == "users-001" {
			t.Error("Deregistered instance found in GetServicesByName")
		}
	}

	// ListServices should still show the service (has remaining instances)
	services := reg.ListServices()
	found := false
	for _, svc := range services {
		if svc == "users" {
			found = true
			break
		}
	}
	if !found {
		t.Error("Service not found in ListServices after partial deregister")
	}
}

// Test consistency between GetService and GetServicesByName
func TestRegistry_GetServiceConsistency(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		Name:       "Users Service",
		Version:    "1.0.0",
		Address:    "localhost:8081",
		InstanceID: "users-001",
	}
	reg.Register(info)

	// Get via GetService
	svcInfo, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found in GetService")
	}

	// Get via GetServicesByName
	instances := reg.GetServicesByName("users")
	var nameInfo *ServiceInfo
	for _, inst := range instances {
		if inst.InstanceID == "users-001" {
			nameInfo = inst
			break
		}
	}
	if nameInfo == nil {
		t.Fatal("Instance not found in GetServicesByName")
	}

	// Both should return identical data
	if svcInfo.Name != nameInfo.Name {
		t.Errorf("Name mismatch: %s vs %s", svcInfo.Name, nameInfo.Name)
	}
	if svcInfo.Version != nameInfo.Version {
		t.Errorf("Version mismatch: %s vs %s", svcInfo.Version, nameInfo.Version)
	}
	if svcInfo.Address != nameInfo.Address {
		t.Errorf("Address mismatch: %s vs %s", svcInfo.Address, nameInfo.Address)
	}
}

// Test that returned ServiceInfo is a copy (not internal state)
func TestRegistry_ReturnedCopy(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		Name:       "Users Service",
		Version:    "1.0.0",
		Address:    "localhost:8081",
		InstanceID: "users-001",
	}
	reg.Register(info)

	// Get instance and modify the returned copy
	svcInfo, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found")
	}
	svcInfo.Name = "Modified Name"
	svcInfo.Version = "9.9.9"

	// Original should be unchanged
	original, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found after modification")
	}
	if original.Name != "Users Service" {
		t.Errorf("Original name was modified: %s", original.Name)
	}
	if original.Version != "1.0.0" {
		t.Errorf("Original version was modified: %s", original.Version)
	}
}

// Test concurrent heartbeat and deregister
func TestRegistry_ConcurrentHeartbeatAndDeregister(t *testing.T) {
	reg := NewRegistry(30 * time.Second)
	defer reg.Stop()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	done := make(chan bool, 2)

	// Concurrent heartbeat
	go func() {
		for i := 0; i < 10; i++ {
			reg.UpdateHeartbeat("users", "users-001", time.Now())
		}
		done <- true
	}()

	// Concurrent deregister after a short delay
	go func() {
		time.Sleep(1 * time.Millisecond)
		reg.Deregister("users", "users-001", 0)
		done <- true
	}()

	<-done
	<-done

	// Instance should be deregistered
	_, ok := reg.GetService("users", "users-001")
	if ok {
		t.Error("Instance found after concurrent deregister")
	}
}

// Test that Stop correctly halts the heartbeat checker
func TestRegistry_StopHaltsChecker(t *testing.T) {
	reg := NewRegistry(2 * time.Second)
	reg.Start()

	info := ServiceInfo{
		ServiceID:  "users",
		InstanceID: "users-001",
	}
	reg.Register(info)

	// Stop the checker before timeout
	reg.Stop()

	// Wait longer than the timeout
	time.Sleep(3 * time.Second)

	// Instance should still be in registered state (not timed out)
	stored, ok := reg.GetService("users", "users-001")
	if !ok {
		t.Fatal("Instance not found")
	}
	if stored.State != StateRegistered {
		t.Errorf("Expected registered state after stop, got %s", stored.State)
	}
}
