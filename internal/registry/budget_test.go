package registry

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRegistry_MaxServicesLimit(t *testing.T) {
	reg := NewRegistry(30*time.Second, WithMaxServices(3))
	defer reg.Stop()

	// Register 3 services — should succeed
	for i := 1; i <= 3; i++ {
		err := reg.Register(ServiceInfo{
			ServiceID:  fmt.Sprintf("svc-%d", i),
			InstanceID: "inst-1",
			Address:    "localhost:8080",
		})
		if err != nil {
			t.Errorf("registration %d should succeed within limit: %v", i, err)
		}
	}

	// Register 4th service — should fail
	err := reg.Register(ServiceInfo{
		ServiceID:  "svc-4",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err == nil {
		t.Error("expected registration to fail when max services limit reached")
	}
}

func TestRegistry_MaxInstancesPerServiceLimit(t *testing.T) {
	reg := NewRegistry(30*time.Second, WithMaxInstancesPerService(2))
	defer reg.Stop()

	// Register 2 instances of same service — should succeed
	for i := 1; i <= 2; i++ {
		err := reg.Register(ServiceInfo{
			ServiceID:  "svc-a",
			InstanceID: fmt.Sprintf("inst-%d", i),
			Address:    "localhost:8080",
		})
		if err != nil {
			t.Errorf("instance registration %d should succeed within limit: %v", i, err)
		}
	}

	// Register 3rd instance of same service — should fail
	err := reg.Register(ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-3",
		Address:    "localhost:8080",
	})
	if err == nil {
		t.Error("expected registration to fail when max instances per service limit reached")
	}

	// Different service should still be allowed
	err = reg.Register(ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err != nil {
		t.Errorf("different service should be allowed: %v", err)
	}
}

func TestRegistry_MaxTotalInstancesLimit(t *testing.T) {
	reg := NewRegistry(30*time.Second, WithMaxTotalInstances(3))
	defer reg.Stop()

	// Register 3 instances across services — should succeed
	for i := 1; i <= 3; i++ {
		err := reg.Register(ServiceInfo{
			ServiceID:  fmt.Sprintf("svc-%d", i),
			InstanceID: "inst-1",
			Address:    "localhost:8080",
		})
		if err != nil {
			t.Errorf("registration %d should succeed within limit: %v", i, err)
		}
	}

	// Register 4th instance — should fail
	err := reg.Register(ServiceInfo{
		ServiceID:  "svc-4",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err == nil {
		t.Error("expected registration to fail when max total instances limit reached")
	}
}

func TestRegistry_ReRegistrationDoesNotCountTowardsLimit(t *testing.T) {
	reg := NewRegistry(30*time.Second, WithMaxServices(1))
	defer reg.Stop()

	// Register service
	err := reg.Register(ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err != nil {
		t.Errorf("initial registration should succeed: %v", err)
	}

	// Re-register same service — should not count as new service
	err = reg.Register(ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8081",
	})
	if err != nil {
		t.Errorf("re-registration should not exceed limit: %v", err)
	}
}

func TestRegistry_DeregistrationFreesSlot(t *testing.T) {
	reg := NewRegistry(30*time.Second, WithMaxServices(2))
	defer reg.Stop()

	// Register 2 services
	err := reg.Register(ServiceInfo{
		ServiceID:  "svc-a",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err != nil {
		t.Errorf("registration should succeed: %v", err)
	}

	err = reg.Register(ServiceInfo{
		ServiceID:  "svc-b",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err != nil {
		t.Errorf("registration should succeed: %v", err)
	}

	// Deregister one
	err = reg.Deregister("svc-a", "inst-1", 0)
	if err != nil {
		t.Errorf("deregistration should succeed: %v", err)
	}

	// Register new service — should now succeed
	err = reg.Register(ServiceInfo{
		ServiceID:  "svc-c",
		InstanceID: "inst-1",
		Address:    "localhost:8080",
	})
	if err != nil {
		t.Errorf("registration after deregistration should succeed: %v", err)
	}
}

func TestRegistry_ConcurrentRegistrationRace(t *testing.T) {
	reg := NewRegistry(30*time.Second, WithMaxServices(10))
	defer reg.Stop()

	const goroutines = 20
	var wg sync.WaitGroup
	successCount := make(chan int, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			err := reg.Register(ServiceInfo{
				ServiceID:  fmt.Sprintf("svc-%d", id),
				InstanceID: "inst-1",
				Address:    "localhost:8080",
			})
			if err == nil {
				successCount <- 1
			}
		}(i)
	}

	wg.Wait()
	close(successCount)

	count := 0
	for range successCount {
		count++
	}

	if count > 10 {
		t.Errorf("expected at most 10 successful registrations, got %d", count)
	}
}

func TestRegistry_NoLimitsWhenZero(t *testing.T) {
	reg := NewRegistry(30 * time.Second) // No limits specified (all zero = unlimited)
	defer reg.Stop()

	// Register many services — should all succeed
	for i := 1; i <= 100; i++ {
		err := reg.Register(ServiceInfo{
			ServiceID:  fmt.Sprintf("svc-%d", i),
			InstanceID: "inst-1",
			Address:    "localhost:8080",
		})
		if err != nil {
			t.Errorf("registration should succeed with unlimited budget: %v", err)
		}
	}
}
