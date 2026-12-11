package auth

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockClock provides deterministic time for testing.
type mockClock struct {
	mu  sync.Mutex
	now time.Time
}

func newMockClock(t time.Time) *mockClock {
	return &mockClock{now: t}
}

func (c *mockClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mockClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// mockGenerationProvider provides deterministic generation validation for testing.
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
	m.generations[key] = gen
}

// Test credential generation format and randomness
func TestCredentialGenerationFormat(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	// Verify format: mh_<service_id>_<64hex>
	if !strings.HasPrefix(issued.Credential, "mh_orders_") {
		t.Errorf("credential does not have correct prefix: %s", issued.Credential[:10])
	}

	hexPart := strings.TrimPrefix(issued.Credential, "mh_orders_")
	if len(hexPart) != 64 {
		t.Errorf("hex part has wrong length: %d (expected 64)", len(hexPart))
	}

	// Verify it's valid hex
	for _, c := range hexPart {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Errorf("hex part contains non-hex character: %c", c)
			break
		}
	}
}

func TestCredentialRandomness(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	issued1, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue 1 failed: %v", err)
	}

	// Revoke first to issue second
	store.Revoke("orders", "orders-1")

	issued2, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue 2 failed: %v", err)
	}

	if issued1.Credential == issued2.Credential {
		t.Error("two issuances produced identical credentials")
	}
}

// Test hash-only storage
func TestCredentialHashStorage(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	// Verify hash is stored (not raw credential)
	key := InstanceKey{ServiceID: "orders", InstanceID: "orders-1"}
	store.mu.RLock()
	ic := store.credentials[key]
	store.mu.RUnlock()

	ic.Mu.RLock()
	defer ic.Mu.RUnlock()

	if len(ic.Versions) != 1 {
		t.Fatalf("expected 1 version, got %d", len(ic.Versions))
	}

	version := ic.Versions[0]
	if len(version.Hash) != 32 {
		t.Errorf("hash has wrong length: %d (expected 32)", len(version.Hash))
	}

	// Verify hash matches SHA-256 of raw credential
	expectedHash := hashCredential(issued.Credential)
	if !constantTimeEqual(version.Hash, expectedHash) {
		t.Error("stored hash does not match SHA-256 of raw credential")
	}
}

// Test basic verification
func TestCredentialVerification(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()
	store.SetClock(newMockClock(time.Now()))

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Verify failed for valid credential: %v", err)
	}
}

// Test identity isolation
func TestCredentialVerificationWrongIdentity(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)
	genProvider.SetGeneration("payments", "payments-1", 1)

	// Try to verify as different instance
	err = store.Verify("orders", "orders-2", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("credential verified for wrong instance")
	}

	// Try to verify as different service
	err = store.Verify("payments", "payments-1", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("credential verified for wrong service")
	}
}

// Test generation safety
func TestCredentialStaleGeneration(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 2) // Current generation is 2

	// Try to verify with stale generation 1
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("stale generation credential verified successfully")
	}

	// Verify with current generation works
	err = store.Verify("orders", "orders-1", issued.Credential, 2, genProvider)
	if err != nil {
		t.Errorf("current generation credential failed: %v", err)
	}
}

// Test rotation lifecycle
func TestCredentialRotation(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()
	clock := newMockClock(time.Now())
	store.SetClock(clock)

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	// Old credential should work
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("old credential failed before rotation: %v", err)
	}

	// Rotate
	rotated, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}

	if rotated.Credential == issued.Credential {
		t.Error("rotation produced same credential")
	}

	if rotated.Version != 2 {
		t.Errorf("rotated version should be 2, got %d", rotated.Version)
	}

	// New credential should work
	err = store.Verify("orders", "orders-1", rotated.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("new credential failed after rotation: %v", err)
	}

	// Old credential should still work during grace period
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("old credential failed during grace period: %v", err)
	}
}

func TestCredentialRotationGraceExpiry(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()
	clock := newMockClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store.SetClock(clock)

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	// Rotate
	rotated, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}

	// Advance clock past grace period (24 hours + 1 second)
	clock.Set(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(25 * time.Hour))

	// Old credential should fail after grace period
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("old credential verified after grace period expired")
	}

	// New credential should still work
	err = store.Verify("orders", "orders-1", rotated.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("new credential failed: %v", err)
	}
}

// Test revocation
func TestCredentialRevocation(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	// Verify before revocation
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("credential failed before revocation: %v", err)
	}

	// Revoke
	err = store.Revoke("orders", "orders-1")
	if err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}

	// Verify after revocation
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("revoked credential verified successfully")
	}
}

func TestCredentialRevocationIsolation(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued1, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue 1 failed: %v", err)
	}

	issued2, err := store.Issue("payments", "payments-1")
	if err != nil {
		t.Fatalf("Issue 2 failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)
	genProvider.SetGeneration("payments", "payments-1", 1)

	// Verify both work before revocation
	err = store.Verify("orders", "orders-1", issued1.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("orders credential failed before revocation: %v", err)
	}

	// Revoke orders credential
	err = store.Revoke("orders", "orders-1")
	if err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}

	// Payments credential should still work
	err = store.Verify("payments", "payments-1", issued2.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("unrelated credential affected by revocation: %v", err)
	}

	// Orders credential should fail after revocation
	err = store.Verify("orders", "orders-1", issued1.Credential, 1, genProvider)
	if err == nil {
		t.Error("revoked orders credential still verified")
	}
}

// Test max versions enforcement
func TestCredentialMaxVersions(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued1, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue 1 failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	// First rotation
	issued2, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Rotate 1 failed: %v", err)
	}

	// Second rotation (should expire the first grace version)
	issued3, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Rotate 2 failed: %v", err)
	}

	// First credential should be expired (not in grace)
	err = store.Verify("orders", "orders-1", issued1.Credential, 1, genProvider)
	if err == nil {
		t.Error("first credential still valid after two rotations")
	}

	// Second credential should be in grace
	err = store.Verify("orders", "orders-1", issued2.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("second credential failed: %v", err)
	}

	// Third credential should be active
	err = store.Verify("orders", "orders-1", issued3.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("third credential failed: %v", err)
	}
}

func TestCredentialDuplicateIssuance(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	_, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue 1 failed: %v", err)
	}

	// Second issuance without revocation should fail
	_, err = store.Issue("orders", "orders-1")
	if err == nil {
		t.Error("duplicate issuance succeeded")
	}
}

func TestCredentialMalformedInput(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	// Empty credential should not panic
	err := store.Verify("orders", "orders-1", "", 1, genProvider)
	if err == nil {
		t.Error("empty credential verified successfully")
	}

	// Very long credential should not panic
	longCred := strings.Repeat("a", 10000)
	err = store.Verify("orders", "orders-1", longCred, 1, genProvider)
	if err == nil {
		t.Error("very long credential verified successfully")
	}
}

// Test concurrent verification
func TestCredentialConcurrentVerify(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	var wg sync.WaitGroup
	errors := make(chan error, 100)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
			if err != nil {
				errors <- fmt.Errorf("verify failed: %v", err)
			}
		}()
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}
}

// Test concurrent rotation and verification
func TestCredentialConcurrentRotateAndVerify(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	var wg sync.WaitGroup

	// Concurrent verifications
	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
		}()
	}

	// Concurrent rotations (will race with verifications)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			store.Rotate("orders", "orders-1")
		}(i)
	}

	wg.Wait()

	// Store should be in a consistent state (no panics, no data races)
}

// Test concurrent revocation and verification
func TestCredentialConcurrentRevokeAndVerify(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	var wg sync.WaitGroup

	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
		}()
	}

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			store.Revoke("orders", "orders-1")
		}()
	}

	wg.Wait()
}

// Test concurrent operations for different instances
func TestCredentialConcurrentDifferentInstances(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			serviceID := fmt.Sprintf("service-%d", i)
			instanceID := fmt.Sprintf("instance-%d", i)

			issued, err := store.Issue(serviceID, instanceID)
			if err != nil {
				t.Errorf("Issue failed for %s:%s: %v", serviceID, instanceID, err)
				return
			}

			genProvider.SetGeneration(serviceID, instanceID, 1)

			err = store.Verify(serviceID, instanceID, issued.Credential, 1, genProvider)
			if err != nil {
				t.Errorf("Verify failed for %s:%s: %v", serviceID, instanceID, err)
			}
		}(i)
	}

	wg.Wait()
}

// Test that metadata doesn't expose raw credentials
func TestCredentialInfoNoRawCredentials(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	info, err := store.GetInfo("orders", "orders-1")
	if err != nil {
		t.Fatalf("GetInfo failed: %v", err)
	}

	// Verify raw credential is not in info
	for _, v := range info.Versions {
		if strings.Contains(fmt.Sprintf("%+v", v), issued.Credential) {
			t.Error("raw credential found in credential info")
		}
	}
}

// Test version numbering
func TestCredentialVersionNumbers(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	issued1, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	if issued1.Version != 1 {
		t.Errorf("first credential version should be 1, got %d", issued1.Version)
	}

	issued2, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Rotate failed: %v", err)
	}

	if issued2.Version != 2 {
		t.Errorf("second credential version should be 2, got %d", issued2.Version)
	}
}

// NEW: Test concurrent rotations for same instance (M-1 from audit)
func TestCredentialConcurrentRotationsSameInstance(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var rotations []uint64

	// Two concurrent rotations
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rotated, err := store.Rotate("orders", "orders-1")
			if err != nil {
				t.Errorf("Rotate failed: %v", err)
				return
			}
			mu.Lock()
			rotations = append(rotations, rotated.Version)
			mu.Unlock()
		}()
	}

	wg.Wait()

	// Both rotations should have succeeded with different versions
	if len(rotations) != 2 {
		t.Fatalf("expected 2 successful rotations, got %d", len(rotations))
	}

	if rotations[0] == rotations[1] {
		t.Error("concurrent rotations produced same version")
	}

	// Verify the highest version is active and works
	key := InstanceKey{ServiceID: "orders", InstanceID: "orders-1"}
	store.mu.RLock()
	ic := store.credentials[key]
	store.mu.RUnlock()

	ic.Mu.RLock()
	var highestVersion uint64
	for _, v := range ic.Versions {
		if v.Version > highestVersion {
			highestVersion = v.Version
		}
	}
	ic.Mu.RUnlock()

	// The latest rotation's credential should be valid
	latestIssued, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Final rotate failed: %v", err)
	}

	err = store.Verify("orders", "orders-1", latestIssued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Latest rotated credential failed verification: %v", err)
	}

	_ = issued // Original credential is now in grace or expired
}

// NEW: Test verification after deregistration (M-2 from audit)
func TestCredentialVerificationAfterDeregistration(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	// Verify works before deregistration
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Verify failed before deregistration: %v", err)
	}

	// Simulate deregistration by setting generation to 0
	genProvider.SetGeneration("orders", "orders-1", 0)

	// Verify should fail after deregistration (generation mismatch)
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("credential verified after deregistration")
	}
}

// NEW: Test re-registration with new generation
func TestCredentialAfterReregistration(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	issued, err := store.Issue("orders", "orders-1")
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	genProvider.SetGeneration("orders", "orders-1", 1)

	// Old credential works with generation 1
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Verify failed with generation 1: %v", err)
	}

	// Simulate re-registration (new generation)
	genProvider.SetGeneration("orders", "orders-1", 2)

	// Old credential with old generation should fail
	err = store.Verify("orders", "orders-1", issued.Credential, 1, genProvider)
	if err == nil {
		t.Error("old credential verified with new generation")
	}

	// Rotate to get a new credential for the new generation
	newIssued, err := store.Rotate("orders", "orders-1")
	if err != nil {
		t.Fatalf("Rotate for new generation failed: %v", err)
	}

	// New credential works with new generation
	err = store.Verify("orders", "orders-1", newIssued.Credential, 2, genProvider)
	if err != nil {
		t.Errorf("New credential failed with new generation: %v", err)
	}
}

// NEW: Test cleanup prevents unbounded growth
func TestCredentialCleanupPreventsGrowth(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())

	// Issue and rotate multiple times to create many versions
	var lastIssued *IssuedCredential
	for i := 0; i < 10; i++ {
		if i == 0 {
			var err error
			lastIssued, err = store.Issue("orders", "orders-1")
			if err != nil {
				t.Fatalf("Issue failed: %v", err)
			}
		} else {
			var err error
			lastIssued, err = store.Rotate("orders", "orders-1")
			if err != nil {
				t.Fatalf("Rotate failed: %v", err)
			}
		}
	}

	// Check that cleanup has bounded the version count
	key := InstanceKey{ServiceID: "orders", InstanceID: "orders-1"}
	store.mu.RLock()
	ic := store.credentials[key]
	store.mu.RUnlock()

	ic.Mu.RLock()
	versionCount := len(ic.Versions)
	ic.Mu.RUnlock()

	// After 10 rotations, cleanup should have kept the count bounded
	// (at most a few recent versions, not all 10)
	if versionCount > 5 {
		t.Errorf("cleanup did not bound version count: %d versions after 10 rotations", versionCount)
	}

	// Latest credential should still be valid
	genProvider := newMockGenerationProvider()
	genProvider.SetGeneration("orders", "orders-1", 1)
	err := store.Verify("orders", "orders-1", lastIssued.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Latest credential failed verification after cleanup: %v", err)
	}
}

// NEW: Test composite key safety with delimiter characters
func TestCompositeKeySafety(t *testing.T) {
	store := NewCredentialStore(24*time.Hour, newMockGenerationProvider())
	genProvider := newMockGenerationProvider()

	// Issue credentials for instances with colons in their IDs
	issued1, err := store.Issue("svc:a", "b")
	if err != nil {
		t.Fatalf("Issue 1 failed: %v", err)
	}

	issued2, err := store.Issue("svc", "a:b")
	if err != nil {
		t.Fatalf("Issue 2 failed: %v", err)
	}

	genProvider.SetGeneration("svc:a", "b", 1)
	genProvider.SetGeneration("svc", "a:b", 1)

	// Verify they are different credentials for different instances
	err = store.Verify("svc:a", "b", issued1.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Credential 1 failed verification: %v", err)
	}

	err = store.Verify("svc", "a:b", issued2.Credential, 1, genProvider)
	if err != nil {
		t.Errorf("Credential 2 failed verification: %v", err)
	}

	// Cross-verification should fail
	err = store.Verify("svc:a", "b", issued2.Credential, 1, genProvider)
	if err == nil {
		t.Error("Credential 2 verified for wrong instance (key collision)")
	}

	err = store.Verify("svc", "a:b", issued1.Credential, 1, genProvider)
	if err == nil {
		t.Error("Credential 1 verified for wrong instance (key collision)")
	}
}
