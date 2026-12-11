package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// CredentialStatus represents the lifecycle state of a credential.
type CredentialStatus string

const (
	StatusActive  CredentialStatus = "active"
	StatusGrace   CredentialStatus = "grace"
	StatusExpired CredentialStatus = "expired"
	StatusRevoked CredentialStatus = "revoked"
)

// CredentialVersion tracks a single credential version for an instance.
type CredentialVersion struct {
	Hash       []byte     // SHA-256 hash of the raw credential
	Version    uint64     // Monotonically increasing version number
	CreatedAt  time.Time  // Issuance timestamp
	ExpiresAt  *time.Time // Optional expiration (nil = never expires)
	Status     CredentialStatus
	GraceUntil *time.Time // When in GRACE, the deadline for transition to EXPIRED
}

// InstanceKey is a collision-safe composite key for instance identity.
type InstanceKey struct {
	ServiceID  string
	InstanceID string
}

// InstanceCredentials tracks all credential versions for a single instance.
type InstanceCredentials struct {
	Key            InstanceKey
	Versions       []*CredentialVersion
	VersionCounter uint64 // High-water mark for version monotonicity
	Mu             sync.RWMutex
}

// CredentialStore manages per-instance API credentials.
// Credentials are bound to (ServiceID, InstanceID) pairs.
// Only credential hashes are stored; raw credentials are never persisted.
type CredentialStore struct {
	mu          sync.RWMutex
	credentials map[InstanceKey]*InstanceCredentials
	gracePeriod time.Duration
	clock       Clock // Injectable clock for deterministic testing
}

// Clock interface for time injection in tests.
type Clock interface {
	Now() time.Time
}

// RealClock provides real-time access.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

// GenerationProvider validates registration generations.
// The Registry is the sole authority for generation validation.
type GenerationProvider interface {
	// GetGeneration returns the current generation for an instance.
	// Returns 0 if the instance has never been registered or is not currently registered.
	GetGeneration(serviceID, instanceID string) uint64
}

// NewCredentialStore creates a new Credential Store with the specified grace period.
func NewCredentialStore(gracePeriod time.Duration, genProvider GenerationProvider) *CredentialStore {
	return &CredentialStore{
		credentials: make(map[InstanceKey]*InstanceCredentials),
		gracePeriod: gracePeriod,
		clock:       RealClock{},
	}
}

// SetClock injects a clock for deterministic testing.
func (s *CredentialStore) SetClock(clock Clock) {
	s.clock = clock
}

// generateRawCredential generates a 256-bit random credential in the approved format.
// Format: mh_<service_id>_<64hex>
func generateRawCredential(serviceID string) (string, error) {
	buf := make([]byte, 32) // 256 bits = 32 bytes
	_, err := rand.Read(buf)
	if err != nil {
		return "", fmt.Errorf("credential generation failed: %w", err)
	}
	hexPart := hex.EncodeToString(buf)
	return fmt.Sprintf("mh_%s_%s", serviceID, hexPart), nil
}

// hashCredential computes the SHA-256 hash of a raw credential.
func hashCredential(credential string) []byte {
	hash := sha256.Sum256([]byte(credential))
	return hash[:]
}

// constantTimeEqual compares two byte slices in constant time.
// Both slices must be the same length (caller responsibility).
func constantTimeEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	xor := 0
	for i := 0; i < len(a); i++ {
		xor |= int(a[i]) ^ int(b[i])
	}
	return xor == 0
}

// getOrCreateInstanceCredentials retrieves or creates the credential record for an instance.
func (s *CredentialStore) getOrCreateInstanceCredentials(key InstanceKey) *InstanceCredentials {
	s.mu.RLock()
	existing, ok := s.credentials[key]
	s.mu.RUnlock()

	if ok {
		return existing
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Double-check after acquiring write lock
	existing, ok = s.credentials[key]
	if ok {
		return existing
	}

	ic := &InstanceCredentials{
		Key:      key,
		Versions: make([]*CredentialVersion, 0),
	}
	s.credentials[key] = ic
	return ic
}

// cleanupTerminalVersions removes EXPIRED and REVOKED credential versions.
// This is called opportunistically during store operations to prevent unbounded growth.
// ACTIVE and GRACE versions are never removed.
func (s *CredentialStore) cleanupTerminalVersions(ic *InstanceCredentials) {
	ic.Mu.Lock()
	defer ic.Mu.Unlock()

	if len(ic.Versions) <= 2 {
		// Keep at least the most recent versions for context
		return
	}

	// Filter out terminal (EXPIRED or REVOKED) versions
	keep := make([]*CredentialVersion, 0, len(ic.Versions))
	for _, v := range ic.Versions {
		if v.Status == StatusActive || v.Status == StatusGrace {
			keep = append(keep, v)
		}
	}

	// If all versions were terminal, keep the most recent one for audit context
	if len(keep) == 0 {
		keep = append(keep, ic.Versions[len(ic.Versions)-1])
	}

	ic.Versions = keep
}

// Issue generates a new credential for the specified service and instance.
// Returns the raw credential (only once) and its metadata.
func (s *CredentialStore) Issue(serviceID, instanceID string) (*IssuedCredential, error) {
	if serviceID == "" || instanceID == "" {
		return nil, fmt.Errorf("service_id and instance_id are required")
	}

	key := InstanceKey{ServiceID: serviceID, InstanceID: instanceID}
	ic := s.getOrCreateInstanceCredentials(key)

	// Opportunistic cleanup before issuing new credential
	s.cleanupTerminalVersions(ic)

	ic.Mu.Lock()
	defer ic.Mu.Unlock()

	// Check for existing active credential (prevent accidental duplicate issuance)
	for _, v := range ic.Versions {
		if v.Status == StatusActive {
			return nil, fmt.Errorf("credential already issued for %s:%s", serviceID, instanceID)
		}
	}

	// Generate raw credential
	raw, err := generateRawCredential(serviceID)
	if err != nil {
		return nil, err
	}

	// Compute hash and store only the hash
	hash := hashCredential(raw)

	// Assign version number using instance-local counter (no store lock needed)
	ic.VersionCounter++
	nextVersion := ic.VersionCounter

	now := s.clock.Now()
	version := &CredentialVersion{
		Hash:      hash,
		Version:   nextVersion,
		CreatedAt: now,
		Status:    StatusActive,
	}

	ic.Versions = append(ic.Versions, version)

	return &IssuedCredential{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Credential: raw,
		Version:    nextVersion,
		CreatedAt:  now,
	}, nil
}

// IssuedCredential contains the result of credential issuance.
type IssuedCredential struct {
	ServiceID  string
	InstanceID string
	Credential string // Raw credential (only returned once on issue/rotate)
	Version    uint64
	CreatedAt  time.Time
}

// Verify validates a raw credential for the specified service and instance.
// The generation parameter is validated against the current Registry state.
func (s *CredentialStore) Verify(serviceID, instanceID, credential string, generation uint64, genProvider GenerationProvider) error {
	if serviceID == "" || instanceID == "" || credential == "" {
		return fmt.Errorf("service_id, instance_id, and credential are required")
	}

	// Validate generation first (Registry is sole authority)
	currentGen := genProvider.GetGeneration(serviceID, instanceID)
	if currentGen != generation {
		return fmt.Errorf("stale_generation: instance %s has generation %d, not %d", instanceID, currentGen, generation)
	}

	key := InstanceKey{ServiceID: serviceID, InstanceID: instanceID}
	s.mu.RLock()
	ic, ok := s.credentials[key]
	s.mu.RUnlock()

	if !ok {
		return fmt.Errorf("no credentials issued for %s:%s", serviceID, instanceID)
	}

	ic.Mu.RLock()
	defer ic.Mu.RUnlock()

	// Compute hash of presented credential
	presentedHash := hashCredential(credential)

	now := s.clock.Now()

	// Check all versions (up to 2: one active, one in grace)
	for _, v := range ic.Versions {
		if constantTimeEqual(v.Hash, presentedHash) {
			// Found matching hash — check status and expiration
			switch v.Status {
			case StatusActive:
				if v.ExpiresAt != nil && now.After(*v.ExpiresAt) {
					return fmt.Errorf("credential expired at %v", *v.ExpiresAt)
				}
				return nil // Valid active credential
			case StatusGrace:
				if v.GraceUntil != nil && now.After(*v.GraceUntil) {
					return fmt.Errorf("credential grace period expired at %v", *v.GraceUntil)
				}
				return nil // Valid during grace period
			case StatusExpired:
				return fmt.Errorf("credential expired")
			case StatusRevoked:
				return fmt.Errorf("credential revoked")
			}
		}
	}

	return fmt.Errorf("invalid credential for %s:%s", serviceID, instanceID)
}

// Rotate generates a new credential version and moves the previous active credential to GRACE.
func (s *CredentialStore) Rotate(serviceID, instanceID string) (*IssuedCredential, error) {
	if serviceID == "" || instanceID == "" {
		return nil, fmt.Errorf("service_id and instance_id are required")
	}

	key := InstanceKey{ServiceID: serviceID, InstanceID: instanceID}
	ic := s.getOrCreateInstanceCredentials(key)

	// Opportunistic cleanup before rotation
	s.cleanupTerminalVersions(ic)

	ic.Mu.Lock()
	defer ic.Mu.Unlock()

	// Find current active credential
	var activeVersion *CredentialVersion
	for _, v := range ic.Versions {
		if v.Status == StatusActive {
			activeVersion = v
			break
		}
	}

	if activeVersion == nil {
		return nil, fmt.Errorf("no active credential to rotate for %s:%s", serviceID, instanceID)
	}

	// Move active credential to GRACE
	now := s.clock.Now()
	graceUntil := now.Add(s.gracePeriod)
	activeVersion.Status = StatusGrace
	activeVersion.GraceUntil = &graceUntil

	// Expire any previous grace versions (enforce max 2 versions)
	for _, v := range ic.Versions {
		if v != activeVersion && v.Status == StatusGrace {
			v.Status = StatusExpired
		}
	}

	// Generate new credential
	raw, err := generateRawCredential(serviceID)
	if err != nil {
		return nil, err
	}

	hash := hashCredential(raw)

	// Assign new version number using instance-local counter
	ic.VersionCounter++
	nextVersion := ic.VersionCounter

	newVersion := &CredentialVersion{
		Hash:      hash,
		Version:   nextVersion,
		CreatedAt: now,
		Status:    StatusActive,
	}

	ic.Versions = append(ic.Versions, newVersion)

	return &IssuedCredential{
		ServiceID:  serviceID,
		InstanceID: instanceID,
		Credential: raw,
		Version:    nextVersion,
		CreatedAt:  now,
	}, nil
}

// Revoke immediately revokes the active credential for an instance.
func (s *CredentialStore) Revoke(serviceID, instanceID string) error {
	if serviceID == "" || instanceID == "" {
		return fmt.Errorf("service_id and instance_id are required")
	}

	key := InstanceKey{ServiceID: serviceID, InstanceID: instanceID}
	s.mu.RLock()
	ic, ok := s.credentials[key]
	s.mu.RUnlock()

	if !ok {
		return fmt.Errorf("no credentials issued for %s:%s", serviceID, instanceID)
	}

	ic.Mu.Lock()
	defer ic.Mu.Unlock()

	// Revoke all versions (active and grace)
	for _, v := range ic.Versions {
		if v.Status == StatusActive || v.Status == StatusGrace {
			v.Status = StatusRevoked
		}
	}

	return nil
}

// LookupByCredential finds the principal (service_id, instance_id) that owns a given credential.
// This is used by the HTTP authentication middleware to resolve credentials from request headers.
// In production with many instances, this would use a hash index for O(1) lookup.
func (s *CredentialStore) LookupByCredential(credential string) (*Principal, error) {
	if credential == "" {
		return nil, fmt.Errorf("credential is required")
	}

	presentedHash := hashCredential(credential)
	now := s.clock.Now()

	s.mu.RLock()
	defer s.mu.RUnlock()

	for key, ic := range s.credentials {
		ic.Mu.RLock()
		for _, v := range ic.Versions {
			if constantTimeEqual(v.Hash, presentedHash) {
				// Found matching hash — check status and expiration
				switch v.Status {
				case StatusActive:
					if v.ExpiresAt != nil && now.After(*v.ExpiresAt) {
						ic.Mu.RUnlock()
						return nil, fmt.Errorf("credential expired at %v", *v.ExpiresAt)
					}
					ic.Mu.RUnlock()
					return &Principal{ServiceID: key.ServiceID, InstanceID: key.InstanceID}, nil
				case StatusGrace:
					if v.GraceUntil != nil && now.After(*v.GraceUntil) {
						ic.Mu.RUnlock()
						return nil, fmt.Errorf("credential grace period expired at %v", *v.GraceUntil)
					}
					ic.Mu.RUnlock()
					return &Principal{ServiceID: key.ServiceID, InstanceID: key.InstanceID}, nil
				case StatusExpired:
					ic.Mu.RUnlock()
					return nil, fmt.Errorf("credential expired")
				case StatusRevoked:
					ic.Mu.RUnlock()
					return nil, fmt.Errorf("credential revoked")
				}
			}
		}
		ic.Mu.RUnlock()
	}

	return nil, fmt.Errorf("invalid credential")
}

// GetInfo returns non-secret credential metadata for an instance.
func (s *CredentialStore) GetInfo(serviceID, instanceID string) (*CredentialInfo, error) {
	key := InstanceKey{ServiceID: serviceID, InstanceID: instanceID}
	s.mu.RLock()
	ic, ok := s.credentials[key]
	s.mu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("no credentials issued for %s:%s", serviceID, instanceID)
	}

	ic.Mu.RLock()
	defer ic.Mu.RUnlock()

	info := &CredentialInfo{
		ServiceID:  serviceID,
		InstanceID: instanceID,
	}

	for _, v := range ic.Versions {
		vinfo := VersionInfo{
			Version:   v.Version,
			Status:    string(v.Status),
			CreatedAt: v.CreatedAt,
		}
		if v.ExpiresAt != nil {
			exp := *v.ExpiresAt
			vinfo.ExpiresAt = &exp
		}
		if v.GraceUntil != nil {
			gu := *v.GraceUntil
			vinfo.GraceUntil = &gu
		}
		info.Versions = append(info.Versions, vinfo)
	}

	return info, nil
}

// CredentialInfo contains non-secret credential metadata.
type CredentialInfo struct {
	ServiceID  string
	InstanceID string
	Versions   []VersionInfo
}

// VersionInfo contains non-secret metadata for a single credential version.
type VersionInfo struct {
	Version    uint64
	Status     string
	CreatedAt  time.Time
	ExpiresAt  *time.Time
	GraceUntil *time.Time
}
