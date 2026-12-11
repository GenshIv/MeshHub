package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

const testJWTSecret = "test-jwt-secret"

// signJWT builds a compact-serialization HS256 token from the given raw
// header and claims JSON. It is the test-side counterpart of the validator:
// the signature covers the exact "header.payload" bytes as they will be sent.
func signJWT(t *testing.T, secret, headerJSON, claimsJSON string) string {
	t.Helper()
	enc := base64.RawURLEncoding.EncodeToString
	header := enc([]byte(headerJSON))
	claims := enc([]byte(claimsJSON))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(header))
	mac.Write([]byte{'.'})
	mac.Write([]byte(claims))
	return header + "." + claims + "." + enc(mac.Sum(nil))
}

// hs256Header is the standard JOSE header used by the valid-token tests.
const hs256Header = `{"alg":"HS256"}`

// fullClaims carries both identity claims plus unrelated extra claims the
// hub must silently ignore (iat, role).
const fullClaims = `{"service_id":"svc-1","instance_id":"inst-1","sub":"caller","iat":1733000000,"role":"admin"}`

func TestTokenValidator_ValidToken(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	token := signJWT(t, testJWTSecret, hs256Header, fullClaims)

	claims, err := v.Validate(token)
	if err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	if claims.ServiceID != "svc-1" || claims.InstanceID != "inst-1" || claims.Sub != "caller" {
		t.Errorf("wrong claims: %+v", claims)
	}
}

func TestTokenValidator_WrongSecret(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	token := signJWT(t, "other-secret", hs256Header, fullClaims)

	if _, err := v.Validate(token); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("expected ErrInvalidToken, got %v", err)
	}
}

func TestTokenValidator_TamperedPayload(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	token := signJWT(t, testJWTSecret, hs256Header, fullClaims)
	parts := strings.Split(token, ".")
	// Swap in a payload signed for a different identity, keeping the old
	// signature — the HMAC must not match.
	forged := signJWT(t, testJWTSecret, hs256Header, `{"service_id":"evil","instance_id":"evil"}`)
	forgeParts := strings.Split(forged, ".")
	tampered := parts[0] + "." + forgeParts[1] + "." + parts[2]

	if _, err := v.Validate(tampered); !errors.Is(err, ErrInvalidToken) {
		t.Errorf("expected ErrInvalidToken for tampered payload, got %v", err)
	}
}

func TestTokenValidator_ExpiredToken(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	v.SetClock(&mwMockClock{now: time.Unix(1733000000, 0)})

	// exp exactly at "now" is expired (exp <= now).
	expired := `{"service_id":"svc-1","instance_id":"inst-1","exp":1733000000}`
	token := signJWT(t, testJWTSecret, hs256Header, expired)
	if _, err := v.Validate(token); !errors.Is(err, ErrExpiredToken) {
		t.Errorf("expected ErrExpiredToken, got %v", err)
	}

	// exp in the future is accepted.
	valid := `{"service_id":"svc-1","instance_id":"inst-1","exp":1733000060}`
	token = signJWT(t, testJWTSecret, hs256Header, valid)
	if _, err := v.Validate(token); err != nil {
		t.Errorf("future exp should validate, got %v", err)
	}
}

func TestTokenValidator_NoExp(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	token := signJWT(t, testJWTSecret, hs256Header, `{"service_id":"svc-1","instance_id":"inst-1"}`)

	claims, err := v.Validate(token)
	if err != nil {
		t.Fatalf("token without exp should validate: %v", err)
	}
	if claims.Exp != 0 {
		t.Errorf("expected zero Exp, got %d", claims.Exp)
	}
}

func TestTokenValidator_AlgorithmNone(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	// alg:none token — signature is an empty segment; must be rejected before
	// any signature check.
	token := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(fullClaims)) + "."

	if _, err := v.Validate(token); !errors.Is(err, ErrUnsupportedAlgorithm) {
		t.Errorf("expected ErrUnsupportedAlgorithm for alg:none, got %v", err)
	}
}

func TestTokenValidator_AlgorithmRS256(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	token := signJWT(t, testJWTSecret, `{"alg":"RS256"}`, fullClaims)

	if _, err := v.Validate(token); !errors.Is(err, ErrUnsupportedAlgorithm) {
		t.Errorf("expected ErrUnsupportedAlgorithm for alg:RS256, got %v", err)
	}
}

func TestTokenValidator_Malformed(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)

	cases := []struct {
		name  string
		token string
	}{
		{"empty", ""},
		{"two segments", "a.b"},
		{"four segments", "a.b.c.d"},
		{"non-base64 header", "!!!." + base64.RawURLEncoding.EncodeToString([]byte(fullClaims)) + ".c2ln"},
		{"non-JSON header", base64.RawURLEncoding.EncodeToString([]byte("not json")) + "." +
			base64.RawURLEncoding.EncodeToString([]byte(fullClaims)) + ".c2ln"},
		{"non-base64 payload", base64.RawURLEncoding.EncodeToString([]byte(hs256Header)) + ".!!!.c2ln"},
		{"non-base64 signature", base64.RawURLEncoding.EncodeToString([]byte(hs256Header)) + "." +
			base64.RawURLEncoding.EncodeToString([]byte(fullClaims)) + ".!!!"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := v.Validate(tc.token); !errors.Is(err, ErrInvalidToken) {
				t.Errorf("expected ErrInvalidToken, got %v", err)
			}
		})
	}
}

func TestTokenValidator_UnknownClaimsIgnored(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	// Claims with extra keys (iat, role, nested objects) must parse: the hub
	// only reads the claims it knows; the rest travel with the transit token.
	claimsJSON := `{"service_id":"svc-1","instance_id":"inst-1","iat":1733000000,"role":"admin","extra":{"a":[1,2,3]}}`
	token := signJWT(t, testJWTSecret, hs256Header, claimsJSON)

	claims, err := v.Validate(token)
	if err != nil {
		t.Fatalf("Validate failed on extra claims: %v", err)
	}
	if claims.ServiceID != "svc-1" {
		t.Errorf("wrong claims: %+v", claims)
	}
}

func TestTokenValidator_ErrorMessagesDoNotLeakToken(t *testing.T) {
	v := NewTokenValidator(testJWTSecret)
	bad := "somegarbage.token.material.here"

	_, err := v.Validate(bad)
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "somegarbage") {
		t.Errorf("error message leaks token material: %v", err)
	}
}
