package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"reflect"
	"strings"
	"unsafe"

	sj "github.com/GenshIv/silentjson/v2"
)

// Sentinel errors returned by TokenValidator.Validate. The HTTP layer maps
// all of them to the existing 401 unauthorized response — no new wire codes
// are introduced for token failures.
var (
	ErrInvalidToken         = errors.New("invalid token")
	ErrExpiredToken         = errors.New("token expired")
	ErrUnsupportedAlgorithm = errors.New("unsupported token algorithm")
)

// TokenClaims holds the claims MeshHub understands from a validated external
// token. Any other claims in the token are silently ignored by the hub but
// travel verbatim with the transit token to the destination service, which
// may interpret them (e.g. role enforcement on the receiver side).
type TokenClaims struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	Sub        string `json:"sub"`
	Exp        int64  `json:"exp"`
}

// jwtHeader is the minimal JOSE header the validator accepts.
type jwtHeader struct {
	Alg string `json:"alg"`
}

var (
	jwtHeaderRegistry   = sj.BuildRegistry(reflect.TypeOf(jwtHeader{}))
	tokenClaimsRegistry = sj.BuildRegistry(reflect.TypeOf(TokenClaims{}))
)

// jwtHS256 is the only accepted algorithm. The header algorithm is pinned:
// "none", "RS256", and any other value are rejected outright, so the shared
// secret can never be downgraded to an unsigned or asymmetric token.
const jwtHS256 = "HS256"

// TokenValidator validates external bearer tokens (JWT, HS256 only) against
// a shared secret. It is implemented on the standard library alone
// (crypto/hmac, encoding/base64) — no external JWT dependency. JSON parsing
// of the header and claims goes through SilentJSON structs; no maps.
//
// The validator is stateless and safe for concurrent use.
type TokenValidator struct {
	secret []byte
	clock  Clock
}

// NewTokenValidator creates a validator for the given shared secret.
// Callers must not construct one with an empty secret — the HTTP layer
// only builds a validator when jwt_secret is configured.
func NewTokenValidator(secret string) *TokenValidator {
	return &TokenValidator{
		secret: []byte(secret),
		clock:  RealClock{},
	}
}

// Validate verifies a compact-serialization JWT and returns its claims.
// It checks, in order:
//
//  1. exactly three dot-separated base64url segments;
//  2. the header parses and pins alg == "HS256";
//  3. the HS256 signature over the exact "header.payload" bytes as sent
//     (constant-time comparison, base64url-decoded);
//  4. exp, when present and non-zero, is not in the past (no clock skew).
//
// An absent or zero exp means "no expiry check" — a signed token cannot have
// its exp stripped without breaking the signature, so this conflation is not
// a downgrade vector.
func (v *TokenValidator) Validate(token string) (*TokenClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrInvalidToken
	}

	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, ErrInvalidToken
	}
	var header jwtHeader
	if err := sj.ParseObject(headerRaw, jwtHeaderRegistry, unsafe.Pointer(&header)); err != nil {
		return nil, ErrInvalidToken
	}
	if header.Alg != jwtHS256 {
		return nil, ErrUnsupportedAlgorithm
	}

	claimsRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalidToken
	}
	var claims TokenClaims
	if err := sj.ParseObject(claimsRaw, tokenClaimsRegistry, unsafe.Pointer(&claims)); err != nil {
		return nil, ErrInvalidToken
	}

	// Verify the signature over the raw segments as received (not re-encoded).
	sigRaw, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, ErrInvalidToken
	}
	mac := hmac.New(sha256.New, v.secret)
	mac.Write([]byte(parts[0]))
	mac.Write([]byte{'.'})
	mac.Write([]byte(parts[1]))
	if !hmac.Equal(mac.Sum(nil), sigRaw) {
		return nil, ErrInvalidToken
	}

	if claims.Exp != 0 && claims.Exp <= v.clock.Now().Unix() {
		return nil, ErrExpiredToken
	}

	return &claims, nil
}

// SetClock replaces the clock — for deterministic tests only.
func (v *TokenValidator) SetClock(c Clock) { v.clock = c }
