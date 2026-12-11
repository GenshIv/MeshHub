// Package sdk provides a typed Go client for the MeshHub HTTP API.
//
// MeshHub is a microservices hub that routes request/response messages and
// publishes events between registered service instances. This package is the
// official client for that API; it speaks the same protocol the MeshHub
// server implements — it does not add broker semantics, persistence, ACKs,
// retries, or consumer groups on top of it.
//
// The client is intentionally small and thin: every operation is mapped
// directly onto a MeshHub endpoint, every error is surfaced as a typed
// error, and the context passed to each method governs cancellation and
// deadlines. See the package documentation and docs/sdk.md for the full
// picture.
package sdk
