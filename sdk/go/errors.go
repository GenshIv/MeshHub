package sdk

import (
	"fmt"
	"strings"
)

// APIError is a non-2xx (or otherwise non-successful) HTTP response returned
// by the MeshHub server. It distinguishes failures on the wire from failures
// reaching the wire at all.
//
// Code, Message and Field are parsed from the structured error body the
// server writes ({"error":"<code>","message":"<msg>","field":"<field>"?}).
// Code is empty when the body carries no structured error shape; in that
// case Message holds the raw response body (truncated) so nothing the server
// said is silently lost.
type APIError struct {
	// StatusCode is the HTTP status code returned by the server.
	StatusCode int
	// Code is the server-reported error code, for example "validation_error"
	// or "not_found". It is empty if the server did not return a structured
	// error body.
	Code string
	// Message is the server-reported message, or (when there is no structured
	// error body) the raw response body, truncated.
	Message string
	// Field names the offending field when the server reports one.
	Field string
}

func (e *APIError) Error() string {
	switch {
	case e.Code != "" && e.Field != "":
		return fmt.Sprintf("meshhub: %s (http %d, field %s): %s", e.Code, e.StatusCode, e.Field, e.Message)
	case e.Code != "":
		return fmt.Sprintf("meshhub: %s (http %d): %s", e.Code, e.StatusCode, e.Message)
	case e.Field != "":
		return fmt.Sprintf("meshhub: http %d, field %s: %s", e.StatusCode, e.Field, e.Message)
	default:
		return fmt.Sprintf("meshhub: http %d: %s", e.StatusCode, e.Message)
	}
}

// TransportError is a failure to complete the HTTP exchange itself: a
// connection failure, a timeout or cancellation of the caller's context, or
// the HTTP client failing to read the response. No HTTP response was
// received (or it could not be read), so there is no server error code to
// report. Use errors.Is to test the underlying cause (e.g. context.Canceled,
// context.DeadlineExceeded).
type TransportError struct {
	// Err is the underlying error returned by the HTTP client.
	Err error
}

func (e *TransportError) Error() string {
	return fmt.Sprintf("meshhub: transport error: %v", e.Err)
}

func (e *TransportError) Unwrap() error { return e.Err }

// truncateBody shortens a response body for inclusion in an error message.
func truncateBody(body string, maxLen int) string {
	if len(body) <= maxLen {
		return body
	}
	return body[:maxLen] + "…"
}

// joinErrors joins server-reported strings with separators, for inclusion in
// an error message when a structured error body is absent.
func joinErrors(msgs []string) string {
	if len(msgs) == 0 {
		return ""
	}
	return strings.Join(msgs, "; ")
}
