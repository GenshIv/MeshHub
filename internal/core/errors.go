package core

import "fmt"

// Error codes for Core operations.
type ErrorCode string

const (
	ErrNotReady               ErrorCode = "not_ready"
	ErrValidation             ErrorCode = "validation_error"
	ErrFormat                 ErrorCode = "format_error"
	ErrInternal               ErrorCode = "internal_error"
	ErrDeliveryNotImplemented ErrorCode = "delivery_not_implemented"
)

// CoreError represents a categorized error from Core operations.
type CoreError struct {
	Code    ErrorCode
	Message string
}

func (e *CoreError) Error() string {
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// ValidationError represents a validation error for a specific field.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("validation error: %s — %s", e.Field, e.Message)
}
