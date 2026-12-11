package http

import (
	"io"

	"meshhub/internal/logging"
)

// testLogger returns a structured logger writing to a throwaway writer, so
// HTTP tests exercise the real logging path without emitting output.
func testLogger() *logging.Logger {
	return logging.New(io.Discard, logging.LevelInfo)
}
