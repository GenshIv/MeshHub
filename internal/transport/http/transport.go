package http

// Transport defines the HTTP transport layer interface.
// Responsible for receiving and sending HTTP requests/responses.
type Transport interface {
	// Start begins listening on the configured address.
	Start() error

	// Stop shuts down the transport.
	Stop() error

	// Handle registers a handler for incoming requests.
	Handle(path string, handler Handler)
}

// Handler processes an incoming request and produces a response.
type Handler interface {
	HandleRequest(req *Request) *Response
}

// Request represents an incoming HTTP request.
type Request struct {
	Method     string
	Path       string
	Headers    map[string]string
	Body       []byte
	RemoteAddr string
}

// Response represents an outgoing HTTP response.
type Response struct {
	Status  int
	Headers map[string]string
	Body    []byte
}
