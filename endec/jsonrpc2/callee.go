package jsonrpc2

// ChannelBinder connects channel names to transport dispatchers.
type ChannelBinder interface {
	// Bind binds router channels to physical impl.
	Bind(channels map[string]Dispatcher) error
}

// Server defines the JSON-RPC server provider.
type Server struct {
	router Router
}

// Serve binds registered channels and returns without waiting for requests.
func (s *Server) Serve() error {
	return s.router.enableBindings()
}

// Router returns the configured router.
func (s *Server) Router() Router {
	return s.router
}

// NewServer creates a server backed by router.
func NewServer(router Router) *Server {
	return &Server{
		router: router,
	}
}
