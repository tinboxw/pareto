package jsonrpc2

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"

	"github.com/sirupsen/logrus"
)

// Hook is an Interceptor or a PostHandler.
type Hook = any

// Handler processes a single decoded request.
type Handler = func(*RPCRequest) *RPCResponse

// Interceptor short-circuits the remaining request hooks and handler by returning a response.
type Interceptor = func(*RPCRequest) *RPCResponse

// PostHandler receives the decoded request and response asynchronously.
type PostHandler = func(*RPCRequest, *RPCResponse)

// Dispatcher processes a wire request on a bound channel.
type Dispatcher = func(req []byte) (rsp []byte, err error)

// MethodDispatcher decodes a request and invokes the selected method.
type MethodDispatcher = func(raw []byte) (req *RPCRequest, rsp *RPCResponse)

// Router selects the channel and method for incoming requests.
// Configure channels and tracing before binding the transport.
type Router interface {
	AddChannel(endpoint string, handlers map[string]Handler, opts ...ChannelOption) RouterChannel
	Channel(name string) RouterChannel
	GetHandler(channel, method string) (Handler, error)
	EnableTrace(on bool, clipLimit int)
	enableBindings() error
}

// NewRouter creates a router for a non-nil channel binder.
func NewRouter(binder ChannelBinder) Router {
	if binder == nil {
		jsonrpcLog.Fatal("channel binder missing")
		return nil
	}

	return &router{
		trace:         false,
		traceClip:     1024,
		channelBearer: binder,
		dispatchers:   make(map[string]Dispatcher),
		channels:      make(map[string]*routerChannel),
	}
}

// RouterChannel groups methods under an endpoint. Hook lists place channel hooks first.
type RouterChannel interface {
	Channel() string
	MethodDispatcher() MethodDispatcher
	SetDispatcher(dispatcher MethodDispatcher)
	Add(method string, handler Handler) RouterChannel
	AddMap(handlers map[string]Handler) RouterChannel
	Remove(method string)
	Handler(method string) Handler
	AddInterceptors(interceptors ...Interceptor) RouterChannel
	AddPostHandlers(postHandlers ...PostHandler) RouterChannel
	Interceptors(method string) []Hook
	PostHandlers(method string) []Hook
	Group(name string, handlers map[string]Handler) RouterGroup
}

// RouterGroup attaches hooks to a subset of a channel's methods.
type RouterGroup interface {
	Name() string
	AddInterceptors(interceptors ...Interceptor) RouterGroup
	AddPostHandlers(postHandlers ...PostHandler) RouterGroup
}

type router struct {
	sync.Mutex
	channelBearer ChannelBinder
	channels      map[string]*routerChannel
	dispatchers   map[string]Dispatcher

	trace     bool
	traceClip int
}

var _ Router = &router{}

// AddChannel registers an endpoint or returns the existing channel.
func (r *router) AddChannel(endpoint string, handlers map[string]Handler, opts ...ChannelOption) RouterChannel {
	r.Lock()
	defer r.Unlock()

	channel, ok := r.channels[endpoint]
	if ok {
		jsonrpcLog.WithField("channel", endpoint).Debug("channel already registered")
		return channel
	}

	c := newRouterChannel(endpoint, handlers, opts...)
	if c.MethodDispatcher() == nil {
		c.SetDispatcher(r.genMethodDispatcher(endpoint))
	}
	r.channels[endpoint] = c
	r.dispatchers[endpoint] = r.dispatcher(c)

	jsonrpcLog.WithFields(logrus.Fields{"channel": endpoint, "methods": len(handlers)}).Debug("channel registered")

	return c
}

// Channel returns the named channel, or nil if it has not been registered.
func (r *router) Channel(name string) RouterChannel {
	r.Lock()
	defer r.Unlock()

	return r.getChannel(name)
}

// GetHandler looks up a method in a registered channel.
func (r *router) GetHandler(channel, method string) (Handler, error) {
	r.Lock()
	defer r.Unlock()

	c := r.getChannel(channel)
	if c == nil {
		return nil, errors.New(ErrCodeString[ErrServerMethodNotFound])
	}

	h := c.Handler(method)
	if h == nil {
		return nil, errors.New(ErrCodeString[ErrServerMethodNotFound])
	}

	return h, nil
}

// EnableTrace logs envelope metadata and limits method names to clipLimit bytes.
func (r *router) EnableTrace(on bool, clipLimit int) {
	r.trace = on

	if clipLimit < 0 {
		clipLimit = 1024
	}

	r.traceClip = clipLimit
}

// Dispatcher processes a wire request on a bound channel.
func (r *router) dispatcher(c *routerChannel) Dispatcher {
	return func(raw []byte) (data []byte, err error) {
		trace := r.trace && logrus.IsLevelEnabled(logrus.DebugLevel)
		defer func() {
			if p := recover(); p != nil {
				jsonrpcLog.WithFields(logrus.Fields{
					"channel":    c.channel,
					"panic_type": fmt.Sprintf("%T", p),
					"stack":      string(debug.Stack()),
				}).Error("dispatcher panic recovered")
				rsp := NewErrorResponseWithCodeOnly(ErrServerInternal)
				var header struct {
					ID int `json:"id"`
				}
				if json.Unmarshal(raw, &header) == nil {
					rsp.ID = header.ID
				}
				data, err = rsp.Marshal()
			}
		}()

		if trace {
			jsonrpcLog.WithFields(logrus.Fields{"channel": c.channel, "bytes": len(raw)}).Debug("request received")
		}

		req, rsp := c.MethodDispatcher()(raw)
		if req != nil {
			r.applyPostHandlers(c.PostHandlers(req.Method), req, rsp)
		}
		if rsp == nil {
			rsp = NewErrorResponse(ErrServerInternal, "implementation error")
		}
		data, err = rsp.Marshal()
		if trace && err == nil {
			r.logResponse(c.channel, req, rsp, len(data))
		}
		return data, err
	}
}

func (r *router) genMethodDispatcher(channel string) MethodDispatcher {
	return func(reqRaw []byte) (req *RPCRequest, rsp *RPCResponse) {
		// parse and validate request
		req, err := ParseRequest(reqRaw)
		if err != nil {
			return nil, NewErrorResponse(err.Code, err.Message)
		}

		// get handler if any
		handler, err2 := r.GetHandler(channel, req.Method)
		if err2 != nil {
			return req, NewErrorResponse(ErrServerInternal, err2.Error())
		}

		// get channel mounted
		ch := r.Channel(channel)
		if ch == nil {
			return req, NewErrorResponse(ErrServerInternal, "channel:"+channel+" not found")
		}

		// invoke before-interceptors
		if bail := r.applyInterceptors(ch.Interceptors(req.Method), req); bail != nil {
			return req, bail
		}

		rsp = handler(req)

		return req, rsp
	}
}

func (r *router) applyInterceptors(interceptors []Hook, req *RPCRequest) *RPCResponse {
	for _, interceptor := range interceptors {
		rsp := interceptor.(Interceptor)(req)

		// stop applying and return
		if rsp != nil {
			return rsp
		}
	}

	return nil
}

func (r *router) applyPostHandlers(handlers []Hook, req *RPCRequest, rsp *RPCResponse) {
	for _, handler := range handlers {
		go handler.(PostHandler)(req, rsp)
	}
}

// getChannel returns a RouterChannel of the given name.
func (r *router) getChannel(channel string) RouterChannel {
	if c := r.channels[channel]; c != nil {
		return c
	}
	return nil
}

func (r *router) enableBindings() error {
	return r.channelBearer.Bind(r.dispatchers)
}

// Only allow envelope fields. Parameters, results and error text may contain credentials.
func (r *router) logResponse(channel string, req *RPCRequest, rsp *RPCResponse, size int) {
	fields := logrus.Fields{"channel": channel, "bytes": size}
	if req != nil {
		fields["request_id"] = req.ID
		if r.traceClip > 0 {
			method := req.Method
			if len(method) > r.traceClip {
				method = strings.ToValidUTF8(method[:r.traceClip], "") + "..."
			}
			fields["method"] = method
		}
	}
	if rsp.Error != nil {
		fields["error_code"] = rsp.Error.Code
	}
	jsonrpcLog.WithFields(fields).Debug("response encoded")
}

type routerChannel struct {
	sync.RWMutex
	channel    string
	dispatcher MethodDispatcher
	handlers   map[string]Handler
	groups     map[string]*routerGroup

	interceptors []Hook
	postHandlers []Hook
}

// ChannelOption customizes a newly registered channel.
type ChannelOption func(channel RouterChannel)

// UseDispatcher overrides the default method dispatcher.
func UseDispatcher(dispatcher MethodDispatcher) ChannelOption {
	return func(c RouterChannel) {
		c.SetDispatcher(dispatcher)
	}
}

var _ RouterChannel = &routerChannel{}

func newRouterChannel(channel string, handlers map[string]Handler, opts ...ChannelOption) *routerChannel {
	if handlers == nil {
		handlers = make(map[string]Handler)
	}
	c := &routerChannel{
		channel:  channel,
		handlers: handlers,
		groups:   make(map[string]*routerGroup),
	}

	for _, opt := range opts {
		opt(c)
	}

	return c
}

// Channel returns the endpoint name.
func (r *routerChannel) Channel() string {
	return r.channel
}

// MethodDispatcher returns the current dispatcher.
func (r *routerChannel) MethodDispatcher() MethodDispatcher {
	r.RLock()
	defer r.RUnlock()
	return r.dispatcher
}

// Group creates or extends a named group of methods.
func (r *routerChannel) Group(name string, handlers map[string]Handler) RouterGroup {
	r.Lock()
	defer r.Unlock()

	g, ok := r.groups[name]
	if !ok {
		g = newRouterGroup(name)
		r.groups[name] = g
	}

	for method, handler := range handlers {
		g.handlers[method] = handler
		r.handlers[method] = handler
	}

	return g
}

// SetDispatcher replaces the channel dispatcher.
func (r *routerChannel) SetDispatcher(dispatcher MethodDispatcher) {
	r.Lock()
	defer r.Unlock()

	r.dispatcher = dispatcher
}

// Add registers a non-nil handler.
func (r *routerChannel) Add(method string, handler Handler) RouterChannel {
	r.Lock()
	defer r.Unlock()

	if handler != nil {
		r.handlers[method] = handler
	}

	return r
}

// Handler returns the registered handler or nil.
func (r *routerChannel) Handler(method string) Handler {
	r.RLock()
	defer r.RUnlock()
	return r.handlers[method]
}

// AddMap merges handlers into the routing table.
func (r *routerChannel) AddMap(handlers map[string]Handler) RouterChannel {
	r.Lock()
	defer r.Unlock()

	for k, v := range handlers {
		r.handlers[k] = v
	}

	return r
}

// Remove unregisters a method.
func (r *routerChannel) Remove(method string) {
	r.Lock()
	defer r.Unlock()

	delete(r.handlers, method)
}

// AddInterceptors appends non-nil request hooks in registration order.
func (r *routerChannel) AddInterceptors(interceptors ...Interceptor) RouterChannel {
	r.Lock()
	defer r.Unlock()

	for _, interceptor := range interceptors {
		if interceptor != nil {
			r.interceptors = append(r.interceptors, interceptor)
		}
	}

	jsonrpcLog.WithFields(logrus.Fields{
		"channel": r.channel, "added": len(interceptors), "total": len(r.interceptors),
	}).Debug("interceptors added")

	return r
}

// AddPostHandlers appends non-nil response hooks in registration order.
func (r *routerChannel) AddPostHandlers(postHandlers ...PostHandler) RouterChannel {
	r.Lock()
	defer r.Unlock()

	for _, handler := range postHandlers {
		if handler != nil {
			r.postHandlers = append(r.postHandlers, handler)
		}
	}

	jsonrpcLog.WithFields(logrus.Fields{
		"channel": r.channel, "added": len(postHandlers), "total": len(r.postHandlers),
	}).Debug("post handlers added")

	return r
}

// Interceptors returns a snapshot of the request hooks for method.
func (r *routerChannel) Interceptors(method string) []Hook {
	return r.hooks(method, false)
}

// PostHandlers returns a snapshot of the response hooks for method.
func (r *routerChannel) PostHandlers(method string) []Hook {
	return r.hooks(method, true)
}

// Take a snapshot before invoking user code. Group membership belongs to the
// channel, while each group owns its hook slices.
func (r *routerChannel) hooks(method string, post bool) []Hook {
	r.RLock()
	defer r.RUnlock()
	channel := r.interceptors
	if post {
		channel = r.postHandlers
	}
	hooks := append([]Hook(nil), channel...)
	for _, g := range r.groups {
		if _, ok := g.handlers[method]; !ok {
			continue
		}
		g.Lock()
		if post {
			hooks = append(hooks, g.postHandlers...)
		} else {
			hooks = append(hooks, g.interceptors...)
		}
		g.Unlock()
	}
	return hooks
}

type routerGroup struct {
	sync.Mutex
	name     string
	handlers map[string]Handler // only handler names are used

	interceptors []Hook
	postHandlers []Hook
}

var _ RouterGroup = &routerGroup{}

func newRouterGroup(name string) *routerGroup {
	return &routerGroup{name: name, handlers: make(map[string]Handler)}
}

// AddInterceptors appends non-nil request hooks in registration order.
func (r *routerGroup) AddInterceptors(interceptors ...Interceptor) RouterGroup {
	r.Lock()
	defer r.Unlock()

	for _, interceptor := range interceptors {
		if interceptor != nil {
			r.interceptors = append(r.interceptors, interceptor)
		}
	}

	return r
}

// AddPostHandlers appends non-nil response hooks in registration order.
func (r *routerGroup) AddPostHandlers(postHandlers ...PostHandler) RouterGroup {
	r.Lock()
	defer r.Unlock()

	for _, handler := range postHandlers {
		if handler != nil {
			r.postHandlers = append(r.postHandlers, handler)
		}
	}

	return r
}

// Name returns the group name.
func (r *routerGroup) Name() string {
	return r.name
}
