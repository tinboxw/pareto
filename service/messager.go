package service

import (
	"time"

	"github.com/zourva/pareto/endec/jsonrpc2"
	"github.com/zourva/pareto/ipc"
)

// IngressPusher forwards an incoming payload to a bound endpoint.
type IngressPusher = func(data []byte) ([]byte, error)

// RelayHandler processes a relayed request.
type RelayHandler = func(data []byte) ([]byte, error)

// Messaging combines events, request/reply calls and relay bindings.
type Messaging interface {
	Listen(topic string, fn ipc.Handler) error
	Notify(topic string, data []byte) error

	ExposeMethod(name string, fn ipc.CalleeHandler) error
	CallMethod(name string, data []byte, to time.Duration) ([]byte, error)

	// ForwardTo binds a request target and timeout.
	ForwardTo(target string, to time.Duration) IngressPusher
	// BindRelay exposes a relay anchor, on which all messages received
	// will be relayed out to somewhere determined by the handler.
	BindRelay(relay string, handler RelayHandler) error

	RpcClient() *jsonrpc2.Client

	RpcServer() *jsonrpc2.Server
}

// JsonRpcBinder implements jsonrpc2.ChannelBinder
// using service-framework messaging mechanism.
type JsonRpcBinder struct {
	service Service
}

// Bind exposes one RPC method per channel.
func (b *JsonRpcBinder) Bind(channels map[string]jsonrpc2.Dispatcher) error {
	for name, handler := range channels {
		if err := b.service.ExposeMethod(name, handler); err != nil {
			return err
		}
	}

	return nil
}

// NewJsonRpcBinder binds server channels to service methods.
func NewJsonRpcBinder(service Service) *JsonRpcBinder {
	if service == nil {
		serviceLog.Fatal("RPC binder requires a service")
	}

	return &JsonRpcBinder{
		service: service,
	}
}

// JsonRpcInvoker implements jsonrpc2.Invoker
// using service-framework messaging mechanism.
type JsonRpcInvoker struct {
	service Service
}

// Call sends the encoded request with the supplied timeout.
func (i *JsonRpcInvoker) Call(channel string, data []byte, to time.Duration) ([]byte, error) {
	return i.service.CallMethod(channel, data, to)
}

// NewJsonRpcInvoker routes client calls through the service.
func NewJsonRpcInvoker(service Service) *JsonRpcInvoker {
	if service == nil {
		serviceLog.Fatal("RPC invoker requires a service")
	}

	return &JsonRpcInvoker{service: service}
}
