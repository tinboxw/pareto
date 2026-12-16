package service

import (
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"github.com/zourva/pareto/endec/jsonrpc2"
	"testing"
	"time"
)

const (
	subject = "/test"
)

type broker struct {
	*MetaService
}

func (b *broker) Bind(channels map[string]jsonrpc2.Dispatcher) error {
	for name, handler := range channels {
		if err := b.ExposeMethod(name, handler); err != nil {
			return err
		}
	}

	return nil
}

func (b *broker) Call(channel string, data []byte, to time.Duration) ([]byte, error) {
	return b.CallMethod(channel, data, to)
}

type TestReq struct {
	Name string `json:"name"`
}

type TestRsp struct {
	Value string `json:"value"`
}

func TestCallerCallee(t *testing.T) {
	addr := testRegistry(t)
	require.NotNil(t, EnableMonitor(addr))
	t.Cleanup(DisableMonitor)
	bearer := &broker{NewMetaService(&Descriptor{Name: "caller", Registry: addr})}
	require.NotNil(t, bearer.MetaService)
	require.True(t, Start(bearer))
	t.Cleanup(func() { Stop(bearer) })
	rr := jsonrpc2.NewRouter(bearer)

	// /test/method1 ok
	ch := rr.AddChannel(subject, map[string]jsonrpc2.Handler{
		"method1": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method1 on test no group"})
		},
	})

	// /test/method2-5[group1] passed first then terminated
	ch.Group("group1", map[string]jsonrpc2.Handler{
		"method2": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method2 on test group1"})
		},
	}).AddInterceptors(func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
		log.Infoln("passed interceptor")
		return nil
	})

	ch.Group("group1", map[string]jsonrpc2.Handler{
		"method3": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method3 on test group1"})
		},
		"method4": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method4 on test group1"})
		},
		"method5": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method5 on test group1"})
		},
	}).AddInterceptors(func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
		log.Infoln("terminated interceptor at group1")
		return jsonrpc2.NewErrorResponse(jsonrpc2.ErrApplicationError, "terminated by interceptor")
	})

	// /test1/method1-2 done
	rr.AddChannel("/test1", map[string]jsonrpc2.Handler{
		"method1": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method1 on /test1"})
		},
		"method2": func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
			return jsonrpc2.NewResponse(request, &TestRsp{Value: "method2 on /test1"})
		},
	}).AddInterceptors(func(request *jsonrpc2.RPCRequest) *jsonrpc2.RPCResponse {
		return nil
	}).AddPostHandlers(func(request *jsonrpc2.RPCRequest, response *jsonrpc2.RPCResponse) {
		log.Infoln("it's okay, done")
	})

	require.NoError(t, jsonrpc2.NewServer(rr).Serve())
	client := jsonrpc2.NewClient(bearer)
	for _, channel := range []string{subject, "/test1"} {
		rsp, err := client.Invoke(channel, "method1", time.Second, &TestReq{Name: "hello"})
		require.NoError(t, err)
		var result TestRsp
		require.NoError(t, rsp.GetObject(&result))
		require.NotEmpty(t, result.Value)
	}
	for _, name := range []string{"method2", "method3", "method4", "method5"} {
		_, err := client.Invoke(subject, name, time.Second, &TestReq{Name: "hello"})
		require.ErrorContains(t, err, "terminated by interceptor")
	}
	_, err := client.Invoke("/test1", "method2", time.Second, &TestReq{Name: "hello"})
	require.NoError(t, err)
}
