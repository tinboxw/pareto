package jsonrpc2

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestParameterShape(t *testing.T) {
	var p *struct{}
	for _, tc := range []struct {
		params []any
		want   string
	}{
		{nil, "null"}, {[]any{nil}, "[null]"}, {[]any{1}, "[1]"}, {[]any{1, 2}, "[1,2]"},
		{[]any{[]int{1, 2}}, "[1,2]"}, {[]any{&struct{}{}}, "{}"}, {[]any{p}, "null"},
	} {
		req := NewRequest(1, "test", tc.params...)
		got, err := json.Marshal(req.Params)
		require.NoError(t, err)
		require.JSONEq(t, tc.want, string(got))
	}
}

func TestHookSnapshots(t *testing.T) {
	c := newRouterChannel("test", map[string]Handler{})
	c.AddInterceptors(func(*RPCRequest) *RPCResponse { return NewResponse(&RPCRequest{}, 1) })
	group := c.Group("group", map[string]Handler{"a": nil})
	group.AddInterceptors(func(*RPCRequest) *RPCResponse { return NewResponse(&RPCRequest{}, 2) })
	hooks := c.Interceptors("a")
	require.Len(t, hooks, 2)
	require.Equal(t, 1, hooks[0].(Interceptor)(nil).Result)
	require.Equal(t, 2, hooks[1].(Interceptor)(nil).Result)
	hooks[0] = nil
	require.NotNil(t, c.Interceptors("a")[0])
	require.Len(t, c.Interceptors("b"), 1)
}

func BenchmarkDispatchLogging(b *testing.B) {
	l := logrus.StandardLogger()
	level, out := l.GetLevel(), l.Out
	b.Cleanup(func() {
		l.SetLevel(level)
		l.SetOutput(out)
	})
	l.SetOutput(io.Discard)

	c := newRouterChannel("status", nil)
	c.SetDispatcher(func(raw []byte) (*RPCRequest, *RPCResponse) {
		req, _ := ParseRequest(raw)
		return req, NewResponse(req, 1)
	})
	raw := []byte(`{"jsonrpc":"2.0","id":7,"method":"get","params":{"id":22}}`)
	for _, tc := range []struct {
		name  string
		trace bool
		level logrus.Level
	}{
		{"off", false, logrus.InfoLevel},
		{"filtered", true, logrus.InfoLevel},
		{"enabled", true, logrus.TraceLevel},
	} {
		b.Run(tc.name, func(b *testing.B) {
			l.SetLevel(tc.level)
			r := &router{}
			r.EnableTrace(tc.trace, 64)
			dispatch := r.dispatcher(c)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := dispatch(raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDispatcherDiagnostics(t *testing.T) {
	l := logrus.StandardLogger()
	level, out := l.GetLevel(), l.Out
	t.Cleanup(func() {
		l.SetLevel(level)
		l.SetOutput(out)
	})
	var buf bytes.Buffer
	l.SetOutput(&buf)
	l.SetLevel(logrus.DebugLevel)
	c := newRouterChannel("test", nil)
	c.SetDispatcher(func(raw []byte) (*RPCRequest, *RPCResponse) {
		req, _ := ParseRequest(raw)
		return req, NewResponse(req, "private-result")
	})
	r := &router{}
	dispatch := r.dispatcher(c)
	raw := []byte(`{"jsonrpc":"2.0","id":7,"method":"readSecret","params":{"password":"private-password"}}`)
	_, err := dispatch(raw)
	require.NoError(t, err)
	require.Empty(t, buf.String())

	r.EnableTrace(true, 4)
	data, err := dispatch(raw)
	require.NoError(t, err)
	require.Contains(t, string(data), "private-result")
	record := buf.String()
	require.Equal(t, 2, strings.Count(record, "\n"))
	require.Contains(t, record, "component=jsonrpc")
	require.Contains(t, record, "method=read...")
	require.Contains(t, record, "request_id=7")
	require.NotContains(t, record, "Secret")
	require.NotContains(t, record, "private-")

	buf.Reset()
	r.EnableTrace(false, 0)
	c.SetDispatcher(func([]byte) (*RPCRequest, *RPCResponse) { panic("private-password") })
	data, err = dispatch(raw)
	require.NoError(t, err)
	rsp, err := ParseResponse(data)
	require.NoError(t, err)
	require.Equal(t, 7, rsp.ID)
	require.Equal(t, ErrServerInternal, rsp.Error.Code)
	require.NotContains(t, string(data), "private-password")
	require.Equal(t, 1, strings.Count(buf.String(), "\n"))
	require.Contains(t, buf.String(), "stack=")
	require.NotContains(t, buf.String(), "private-password")
}

func TestEmptyChannelAndResponseNumbers(t *testing.T) {
	c := newRouterChannel("test", nil)
	c.Add("read", func(req *RPCRequest) *RPCResponse { return NewResponse(req, true) })
	require.NotNil(t, c.Handler("read"))

	raw := []byte(`{"jsonrpc":"2.0","id":1,"result":9007199254740993}`)
	rsp, err := ParseResponse(raw)
	require.NoError(t, err)
	n, err := rsp.GetInt()
	require.NoError(t, err)
	require.Equal(t, int64(9007199254740993), n)
	_, err = ParseResponse(append(raw, []byte("{}")...))
	require.Error(t, err)
}

func TestNumericRoundTrip(t *testing.T) {
	type body struct{ IDs []uint64 }
	want := body{[]uint64{100, 1<<53 + 1, ^uint64(0)}}
	raw, err := NewRequest(7, "echo", want).Marshal()
	require.NoError(t, err)
	req, failure := ParseRequest(raw)
	require.Nil(t, failure)
	var in, out body
	require.NoError(t, req.GetObject(&in))
	require.Equal(t, want, in)
	data, err := NewResponse(req, in).Marshal()
	require.NoError(t, err)
	resp, err := ParseResponse(data)
	require.NoError(t, err)
	require.NoError(t, resp.GetObject(&out))
	require.Equal(t, want, out)
}

func TestSingleJSONValue(t *testing.T) {
	const data = `{"id":7,"method":"echo","jsonrpc":"2.0"}`
	for _, tail := range []string{" {}", "null", "x", "\v"} {
		_, failure := ParseRequest([]byte(data + tail))
		require.NotNil(t, failure)
		_, err := ParseResponse([]byte(data + tail))
		require.Error(t, err)
	}
	_, failure := ParseRequest([]byte(data + " \r\n\t"))
	require.Nil(t, failure)
}
