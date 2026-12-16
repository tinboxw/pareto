package node

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

func TestNewAgent(t *testing.T) {
	dir := t.TempDir()
	listen, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listen.Close()
	endpoint := listen.Addr().String()
	db := func(name string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, nil, 0600))
		return path
	}
	server := newServer(endpoint, db("node.db"))
	require.NotNil(t, server)
	stopped := make(chan error, 1)
	go func() { stopped <- server.serve(listen) }()
	ready := make(chan struct{}, 1)
	client := newAgent(endpoint, db("conf.db"), WithCallbacks(AgentSideHooks{OnMaintained: func() { ready <- struct{}{} }}))
	require.NotNil(t, client)
	require.NoError(t, client.Start())
	select {
	case <-ready:
		require.NotEmpty(t, client.configMgr.GetConf().Identity)
	case <-time.After(10 * time.Second):
		t.Error("client did not become ready")
	}
	client.Stop()
	server.Stop(true)
	require.NoError(t, <-stopped)
}

func TestMissingConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	require.Nil(t, NewAgentConfManager(path))
	require.Nil(t, NewServerConfManager(path))
}

func TestNodeDiagnostics(t *testing.T) {
	l := logrus.StandardLogger()
	level, output := l.GetLevel(), l.Out
	var buf bytes.Buffer
	l.SetOutput(&buf)
	l.SetLevel(logrus.TraceLevel)
	t.Cleanup(func() {
		l.SetLevel(level)
		l.SetOutput(output)
	})
	path := filepath.Join(t.TempDir(), "unavailable.db")
	require.Nil(t, NewAgentConfManager(path))
	server := &Server{ssnMgr: newSessionManager()}
	proto := NewServerProto(server)
	_, err := proto.SignUp(context.Background(), &SignUpReq{Hid: "private-device", Key: "private-key"})
	require.Error(t, err)

	// Logging must never control session creation or removal.
	l.SetLevel(logrus.PanicLevel)
	key := &stats.ConnTagInfo{RemoteAddr: &net.TCPAddr{}, LocalAddr: &net.TCPAddr{}}
	ctx := server.TagConn(context.Background(), key)
	server.HandleConn(ctx, &stats.ConnBegin{})
	_, found := server.ssnMgr.identity(key)
	require.True(t, found)
	_, err = proto.SignIn(metadata.NewIncomingContext(ctx, metadata.MD{}), &SignInReq{})
	require.Error(t, err)
	server.HandleConn(ctx, &stats.ConnEnd{})
	_, found = server.ssnMgr.identity(key)
	require.False(t, found)

	l.SetOutput(output)
	record := buf.String()
	require.Equal(t, 1, strings.Count(record, "configuration database stat failed"))
	require.Contains(t, record, "unavailable.db")
	require.Contains(t, record, "component=node")
	require.Contains(t, record, "error=")
	require.NotContains(t, record, "<nil>")
	require.Contains(t, record, "sign-up request received")
	require.NotContains(t, record, "private-")
}
