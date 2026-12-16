// Package node implements the S1 agent and server lifecycle over gRPC.
package node

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
	"github.com/zourva/pareto/box/env"
	"github.com/zourva/pareto/box/meta"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/stats"
)

var nodeLog = logrus.WithField("component", "node")

// AgentSideCallback runs at a lifecycle transition.
type AgentSideCallback func()

// AgentSideHooks collects application callbacks for lifecycle events and incoming messages.
type AgentSideHooks struct {
	OnInitialized   AgentSideCallback
	OnAuthenticated AgentSideCallback
	OnMaintained    AgentSideCallback
	OnServerNasMsg  func(*StreamMessage)
	OnStopped       AgentSideCallback
}

// AgentOption configures a node agent before startup.
type AgentOption func(agent *Agent)

type agentOptions struct {
	endpoint  string // server endpoint
	clientID  string // Assigned by the registry.
	interval  uint32 // status report interval, in milliseconds
	threshold uint32 // Connection failure threshold.
	callbacks AgentSideHooks
}

func defaultAgentOptions() agentOptions {
	return agentOptions{
		interval:  defInterval,
		threshold: 3,
	}
}

// WithStatusReportInterval sets status report interval to the given value, in milliseconds.
func WithStatusReportInterval(interval uint32) AgentOption {
	return func(agent *Agent) {
		agent.options.interval = box.ClampU32(minInterval, maxInterval, interval)
	}
}

// WithClientID sets agent identity to id.
func WithClientID(id string) AgentOption {
	return func(agent *Agent) {
		agent.options.clientID = id
	}
}

// WithThreshold sets the connection failure threshold.
func WithThreshold(t uint32) AgentOption {
	return func(agent *Agent) {
		agent.options.threshold = t
	}
}

// WithCallbacks provides agent side hooks.
func WithCallbacks(cbs AgentSideHooks) AgentOption {
	return func(agent *Agent) {
		agent.options.callbacks = cbs
	}
}

// Agent maintains the client connection and provisioning state.
type Agent struct {
	*meta.StateMachine[string]
	options   agentOptions
	configMgr AgentConfManager
	protoMgr  *AgentProto

	// grpc underlying connection
	clientConn *grpc.ClientConn

	clientID string // Assigned by the registry.
}

// NewAgent creates an agent with the given endpoint address of the server and options.
func NewAgent(endpoint string, opts ...AgentOption) *Agent {
	return newAgent(endpoint, env.GetExecFilePath()+"/../etc/conf.db", opts...)
}

func newAgent(endpoint, path string, opts ...AgentOption) *Agent {
	if !box.ValidateEndpoint(endpoint) {
		return nil
	}

	c := &Agent{
		StateMachine: meta.NewStateMachine[string](agentStateMachine, time.Second),
		options:      defaultAgentOptions(),
		configMgr:    NewAgentConfManager(path),
	}
	if c.configMgr == nil {
		return nil
	}
	c.options.endpoint = endpoint

	for _, opt := range opts {
		opt(c)
	}

	c.RegisterStates([]*meta.State[string]{
		{Name: authenticating, Action: c.onAuthenticating},
		{Name: maintaining, Action: c.onMaintaining},
		{Name: servicing, Action: c.onServicing},
		{Name: restarting, Action: c.onRestarting},
		{Name: stoppingState, Action: c.onStopping},
	})

	nodeLog.WithField("endpoint", endpoint).Info("agent created")

	return c
}

// TagRPC returns the original RPC context.
func (a *Agent) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return ctx
}

// HandleRPC ignores per-call statistics.
func (a *Agent) HandleRPC(ctx context.Context, rpcStats stats.RPCStats) {
}

// TagConn returns the original connection context.
func (a *Agent) TagConn(ctx context.Context, info *stats.ConnTagInfo) context.Context {
	return ctx
}

// HandleConn restarts authentication when a serving agent reconnects.
func (a *Agent) HandleConn(ctx context.Context, connStats stats.ConnStats) {
	switch connStats.(type) {
	case *stats.ConnBegin:
		nodeLog.WithField("endpoint", a.options.endpoint).Info("agent connected")
		if a.GetState() == servicing {
			nodeLog.Info("agent reconnect detected")
			a.MoveToState(restarting)
		}
	case *stats.ConnEnd:
		nodeLog.WithField("endpoint", a.options.endpoint).Info("agent disconnected")
	default:
		nodeLog.Warn("unknown agent connection event")
	}
}

// Start connects the gRPC client and starts the agent state machine.
func (a *Agent) Start() error {
	client, err := grpc.Dial(
		a.options.endpoint,
		grpc.WithInsecure(),
		grpc.WithBlock(),
		grpc.WithStatsHandler(a),
		grpc.WithKeepaliveParams(
			keepalive.ClientParameters{
				Time:                2 * time.Hour,
				Timeout:             20 * time.Second,
				PermitWithoutStream: true,
			},
		),
	)

	if err != nil {
		nodeLog.WithField("endpoint", a.options.endpoint).WithError(err).Error("agent connection failed")
		return err
	}

	service := NewS1ServiceClient(client)
	if service == nil {
		nodeLog.Error("agent client creation failed")
		return err
	}

	a.clientConn = client
	a.protoMgr = NewAgentProto(a, service)

	if a.options.callbacks.OnInitialized != nil {
		a.options.callbacks.OnInitialized()
	}

	a.Startup()

	nodeLog.Info("agent started")

	return nil
}

// Stop stops the agent.
func (a *Agent) Stop() {
	a.Shutdown()

	_ = a.clientConn.Close()
	_ = a.configMgr.Close()

	nodeLog.Info("agent stopped")
}

// onStopping signs out from server and quit agent.
func (a *Agent) onStopping(args interface{}) {
	a.protoMgr.doSignOut()
	nodeLog.Info("agent stop sequence completed")

	if a.options.callbacks.OnStopped != nil {
		a.options.callbacks.OnStopped()
	}
}

func (a *Agent) onRestarting(args interface{}) {
	nodeLog.Info("agent restarting authentication")

	a.MoveToState(authenticating)
}

func (a *Agent) onServicing(args interface{}) {
	nodeLog.Trace("agent servicing")
}

// onMaintaining attempts updates before starting the stream watcher.
func (a *Agent) onMaintaining(args interface{}) {
	if !a.protoMgr.doConfigOta() {
		nodeLog.Info("configuration update skipped")
	}

	if !a.protoMgr.doVersionOta() {
		nodeLog.Info("version update skipped")
	}

	a.protoMgr.enableWatcher()

	nodeLog.Info("agent maintenance completed")

	if a.options.callbacks.OnMaintained != nil {
		a.options.callbacks.OnMaintained()
	}

	a.MoveToState(servicing)
}

func (a *Agent) onAuthenticating(args interface{}) {
	if a.configMgr.NeedProvision() && !a.protoMgr.doSignUp() {
		return
	}

	// always load from config
	a.clientID = a.configMgr.GetConf().Identity

	if !a.protoMgr.doSignIn() {
		return
	}

	nodeLog.Info("agent authenticated")

	if a.options.callbacks.OnAuthenticated != nil {
		a.options.callbacks.OnAuthenticated()
	}

	a.MoveToState(maintaining)
}

func (a *Agent) onStreamMsg(msg *StreamMessage) {
	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		nodeLog.WithFields(logrus.Fields{"procedure": msg.Proc, "code": msg.Code}).Debug("dispatching stream message")
	}
	if a.options.callbacks.OnServerNasMsg != nil {
		a.options.callbacks.OnServerNasMsg(msg)
	}
}
