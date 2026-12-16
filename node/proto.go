package node

import (
	"context"
	"io"
	"time"

	"github.com/golang/protobuf/ptypes/empty"
	"github.com/sirupsen/logrus"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/zourva/pareto/box"
	"github.com/zourva/pareto/endec"
	"github.com/zourva/pareto/res"
	"github.com/zourva/pareto/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// AgentProto manages client calls and the S1 message stream.
type AgentProto struct {
	upper  *Agent
	lower  S1ServiceClient
	stream S1Service_StreamTransferClient
}

// NewAgentProto binds the node to a generated S1 client.
func NewAgentProto(upper *Agent, lower S1ServiceClient) *AgentProto {
	return &AgentProto{
		upper: upper,
		lower: lower,
	}
}

func (a *AgentProto) getContextPiggybacked() context.Context {
	md := metadata.New(map[string]string{string(clientKeyID): a.upper.clientID})
	return metadata.NewOutgoingContext(context.Background(), md)
}

// sign up & update provision info
func (a *AgentProto) doSignUp() bool {
	id := box.CPUID()
	timestamp := box.TimeNowUs()
	key := getAgentAuthKey(AES, id, getCipherKey(AES), timestamp)
	if key == nil {
		return false
	}

	// sign up
	rsp, err := a.lower.SignUp(context.Background(), &SignUpReq{
		Alg:       AES,
		Hid:       id,
		Key:       endec.Base64(key),
		Timestamp: timestamp,
	})

	if err != nil {
		nodeLog.WithError(err).Error("agent sign-up failed")
		return false
	}

	nodeLog.Debug("sign-up reply received")

	// Provisioning currently trusts the reply from the configured server.
	if !a.upper.configMgr.UpdateProvision(rsp.Id, rsp.Expire) {
		nodeLog.Error("agent provisioning update failed")
		return false
	}

	return true
}

func (a *AgentProto) doSignIn() bool {
	_, err := a.lower.SignIn(a.getContextPiggybacked(), &SignInReq{})
	if err != nil {
		nodeLog.WithError(err).Error("agent sign-in failed")
		return false
	}

	nodeLog.Debug("sign-in reply received")

	return true
}

func (a *AgentProto) doConfigOta() bool {
	return false
}

func (a *AgentProto) doVersionOta() bool {
	return false
}

func (a *AgentProto) doSignOut() bool {
	_, err := a.lower.SignOut(a.getContextPiggybacked(), &SignOutReq{})
	if err != nil {
		nodeLog.WithError(err).Error("agent sign-out failed")
		return false
	}

	nodeLog.Debug("sign-out reply received")

	return true
}

// enableWatcher enables agent protocol stack to accept server-initiated commands.
func (a *AgentProto) enableWatcher() bool {
	stream, err := a.lower.StreamTransfer(a.getContextPiggybacked())
	if err != nil {
		nodeLog.WithError(err).Error("agent stream creation failed")
		return false
	}

	a.stream = stream

	req := &StreamMessage{
		Proc: Procedure_Initiate,
		Code: ErrorCode_Success,
	}

	if err := a.stream.Send(req); err != nil {
		nodeLog.WithError(err).Error("agent stream initiation failed")
		return false
	}

	// recv and callback
	go func() {
		for {
			msg := a.recvStream()
			if msg == nil {
				return
			}

			a.upper.onStreamMsg(msg)
		}
	}()

	nodeLog.Info("agent watcher registered")

	return true
}

func (a *AgentProto) recvStream() *StreamMessage {
	msg, err := a.stream.Recv()
	if err == io.EOF {
		nodeLog.Info("agent stream closed")
		return nil
	}

	if status.Code(err) == codes.Canceled {
		nodeLog.Info("agent stream canceled")
		return nil
	}

	if err != nil {
		nodeLog.WithError(err).Warn("agent stream receive failed")
		nodeLog.Info("restarting to restore stream")
		a.upper.MoveToState(restarting)
		return nil
	}

	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		nodeLog.WithFields(logrus.Fields{"procedure": msg.Proc, "code": msg.Code}).Debug("agent stream message received")
	}

	return msg
}

type streamProcHandler func(S1Service_StreamTransferServer, *StreamMessage) (*StreamMessage, error)

// ServerProto defines the process and function entity of
// server side of the S1 interface.
type ServerProto struct {
	upper    *Server
	handlers map[Procedure]streamProcHandler
}

// NewServerProto registers the supported S1 stream procedures.
func NewServerProto(upper *Server) *ServerProto {
	s := &ServerProto{
		upper:    upper,
		handlers: make(map[Procedure]streamProcHandler),
	}

	s.handlers[Procedure_Initiate] = s.onReady

	return s
}

func (s *ServerProto) getClientID(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if ids := md.Get(string(clientKeyID)); ok && len(ids) > 0 {
		return ids[0]
	}

	return emptyString
}

// validate checks the client ID supplied in gRPC metadata.
func (s *ServerProto) validate(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return emptyString, status.Errorf(codes.Code(ErrorCode_IntegrityError), "metadata is not provided")
	}

	ids := md.Get(string(clientKeyID))
	if len(ids) == 0 || ids[0] == "" {
		return emptyString, status.Errorf(codes.Code(ErrorCode_IntegrityError), "metadata is invalid")
	}

	return ids[0], nil
}

// SignUp assigns an identity or reuses the identity bound to this connection.
func (s *ServerProto) SignUp(ctx context.Context, req *SignUpReq) (*SignUpRsp, error) {
	nodeLog.Trace("sign-up request received")

	// Client identity verification is not implemented here.

	key := connectionKey(ctx)
	existing, ok := s.upper.ssnMgr.identity(key)
	if !ok {
		nodeLog.WithField("method", "SignUp").Error("session not found")
		return nil, status.Error(codes.Code(ErrorCode_IllegalState), "illegal state: connection lost")
	}

	// for new client
	id := uuid.UUID()
	expire := uint64(time.Now().Unix() + 7*24*3600)

	// duplicate SignUp
	if existing != "" {
		id = existing
		node := s.upper.confMgr.GetNode(id)
		if node != nil {
			expire = node.ExpireTime
		}

		nodeLog.WithField("client_id", existing).Info("duplicate sign-up")
	}

	// session creation phase II
	s.upper.ssnMgr.bind(key, id)
	nodeLog.WithFields(logrus.Fields{"remote": key.RemoteAddr, "client_id": id}).Info("session bound")

	serverKey := getServerAuthKey(AES, id, req.Hid, getCipherKey(AES), req.Timestamp, expire)

	_ = s.upper.confMgr.SaveNode(&Node{
		Identity:   id,
		Endpoint:   key.RemoteAddr.String(),
		ExpireTime: expire,
		SignUpTime: box.TimeNowUs(),
		UpdateTime: box.TimeNowUs(),
	})

	return &SignUpRsp{
		Alg:    AES,
		Id:     id,
		Key:    endec.Base64(serverKey),
		Expire: expire,
	}, nil
}

// SignIn associates a provisioned client with the connection.
func (s *ServerProto) SignIn(ctx context.Context, req *SignInReq) (*SignInRsp, error) {
	nodeLog.Trace("sign-in request received")

	key := connectionKey(ctx)
	existing, ok := s.upper.ssnMgr.identity(key)
	if !ok {
		nodeLog.WithField("method", "SignIn").Error("session not found")
		return nil, status.Error(codes.Code(ErrorCode_IllegalState), "illegal state: connection lost")
	}

	// A previous SignUp or SignIn already bound the client to this connection.
	if existing != "" {
		nodeLog.WithField("client_id", existing).Info("duplicate sign-in ignored")
		return &SignInRsp{}, nil
	}

	// load, update and write back node info
	id, err := s.validate(ctx)
	if err != nil {
		nodeLog.WithError(err).Error("sign-in metadata validation failed")
		return nil, err
	}

	s.upper.ssnMgr.bind(key, id)

	node := s.upper.confMgr.GetNode(id)
	if node == nil {
		nodeLog.WithField("client_id", id).Error("sign-in rejected, node unavailable")
		return nil, status.Errorf(codes.Code(ErrorCode_NotFound), "node is not found")
	}

	node.Status = 1
	node.Endpoint = key.RemoteAddr.String()
	node.SignInTime = box.TimeNowUs()
	node.UpdateTime = node.SignInTime

	_ = s.upper.confMgr.SaveNode(node)

	if s.upper.options.hooks.OnNodeJoin != nil {
		s.upper.options.hooks.OnNodeJoin(node)
	}

	// notify subscribers
	data, _ := msgpack.Marshal(node)
	_ = s.upper.Notify(res.NodeJoin, data)

	return &SignInRsp{}, nil
}

// SignOut marks a known node offline and acknowledges unknown sessions.
func (s *ServerProto) SignOut(ctx context.Context, req *SignOutReq) (*SignOutRsp, error) {
	nodeLog.Trace("sign-out request received")

	if id, ok := s.upper.ssnMgr.identity(connectionKey(ctx)); ok {
		node := s.upper.confMgr.GetNode(id)
		if node != nil {
			node.Status = 0
			node.UpdateTime = node.SignInTime
			_ = s.upper.confMgr.SaveNode(node)

			// notify subscribers
			data, _ := msgpack.Marshal(node)
			_ = s.upper.Notify(res.NodeLeave, data)
		}
	}

	return &SignOutRsp{}, nil
}

// Report returns an unimplemented status.
func (s *ServerProto) Report(ctx context.Context, req *ReportStatusReq) (*empty.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "method not implemented")
}

// Config returns an unimplemented status.
func (s *ServerProto) Config(ctx context.Context, req *GetConfigReq) (*GetConfigRsp, error) {
	return nil, status.Error(codes.Unimplemented, "method not implemented")
}

// StreamTransfer dispatches incoming procedures and sends any replies on the same stream.
func (s *ServerProto) StreamTransfer(server S1Service_StreamTransferServer) error {
	for {
		msg, err := server.Recv()
		if err == io.EOF {
			nodeLog.Info("server stream closed")
			return nil
		}

		if status.Code(err) == codes.Canceled {
			nodeLog.Info("server stream canceled")
			return nil
		}

		if err != nil {
			nodeLog.WithError(err).Error("server stream receive failed")
			return err
		}

		if logrus.IsLevelEnabled(logrus.TraceLevel) {
			nodeLog.WithFields(logrus.Fields{"procedure": msg.Proc, "code": msg.Code}).Trace("server stream message received")
		}

		cb, exist := s.handlers[msg.Proc]
		if !exist {
			nodeLog.WithField("procedure", msg.Proc).Error("unknown stream procedure")
			return status.Errorf(codes.Code(ErrorCode_NotFound), "unknown stream procedure")
		}

		reply, err := cb(server, msg)
		if err != nil {
			return status.Errorf(codes.Code(ErrorCode_InternalError), err.Error())
		}

		// send reply if any
		if reply != nil {
			if err = server.Send(reply); err != nil {
				nodeLog.WithField("procedure", msg.Proc).WithError(err).Error("stream reply failed")
				return err
			}

			if logrus.IsLevelEnabled(logrus.TraceLevel) {
				nodeLog.WithFields(logrus.Fields{"procedure": reply.Proc, "code": reply.Code}).Trace("stream reply sent")
			}
		}
	}
}

func (s *ServerProto) onReady(server S1Service_StreamTransferServer, msg *StreamMessage) (*StreamMessage, error) {
	if msg.Proc == Procedure_Initiate {
		nodeLog.WithField("client_id", s.getClientID(server.Context())).Info("installing stream watcher")

		if err := s.upper.ssnMgr.updateStream(server); err != nil {
			nodeLog.WithField("procedure", msg.Proc).WithError(err).Error("session stream update failed")
			return nil, status.Errorf(codes.Code(ErrorCode_InternalError), "update stream failed")
		}

		return nil, nil
	}

	nodeLog.WithField("procedure", msg.Proc).Error("unsupported stream procedure")
	return nil, status.Errorf(codes.Code(ErrorCode_UnSupported),
		"unsupported procedure %s", msg.Proc.String())
}
