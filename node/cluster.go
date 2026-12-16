package node

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/rpc"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
)

// RaftRole identifies the current election role.
type RaftRole string

// Roles used by the consensus loop.
const (
	RaftRoleLeader    RaftRole = "leader"
	RaftRoleCandidate RaftRole = "candidate"
	RaftRoleFollower  RaftRole = "follower"
)

// VoteReq identifies the candidate asking a peer for its vote.
type VoteReq struct {
	Term         uint64 `json:"term"`         // candidate’s term
	CandidateID  string `json:"candidateId"`  // candidate id requesting vote
	LastLogIndex uint64 `json:"lastLogIndex"` // index of candidate’s last log entry (§5.4)
	LastLogTerm  uint64 `json:"lastLogTerm"`  // term of candidate’s last log entry (§5.4)
}

// VoteRsp reports the current term and vote decision.
type VoteRsp struct {
	Term        uint64 `json:"term"`        // currentTerm, for candidate to update itself
	VoteGranted bool   `json:"voteGranted"` // true means candidate received vote
}

// AppendReq carries log entries or a leader heartbeat.
type AppendReq struct {
	Term         uint64        // leader’s term
	LeaderID     string        // leader id so follower can redirect clients
	PrevLogIndex uint64        // index of log entry immediately preceding new ones
	PrevLogTerm  uint64        // term of prevLogIndex entry
	Entries      []interface{} // log entries to store (empty for heartbeat; may send more than one for efficiency)
	LeaderCommit uint64        // leader’s commitIndex
}

// AppendRsp describes the result of an append request.
type AppendRsp struct {
	Term    uint64 // currentTerm, for leader to update itself
	Success bool   // true if follower contained entry matching prevLogIndex and prevLogTerm
}

// State holds persistent and volatile Raft state.
type State struct {
	CurrentTerm uint64        `json:"currentTerm"` // Highest term observed.
	VotedFor    string        `json:"votedFor"`
	Log         []interface{} `json:"log"`
	CommitIndex uint64        `json:"commitIndex"`
	LastApplied uint64        `json:"lastApplied"`
	// NextIndex and MatchIndex track replication progress for each peer.
	NextIndex  []uint64 `json:"nextIndex"`
	MatchIndex []uint64 `json:"matchIndex"`
}

// ReplicationService defines log-replication-related operations.
type ReplicationService interface {
	AppendEntries(req *AppendReq, rsp *AppendRsp) error
}

// ElectionService defines leader-election-related operations.
type ElectionService interface {
	RequestVote(req *VoteReq, rsp *VoteRsp) error
	IncrementTerm()
	VoteForMySelf()
	BroadcastVote()
	WinTheElection() bool
}

// RaftService defines services a raft-based cluster should expose
type RaftService interface {
	ReplicationService
	ElectionService
}

type consensus struct {
	node  *ClusterNode // ref to node owner
	mutex sync.Mutex
	role  RaftRole
	quit  chan bool

	interval  uint64 // heartbeat interval in milliseconds
	aliveTime uint64 // latest aliveness update time
	duration  uint64 // duration to wait before start an election

	roleServices map[RaftRole]func() bool

	// valid iff this node becomes the leader
	replicator *replicator
}

func newConsensus(node *ClusterNode) *consensus {
	var defaultDuration uint64 = 5
	c := &consensus{
		node:         node,
		role:         RaftRoleFollower,
		roleServices: make(map[RaftRole]func() bool),
		quit:         make(chan bool),
		interval:     defaultDuration,
		aliveTime:    0,
		duration:     2 * defaultDuration,
	}

	c.roleServices[RaftRoleFollower] = c.runFollowerLoop
	c.roleServices[RaftRoleCandidate] = c.runCandidateLoop
	c.roleServices[RaftRoleLeader] = c.runLeaderLoop

	return c
}

// RequestVote reports that this node does not implement vote handling.
func (c *consensus) RequestVote(req *VoteReq, rsp *VoteRsp) error {
	return errors.ErrUnsupported
}

// AppendEntries reports that this node does not implement replication.
func (c *consensus) AppendEntries(req *AppendReq, rsp *AppendRsp) error {
	return errors.ErrUnsupported
}

// IncrementTerm is reserved for advancing the election term.
func (c *consensus) IncrementTerm() {
}

// VoteForMySelf is reserved for recording the local vote.
func (c *consensus) VoteForMySelf() {
}

// BroadcastVote broadcasts vote request to known peers.
func (c *consensus) BroadcastVote() {
	for _, peer := range c.node.peers {
		// rpcCall records the endpoint and method on failure. No vote is counted here.
		go c.rpcCall(peer.address, "ElectionService.RequestVote", &VoteReq{CandidateID: c.node.id})
	}
}

// WinTheElection currently assumes a successful election.
func (c *consensus) WinTheElection() bool {
	return true
}

func (c *consensus) rpcCall(ep string, name string, req interface{}) (interface{}, error) {
	conn, err := rpc.DialHTTP("tcp", ep)
	if err != nil {
		nodeLog.WithFields(logrus.Fields{"endpoint": ep, "method": name}).WithError(err).Error("RPC connection failed")
		return nil, err
	}

	defer conn.Close()

	var rsp interface{}
	err = conn.Call(name, req, rsp)
	if err != nil {
		nodeLog.WithFields(logrus.Fields{"endpoint": ep, "method": name}).WithError(err).Error("RPC call failed")
		return nil, err
	}

	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		nodeLog.WithFields(logrus.Fields{"endpoint": ep, "method": name}).Debug("RPC reply received")
	}

	return rsp, nil
}

func (c *consensus) become(role RaftRole) {
	c.mutex.Lock()
	previous := c.role
	c.role = role
	c.mutex.Unlock()
	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		nodeLog.WithFields(logrus.Fields{"from": previous, "to": role}).Debug("cluster role changed")
	}
}

// RaftRole identifies the current election role.
func (c *consensus) getRole() RaftRole {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return c.role
}

func (c *consensus) aliveTimeout() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	return box.TimeNowMs()-c.aliveTime > c.duration
}

func (c *consensus) stop() {
	// close to quit all loops selects on channel
	close(c.quit)
}

func (c *consensus) run() {
	for {

		role := c.getRole()
		if logrus.IsLevelEnabled(logrus.DebugLevel) {
			nodeLog.WithField("role", role).Debug("cluster role selected")
		}

		if !c.roleServices[role]() {
			nodeLog.Info("consensus manager stopped")
			break
		}
	}
}

func (c *consensus) runCandidateLoop() bool {
	duration := time.Duration(150+rand.Intn(150)) * time.Millisecond
	t := time.NewTimer(duration)

	for {
		if c.WinTheElection() {
			c.become(RaftRoleLeader)
			t.Stop()
		}

		select {
		case <-c.quit:
			nodeLog.Info("candidate loop stopped")
			return false
		case <-t.C:
			if c.getRole() != RaftRoleCandidate {
				nodeLog.Info("candidate loop skipped after role change")
				return true
			}

			c.IncrementTerm()
			c.VoteForMySelf()
			c.BroadcastVote()

			t.Reset(duration)
		}
	}
}

func (c *consensus) runLeaderLoop() bool {
	return false
}

func (c *consensus) runFollowerLoop() bool {
	t := time.NewTimer(time.Duration(c.interval) * time.Millisecond)

	for {
		select {
		case <-c.quit:
			nodeLog.Info("follower loop stopped")
			return false
		case <-t.C:
			if c.getRole() != RaftRoleFollower {
				nodeLog.Info("follower loop skipped after role change")
				return true
			}

			if c.aliveTimeout() {
				nodeLog.Warn("heartbeat timed out, starting election")
				c.become(RaftRoleCandidate)
			}

			t.Reset(time.Duration(c.interval) * time.Millisecond)
		}
	}
}

type replicator struct {
}

type rpcServer struct {
	network  string      // network type to listen on
	endpoint string      // endpoint address to listen
	service  RaftService // rpc services to register
}

func newRPCServer(ep string, service RaftService) *rpcServer {
	return &rpcServer{
		network:  "tcp",
		endpoint: ep,
		service:  service,
	}
}

func (s *rpcServer) run() {
	err := rpc.Register(s.service)
	if err != nil {
		nodeLog.WithError(err).Fatal("RPC server registration failed")
	}

	rpc.HandleHTTP()

	lis, err := net.Listen(s.network, s.endpoint)
	if err != nil {
		nodeLog.WithField("endpoint", s.endpoint).WithError(err).Fatal("RPC server listen failed")
	}

	if err := http.Serve(lis, nil); err != nil {
		nodeLog.WithField("endpoint", s.endpoint).WithError(err).Fatal("RPC server failed")
	}
}

// Peer holds the RPC address and contact state of a cluster member.
type Peer struct {
	synced  bool   // Whether the peer has been contacted.
	address string // rpc endpoint of a peer
}

// ClusterNode holds the local consensus state and known peers.
type ClusterNode struct {
	// basic rpc service
	rpcServer *rpcServer

	// consensus manager of this node
	consensus *consensus

	// Initial peers include the local node.
	peers map[string]*Peer

	// identity of this node
	id string
}

func newClusterNode() *ClusterNode {
	n := &ClusterNode{}
	n.consensus = newConsensus(n)
	n.rpcServer = newRPCServer(":33785", n.consensus)

	return n
}

func (p *ClusterNode) running() bool {
	return false
}

// start consensus manager
func (p *ClusterNode) run() error {
	if p.running() {
		return fmt.Errorf("server is running")
	}

	go p.rpcServer.run()

	go p.consensus.run()

	return nil
}
