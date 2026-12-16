package node

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"time"

	bolt "go.etcd.io/bbolt"
)

type confManager struct{ inst *bolt.DB }

const (
	confTable = "agentConf"
	nodeTable = "agentNodes"
	confKey   = "agentConf"
)

// Conf records the provisioned identity and its lifetime in Unix seconds.
type Conf struct {
	Identity       string `json:"identity"`
	ExpirationTime int64  `json:"expirationTime"` // current provision expiration time
	ProvisionTime  int64  `json:"provisionTime"`  // initial provision timestamp
	LastUpdateTime int64  `json:"lastUpdateTime"` // Time of the last update.
	RepeatTimes    uint32 `json:"repeatTimes"`    // number of times re-provisioned
}

// Node describes a registered node and its latest endpoint.
type Node struct {
	Identity   string `json:"identity"`
	Status     uint32 `json:"status"`
	Endpoint   string `json:"endpoint"`
	ExpireTime uint64 `json:"expireTime"` // identity expiration time, in seconds
	SignUpTime uint64 `json:"signUpTime"` // Unix microseconds.
	SignInTime uint64 `json:"signInTime"` // Unix microseconds.
	UpdateTime uint64 `json:"updateTime"` // Time of the last update.
}

// AgentConfManager stores the identity provisioned on a node.
type AgentConfManager interface {
	Close() error
	GetConf() *Conf
	SaveConf(c *Conf) error
	NeedProvision() bool
	UpdateProvision(id string, expire uint64) bool
}

// ServerConfManager stores registration records indexed by node identity.
type ServerConfManager interface {
	Close() error
	GetNode(id string) *Node
	SaveNode(n *Node) error
}

// NewAgentConfManager opens an existing database and validates the agent document.
func NewAgentConfManager(path string) AgentConfManager {
	cm := newConfManager(path)
	if cm == nil {
		return nil
	}
	// Initialize only an empty store. Leave malformed data untouched and fail startup.
	data, err := cm.queryOne(confTable, confKey)
	if err == nil && data == nil {
		err = cm.SaveConf(&Conf{})
	} else if err == nil {
		err = json.Unmarshal(data, &Conf{})
	}
	if err != nil {
		nodeLog.WithField("path", path).WithError(err).Error("node configuration load failed")
		_ = cm.Close()
		return nil
	}
	return cm
}

// NewServerConfManager opens an existing node database.
func NewServerConfManager(path string) ServerConfManager {
	cm := newConfManager(path)
	if cm == nil {
		return nil
	}
	return cm
}

func newConfManager(path string) *confManager {
	if _, err := os.Stat(path); err != nil {
		nodeLog.WithField("path", path).WithError(err).Error("configuration database stat failed")
		return nil
	}
	db, err := bolt.Open(path, 0644, &bolt.Options{Timeout: 10 * time.Second})
	if err != nil {
		nodeLog.WithField("path", path).WithError(err).Error("configuration database open failed")
		return nil
	}
	return &confManager{inst: db}
}

// NeedProvision reports whether the identity is missing or expired.
func (s *confManager) NeedProvision() bool {
	c := s.GetConf()
	if c.Identity == "" {
		return true
	}

	if time.Now().Unix() >= c.ExpirationTime {
		nodeLog.Info("identity expired, provisioning required")
		return true
	}

	return false
}

// UpdateProvision records a new identity while retaining the first provisioning time.
func (s *confManager) UpdateProvision(id string, expire uint64) bool {
	conf := s.GetConf()
	conf.Identity = id
	conf.ExpirationTime = int64(expire)
	conf.LastUpdateTime = time.Now().Unix()
	conf.RepeatTimes++

	if conf.ProvisionTime == 0 {
		conf.ProvisionTime = conf.LastUpdateTime
	}

	return s.SaveConf(conf) == nil
}

// GetConf reads the agent configuration, returning nil on failure.
func (s *confManager) GetConf() *Conf {
	b, e := s.queryOne(confTable, confKey)
	if e != nil {
		nodeLog.WithField("key", confKey).WithError(e).Error("configuration lookup failed")
		return nil
	}

	if b == nil {
		nodeLog.WithField("key", confKey).Info("configuration not found")
		return nil
	}

	c := &Conf{}
	if e = json.Unmarshal(b, c); e != nil {
		nodeLog.WithField("key", confKey).WithError(e).Error("configuration decode failed")
		return nil
	}

	return c
}

// SaveConf persists the agent configuration.
func (s *confManager) SaveConf(c *Conf) error {
	b, _ := json.Marshal(c)

	return s.upsert(confTable, confKey, b)
}

// GetNode looks up a node by identity, returning nil on failure.
func (s *confManager) GetNode(id string) *Node {
	b, e := s.queryOne(nodeTable, id)
	if e != nil {
		nodeLog.WithField("client_id", id).WithError(e).Error("node lookup failed")
		return nil
	}

	if b == nil {
		nodeLog.WithField("client_id", id).Info("node not found")
		return nil
	}

	n := &Node{}
	if e = json.Unmarshal(b, n); e != nil {
		nodeLog.WithField("client_id", id).WithError(e).Error("node record decode failed")
		return nil
	}

	return n
}

// SaveNode stores a node under its identity.
func (s *confManager) SaveNode(n *Node) error {
	b, _ := json.Marshal(n)

	return s.upsert(nodeTable, n.Identity, b)
}

// Close releases the database handle.
func (s *confManager) Close() error { return s.inst.Close() }

func (s *confManager) upsert(table string, key string, value []byte) error {
	return s.inst.Update(func(tx *bolt.Tx) error {
		b, e := tx.CreateBucketIfNotExists([]byte(table))
		if e != nil {
			return fmt.Errorf("create table failed: %s", e)
		}

		return b.Put([]byte(key), value)
	})
}

func (s *confManager) queryOne(table string, key string) ([]byte, error) {
	var value []byte
	err := s.inst.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(table))
		if b == nil {
			return nil
		}
		value = bytes.Clone(b.Get([]byte(key)))
		return nil
	})

	return value, err
}
