package ipc

import (
	"errors"

	"github.com/sirupsen/logrus"
)

var ipcLog = logrus.WithField("component", "ipc")

// Messager combines the configured event and RPC transports.
type Messager struct {
	Bus
	RPC
}

// MessagerConf selects one or both messaging patterns.
type MessagerConf struct {
	BusConf *BusConf
	RpcConf *RPCConf
}

// NewMessager opens only configured transports and releases them on partial failure.
func NewMessager(conf *MessagerConf) (*Messager, error) {
	if conf == nil || (conf.BusConf == nil && conf.RpcConf == nil) {
		err := errors.New("empty messager configuration")
		ipcLog.WithError(err).Error("messager creation failed")
		return nil, err
	}
	m := new(Messager)
	var err error
	if bus := conf.BusConf; bus != nil {
		entry := ipcLog.WithFields(logrus.Fields{"name": bus.Name, "type": bus.Type})
		if m.Bus, err = NewBus(bus); err != nil {
			entry.WithError(err).Error("bus creation failed")
			return nil, err
		}
		entry.Info("bus created")
	}
	if rpc := conf.RpcConf; rpc != nil {
		entry := ipcLog.WithFields(logrus.Fields{"name": rpc.Name, "type": rpc.Type})
		if m.RPC, err = NewRPC(rpc); err != nil {
			m.Close()
			entry.WithError(err).Error("RPC creation failed")
			return nil, err
		}
		entry.Info("RPC created")
	}
	ipcLog.WithFields(logrus.Fields{"bus": m.Bus != nil, "rpc": m.RPC != nil}).Info("messager created")
	return m, nil
}

// IsClosed reports whether any configured transport reports a permanent close.
// A disconnected NATS client can still reconnect.
func (m *Messager) IsClosed() bool {
	type endpoint interface{ IsClosed() bool }
	bus, _ := m.Bus.(endpoint)
	rpc, _ := m.RPC.(endpoint)
	return (bus != nil && bus.IsClosed()) || (rpc != nil && rpc.IsClosed())
}

// Close releases all transports opened by this endpoint.
func (m *Messager) Close() {
	if m.Bus != nil {
		m.Bus.Close()
	}
	if m.RPC != nil {
		m.RPC.Close()
	}
}
