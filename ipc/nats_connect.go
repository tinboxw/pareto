package ipc

import (
	"github.com/nats-io/nats.go"
	"github.com/sirupsen/logrus"
)

var natsLog = logrus.WithField("component", "nats")

func connectNATS(address, name string, extra ...nats.Option) (*nats.Conn, error) {
	config, err := ParseNATSURL(address)
	if err != nil {
		return nil, err
	}
	options := []nats.Option{
		nats.Name(name),
		nats.ClosedHandler(func(conn *nats.Conn) {
			id, _ := conn.GetClientID()
			natsLog.WithField("client_id", id).Info("connection closed")
		}),
		nats.DisconnectErrHandler(func(conn *nats.Conn, err error) {
			id, _ := conn.GetClientID()
			entry := natsLog.WithField("client_id", id)
			if err != nil {
				entry.WithError(err).Warn("connection lost")
			} else {
				entry.Info("disconnected")
			}
		}),
		nats.ReconnectHandler(func(conn *nats.Conn) {
			id, _ := conn.GetClientID()
			natsLog.WithField("client_id", id).Info("reconnected")
		}),
	}
	return config.Connect(append(options, extra...)...)
}

// Connect opens a client using the settings parsed from a NATS URL.
func (config NATSURL) Connect(options ...nats.Option) (*nats.Conn, error) {
	options = append(options, nats.MaxReconnects(config.maxReconnects))
	if config.Timeout != 0 {
		options = append(options, nats.Timeout(config.Timeout))
	}
	if config.reconnectWait != 0 {
		options = append(options, nats.ReconnectWait(config.reconnectWait))
	}
	if config.pingInterval != 0 {
		options = append(options, nats.PingInterval(config.pingInterval))
	}
	if config.maxPingsOut != 0 {
		options = append(options, nats.MaxPingsOutstanding(config.maxPingsOut))
	}
	return nats.Connect(config.Address, options...)
}
