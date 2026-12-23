package transport

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// TLSConfig selects certificate files or inline PEM credentials for MQTT.
type TLSConfig struct {
	CAFile         string `json:"caFile"`
	ClientCertFile string `json:"clientCertFile"`
	ClientKeyFile  string `json:"clientKeyFile"`
	ServerName     string `json:"serverName"`
	CA             string `json:"ca,omitempty"`
	ClientCert     string `json:"clientCert,omitempty"`
	ClientKey      string `json:"clientKey,omitempty"`
}

// MQTTConfig specifies the broker, client identity and asynchronous error handler.
type MQTTConfig struct {
	URL, ClientID string
	TLS           TLSConfig
	OnError       func(error)
}

type mqttSubscription struct {
	qos     byte
	handler func(Message)
}

// MQTT manages one active MQTT 5 session and restores subscriptions on reconnect.
type MQTT struct {
	// Publish only after all subscriptions are acknowledged. Never buffer requests across sessions.
	online         atomic.Pointer[mqttSession]
	mu             sync.Mutex
	subs           map[string]mqttSubscription
	wildcards      []string // Lazily rebuilt under mu after the subscriptions change.
	readyObservers map[chan struct{}]struct{}
	ctx            context.Context
	cancel         context.CancelFunc
	stopped        chan struct{}
	dispatch       mqttDispatch
}

// Validate checks the URL and local credentials without connecting.
func (cfg MQTTConfig) Validate() error {
	_, _, err := cfg.connection()
	return err
}

func (cfg MQTTConfig) connection() (*url.URL, *tls.Config, error) {
	broker, err := url.Parse(cfg.URL)
	if err != nil || broker.Hostname() == "" || cfg.ClientID == "" {
		return nil, nil, errors.New("MQTT requires a broker URL and client ID")
	}
	if port := broker.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return nil, nil, errors.New("invalid MQTT broker port")
		}
	} else {
		port = "1883"
		if broker.Scheme != "tcp" {
			port = "8883"
		}
		broker.Host = net.JoinHostPort(broker.Hostname(), port)
	}
	tlsConfig, err := cfg.TLS.forBroker(broker)
	return broker, tlsConfig, err
}

// OpenMQTT establishes a new MQTT 5 session. The context bounds the initial dial.
func OpenMQTT(ctx context.Context, cfg MQTTConfig) (*MQTT, error) {
	broker, tlsConfig, err := cfg.connection()
	if err != nil {
		return nil, err
	}
	lifetime, cancel := context.WithCancel(context.Background())
	c := &MQTT{ctx: lifetime, cancel: cancel, stopped: make(chan struct{}), subs: make(map[string]mqttSubscription)}
	dial := func(ctx context.Context) (*mqttSession, error) {
		return c.connect(ctx, broker, tlsConfig, cfg.ClientID, cfg.OnError)
	}
	c.startDispatch(cfg.OnError)
	client, err := dial(ctx)
	if err != nil {
		cancel()
		c.dispatch.workers.Wait()
		return nil, err
	}
	c.online.Store(client)
	go c.maintain(client, dial, cfg.OnError)
	return c, nil
}

// Close stops reconnection and waits for delivery workers to exit.
func (c *MQTT) Close() {
	c.cancel()
	<-c.stopped
	c.dispatch.workers.Wait()
}

// Publish sends on the current session or fails if subscriptions are not ready.
func (c *MQTT) Publish(ctx context.Context, message Publication) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	client := c.online.Load()
	if client == nil || c.ctx.Err() != nil {
		return ErrMQTTNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return client.Publish(ctx, message)
}

// ErrMQTTNotReady indicates that the session cannot accept publications or subscriptions.
var ErrMQTTNotReady = errors.New("MQTT subscriptions are not ready")

// Subscribe registers a batch of disjoint topic filters and returns a single cancellation function.
func (c *MQTT) Subscribe(ctx context.Context, topics map[string]byte, handler func(Message)) (Unsubscribe, error) {
	if err := validate(topics, "#\x00", handler); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	client := c.online.Load()
	if client == nil || c.ctx.Err() != nil {
		return nil, ErrMQTTNotReady
	}
	addresses, err := c.checkFilters(topics)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := subscribeMQTT(ctx, client, topics); err != nil {
		return nil, withCleanup(err, unsubscribeMQTT(context.Background(), client, addresses))
	}
	c.wildcards = nil
	for address, qos := range topics {
		c.subs[address] = mqttSubscription{qos, handler}
	}
	return onceStop(func(ctx context.Context) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.wildcards = nil
		for _, address := range addresses {
			delete(c.subs, address)
		}
		if current := c.online.Load(); current != nil {
			return unsubscribeMQTT(ctx, current, addresses)
		}
		return nil
	}), nil
}

func unsubscribeMQTT(ctx context.Context, client *mqttSession, addresses []string) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return client.Unsubscribe(ctx, addresses)
}

func subscribeMQTT(ctx context.Context, client *mqttSession, topics map[string]byte) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return client.Subscribe(ctx, topics)
}

// SessionDone closes when the current connection ends. It returns nil until subscriptions are ready.
func (c *MQTT) SessionDone() <-chan struct{} {
	if client := c.online.Load(); client != nil {
		return client.Done()
	}
	return nil
}

// ReadyEvents coalesces notifications for the initial connection and successful restores.
func (c *MQTT) ReadyEvents() (<-chan struct{}, func()) {
	events := make(chan struct{}, 1)
	c.mu.Lock()
	if c.readyObservers == nil {
		c.readyObservers = make(map[chan struct{}]struct{})
	}
	c.readyObservers[events] = struct{}{}
	if c.online.Load() != nil && c.ctx.Err() == nil {
		events <- struct{}{}
	}
	c.mu.Unlock()
	return events, func() {
		c.mu.Lock()
		delete(c.readyObservers, events)
		c.mu.Unlock()
	}
}

// Reject overlaps within the batch and with existing filters to keep delivery unambiguous.
func (c *MQTT) checkFilters(topics map[string]byte) ([]string, error) {
	addresses := make([]string, 0, len(topics))
	for filter := range topics {
		for _, level := range strings.Split(filter, "/") {
			if strings.Contains(level, "+") && level != "+" {
				return nil, fmt.Errorf("invalid MQTT filter %q", filter)
			}
		}
		for other := range c.subs {
			if overlapMQTT(filter, other) {
				return nil, fmt.Errorf("overlapping MQTT filters %q and %q", filter, other)
			}
		}
		for _, other := range addresses {
			if overlapMQTT(filter, other) {
				return nil, fmt.Errorf("overlapping MQTT filters %q and %q", filter, other)
			}
		}
		addresses = append(addresses, filter)
	}
	return addresses, nil
}

// A leading MQTT wildcard does not match a system topic beginning with $.
func overlapMQTT(filter, topic string) bool {
	if (strings.HasPrefix(filter, "$") && strings.HasPrefix(topic, "+")) || (strings.HasPrefix(topic, "$") && strings.HasPrefix(filter, "+")) {
		return false
	}
	for {
		level, nextFilter, moreFilter := strings.Cut(filter, "/")
		actual, nextTopic, moreTopic := strings.Cut(topic, "/")
		if (level != "+" && actual != "+" && level != actual) || moreFilter != moreTopic {
			return false
		}
		if !moreFilter {
			return true
		}
		filter, topic = nextFilter, nextTopic
	}
}

func (cfg TLSConfig) forBroker(broker *url.URL) (*tls.Config, error) {
	switch broker.Scheme {
	case "tcp":
		if cfg != (TLSConfig{}) {
			return nil, errors.New("MQTT TLS requires ssl:// or mqtts://")
		}
		return nil, nil
	case "ssl", "mqtts":
	default:
		return nil, errors.New("MQTT URL must use tcp://, ssl:// or mqtts://")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
	if config.ServerName == "" {
		config.ServerName = broker.Hostname()
	}
	if cfg.CA != "" && cfg.CAFile != "" {
		return nil, errors.New("choose ca or caFile for MQTT TLS")
	}
	if cfg.CA != "" || cfg.CAFile != "" {
		pem := []byte(cfg.CA)
		if cfg.CAFile != "" {
			var err error
			pem, err = os.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("read MQTT CA: %w", err)
			}
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("MQTT CA has no valid certificates")
		}
	}
	inline := cfg.ClientCert != "" || cfg.ClientKey != ""
	files := cfg.ClientCertFile != "" || cfg.ClientKeyFile != ""
	var cert tls.Certificate
	var err error
	switch {
	case inline && files:
		return nil, errors.New("choose inline or file MQTT client credentials")
	case inline:
		cert, err = tls.X509KeyPair([]byte(cfg.ClientCert), []byte(cfg.ClientKey))
	case files:
		cert, err = tls.LoadX509KeyPair(cfg.ClientCertFile, cfg.ClientKeyFile)
	}
	if err != nil {
		return nil, fmt.Errorf("load MQTT certificate and key: %w", err)
	}
	if inline || files {
		config.Certificates = []tls.Certificate{cert}
	}
	return config, nil
}
