package ipc

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// NATSURL contains the server addresses and connection settings from a registry URL.
type NATSURL struct {
	Address string
	Timeout time.Duration

	reconnectWait time.Duration
	pingInterval  time.Duration
	maxReconnects int
	maxPingsOut   int
}

// ParseNATSURL extracts Pareto's options before passing the addresses to NATS.
// Options in a server list apply to the entire connection.
func ParseNATSURL(address string) (NATSURL, error) {
	config := NATSURL{Address: address, maxReconnects: -1}
	if !strings.Contains(address, "?") {
		return config, nil
	}
	seen := make(map[string]bool)
	servers := strings.Split(address, ",")
	for i, server := range servers {
		if !strings.Contains(server, "?") {
			continue
		}
		endpoint, err := url.Parse(strings.TrimSpace(server))
		if err != nil {
			return NATSURL{}, errors.New("invalid NATS URL")
		}
		params, err := url.ParseQuery(endpoint.RawQuery)
		if err != nil {
			return NATSURL{}, errors.New("invalid NATS URL query")
		}
		paramCount := len(params)
		if err := config.takeOptions(params, seen); err != nil {
			return NATSURL{}, err
		}
		if len(params) == paramCount {
			continue
		}
		endpoint.RawQuery = params.Encode()
		endpoint.ForceQuery = false
		servers[i] = endpoint.String()
	}
	config.Address = strings.Join(servers, ",")
	return config, nil
}

// Consume only Pareto options. Preserve transport-specific query parameters.
// Explicit counts can be zero or -1, so compare against previously seen keys.
func (c *NATSURL) takeOptions(params url.Values, seen map[string]bool) error {
	for name, values := range params {
		var duration *time.Duration
		var count *int
		minimum := 1
		switch name {
		case "timeout":
			duration = &c.Timeout
		case "reconnect_wait":
			duration = &c.reconnectWait
		case "ping_interval":
			duration = &c.pingInterval
		case "max_reconnects":
			count, minimum = &c.maxReconnects, -1
		case "max_pings_out":
			count = &c.maxPingsOut
		default:
			continue
		}
		if len(values) != 1 {
			return fmt.Errorf("NATS %s must appear once per server URL", name)
		}
		if duration != nil {
			value, err := time.ParseDuration(values[0])
			if err != nil || value <= 0 {
				return fmt.Errorf("NATS %s must be a positive duration, such as 5s", name)
			}
			if seen[name] && *duration != value {
				return fmt.Errorf("NATS server URLs must use the same %s", name)
			}
			*duration = value
		} else {
			value, err := strconv.Atoi(values[0])
			if err != nil || value < minimum {
				return fmt.Errorf("NATS %s must be an integer greater than or equal to %d", name, minimum)
			}
			if seen[name] && *count != value {
				return fmt.Errorf("NATS server URLs must use the same %s", name)
			}
			*count = value
		}
		seen[name] = true
		params.Del(name)
	}
	return nil
}
