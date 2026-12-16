package service

import (
	"bytes"
	"encoding/json"
)

// StatusConf controls heartbeat frequency and the missed-report threshold.
type StatusConf struct {
	// Interval is measured in seconds. An explicit zero disables status export.
	Interval uint32 `json:"interval"`

	// Threshold counts missed intervals before the registry marks the service offline.
	Threshold uint32 `json:"threshold"`
}

// Status defines heartbeat info published by a service.
type Status struct {
	Name   string `json:"name"`
	Domain int    `json:"domain"`
	State  State  `json:"state"`
	Time   uint64 `json:"time"` // report timestamp in milliseconds
	Ready  bool   `json:"ready"`

	Metrics any `json:"metrics,omitempty"`

	// CheckInterval overrides the registry interval in seconds when nonzero.
	CheckInterval uint32 `json:"checkInterval,omitempty"`

	// AllowFailures overrides the number of missed heartbeats when nonzero.
	AllowFailures uint32 `json:"allowFailures,omitempty"`
}

// UnmarshalJSON preserves integer metrics when a status crosses the registry.
func (s *Status) UnmarshalJSON(data []byte) error {
	type plain Status
	return decodeNumbers(data, (*plain)(s))
}

func decodeNumbers(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return dec.Decode(dst)
}

// StatusList holds independent status snapshots for a query.
type StatusList struct {
	Services []*Status `json:"services"`
}

// Clone nested JSON maps and slices so query results cannot mutate the registry.
func (s Status) snapshot() *Status {
	s.Metrics = cloneMetrics(s.Metrics)
	return &s
}

func cloneMetrics(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[k] = cloneMetrics(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = cloneMetrics(item)
		}
		return out
	default:
		return value
	}
}
