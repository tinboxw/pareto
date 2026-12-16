// Package service manages service lifecycles, messaging and heartbeat-based discovery.
package service

// Descriptor identifies a service and its registry address.
type Descriptor struct {
	Name     string `json:"name"`
	Domain   int    `json:"domain"`
	Registry string `json:"registry"`
}
