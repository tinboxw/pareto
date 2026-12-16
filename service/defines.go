package service

// Registry is the service name reserved for discovery.
const Registry = "registry"

// Heartbeat defaults use seconds for durations and intervals for thresholds.
const (
	StatusReportInterval = 5 // seconds
	StatusLostThreshold  = 3 // Missed heartbeats before marking a service offline.
	StatusCheckInterval  = 5 // seconds
	StatusQueryTimeout   = 2 // seconds
	ReviveWaitThreshold  = 3 // Additional intervals before removing an offline service.
)

// Registry subjects for queries, heartbeats, change notifications and private requests.
const (
	EndpointServiceInfo           = "/registry-center/service/info"
	EndpointServiceStatus         = "/registry-center/service/status"
	EndpointServiceNotice         = "/registry-center/service/notice"
	EndpointServiceRRHandlePrefix = "/registry-center/service/handle/"
)

// Registry query method names.
const (
	QueryStatus     = "QueryStatus"
	QueryStatusList = "QueryStatusList"
)

// QueryStatusReq selects one service by name.
type QueryStatusReq struct {
	Name string `json:"name"`
}

// QueryStatusRsp carries the requested service snapshot.
type QueryStatusRsp struct {
	Status *Status `json:"status"`
}

// QueryStatusListReq selects services in order. An empty selection requests all services.
type QueryStatusListReq struct {
	// names of services observed
	Observed []string `json:"observed"`
}

// QueryStatusListRsp contains the matching service snapshots.
type QueryStatusListRsp struct {
	List *StatusList `json:"list"`
}

// State describes a service lifecycle independently of readiness.
type State int

const (
	Offline   State = iota // stopping -> offline
	Starting               // offline -> starting
	Servicing              // starting -> servicing
	Stopping               // starting/servicing -> stopping
	Stopped                // stopping -> stopped
)

// String returns the lowercase state name or "unknown".
func (s State) String() string {
	switch s {
	case Servicing:
		return "servicing"
	case Starting:
		return "starting"
	case Stopping:
		return "stopping"
	case Offline:
		return "offline"
	case Stopped:
		return "stopped"
	default:
		return "unknown"
	}
}

// Endpoint defines the identity of a bus endpoint or rpc channel.
type Endpoint struct {
	Service string
	Object  string
	Method  string
}

// SerializedName joins service, object and method with slashes.
func (r *Endpoint) SerializedName() string {
	return r.Service + "/" + r.Object + "/" + r.Method
}
