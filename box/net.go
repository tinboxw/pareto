package box

import (
	"net"
	"strconv"
	"strings"
)

// ValidateEndpoint checks for an empty endpoint, a leading colon, or multiple colons.
func ValidateEndpoint(ep string) bool {
	if len(ep) == 0 {
		boxLog.Error("empty endpoint address")
		return false
	}

	if strings.HasPrefix(ep, ":") || strings.Count(ep, ":") > 1 {
		boxLog.WithField("endpoint", ep).Error("invalid endpoint address")
		return false
	}

	return true
}

// ParseUDPAddr splits a host:port pair. The caller must supply the colon.
func ParseUDPAddr(endpoint string) (string, int, *net.UDPAddr) {
	ss := strings.Split(endpoint, ":")
	host := ss[0]
	port, _ := strconv.ParseInt(ss[1], 10, 32)

	return host, int(port), &net.UDPAddr{
		IP:   net.ParseIP(host),
		Port: int(port),
	}
}
