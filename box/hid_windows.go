package box

import (
	"os/exec"
	"regexp"
)

// CPUID returns the cpu identity of current host.
// The identity is retrieved by executing 'wmic cpu get ProcessorID'.
func CPUID() string {
	out, err := exec.Command("wmic", "cpu", "get", "ProcessorID").CombinedOutput()
	if err != nil {
		return ""
	}

	return whitespace.ReplaceAllString(string(out), "")[len("ProcessorID"):]
}

var whitespace = regexp.MustCompile(`\s+`)
