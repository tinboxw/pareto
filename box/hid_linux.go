package box

import (
	"bytes"
	"os/exec"
	"strings"
)

// CPUID reads the first processor ID reported by dmidecode.
func CPUID() string {
	cmd := exec.Command("/bin/sh", "-c", `dmidecode -t processor|grep ID|head -1`)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil || stderr.Len() > 0 {
		entry := boxLog.WithField("command", "dmidecode")
		if err != nil {
			stage := "start"
			if cmd.Process != nil {
				stage = "execute"
			}
			entry = entry.WithField("stage", stage).WithError(err)
		} else {
			entry = entry.WithField("stage", "stderr")
		}
		if stderr.Len() > 0 {
			entry = entry.WithField("stderr", strings.TrimSpace(stderr.String()))
		}
		entry.Error("processor ID lookup failed")
		return ""
	}
	return strings.NewReplacer("ID: ", "", "\t", "", "\n", "", " ", "").Replace(string(out))
}
