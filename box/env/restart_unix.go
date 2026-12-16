//go:build unix

package env

import (
	"os"
	"syscall"
)

// RestartProcess replaces the process with the same arguments, environment and PID.
func RestartProcess() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	return syscall.Exec(exe, append([]string{exe}, os.Args[1:]...), os.Environ())
}
