package box

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/sirupsen/logrus"
)

var boxLog = logrus.WithField("component", "box")

// PathExists reports whether path exists. A missing path returns false and no error.
func PathExists(path string) (bool, error) {
	_, err := os.Stat(path)

	if err == nil {
		return true, nil
	}

	if os.IsNotExist(err) {
		return false, nil
	}

	boxLog.WithField("path", path).WithError(err).Error("file stat failed")

	return false, err
}

// GetWorkingDir returns the absolute directory of os.Args[0] with forward slashes.
func GetWorkingDir() string {
	dir, err := filepath.Abs(filepath.Dir(os.Args[0]))
	if err != nil {
		boxLog.WithError(err).Error("working directory lookup failed")
	}

	return strings.ReplaceAll(dir, "\\", "/")
}

// ProcessExists checks for a process entry under /proc.
func ProcessExists(pid uint32) (bool, error) {
	_, err := os.FindProcess(int(pid))
	if err != nil {
		return false, err
	}

	_, err = os.Stat(fmt.Sprintf("/proc/%d", pid))
	return err == nil, nil
}
