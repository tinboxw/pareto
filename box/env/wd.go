// Package env derives application paths and restarts the running executable.
package env

import (
	"os"
	"path/filepath"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
)

var envLog = logrus.WithField("component", "env")

// DirInfo describes directory entry info.
type DirInfo struct {
	Name string
	Mode os.FileMode
}

// WorkingDir defines the working directory of an app.
type WorkingDir struct {
	// Working directory of this distribution
	Path string

	// Path of the executable with file name excluded
	ExecPath string

	// Subdirectories in the working dir
	Directories []string
}

// NewWorkingDir creates dirs beside the resolved executable or, when parent is true,
// in its parent directory. Failure to resolve or create a directory is fatal.
func NewWorkingDir(parent bool, dirs []*DirInfo) *WorkingDir {
	path, err := os.Executable()
	if err != nil {
		envLog.WithError(err).Fatal("executable lookup failed")
	}

	exe, err := filepath.EvalSymlinks(path)
	if err != nil {
		envLog.WithField("path", path).WithError(err).Fatal("executable path resolution failed")
	}

	execPath := filepath.Dir(exe)
	wd := execPath
	if parent {
		wd = filepath.Dir(execPath)
	}

	dir := &WorkingDir{Path: wd, ExecPath: execPath, Directories: make([]string, 0, len(dirs))}

	for _, d := range dirs {
		p := filepath.Join(wd, d.Name)
		err := os.MkdirAll(p, d.Mode)
		if err != nil {
			envLog.WithField("path", p).WithError(err).Fatal("directory creation failed")
		}

		dir.Directories = append(dir.Directories, p)
	}
	return dir
}

// GetPath returns the working dir full path.
func (dir *WorkingDir) GetPath() string {
	return dir.Path
}

// GetExecFilePath returns the absolute directory of os.Args[0] with forward slashes.
func GetExecFilePath() string {
	return box.GetWorkingDir()
}
