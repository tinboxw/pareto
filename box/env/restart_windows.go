package env

import "os"

// RestartProcess starts another instance. Release resources first and exit on success.
func RestartProcess() error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	child, err := os.StartProcess(exe, append([]string{exe}, os.Args[1:]...), &os.ProcAttr{Files: []*os.File{os.Stdin, os.Stdout, os.Stderr}})
	if err != nil {
		return err
	}
	return child.Release()
}
