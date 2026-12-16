package box

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestProcessorLookupDiagnostics(t *testing.T) {
	dir := t.TempDir()
	script := "#!/bin/sh\necho 'permission denied' >&2\nexit 1\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dmidecode"), []byte(script), 0700))
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

	var buf bytes.Buffer
	out := logrus.StandardLogger().Out
	logrus.SetOutput(&buf)
	t.Cleanup(func() { logrus.SetOutput(out) })
	require.Empty(t, CPUID())
	record := buf.String()
	require.Equal(t, 1, strings.Count(record, "\n"))
	require.Contains(t, record, "component=box")
	require.Contains(t, record, "command=dmidecode")
	require.Contains(t, record, "stage=stderr")
	require.Contains(t, record, "permission denied")
}
