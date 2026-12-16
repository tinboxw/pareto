package prof

import (
	"compress/gzip"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCPUProfileIsFlushedBeforeClose(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "cpu")
	require.NoError(t, err)
	p := NewProfiler(&Options{CPUFile: file})
	p.WithCPUFile(file)
	p.Start()
	p.Stop()
	p.Stop()
	in, err := os.Open(file.Name())
	require.NoError(t, err)
	defer in.Close()
	reader, err := gzip.NewReader(in)
	require.NoError(t, err)
	defer reader.Close()
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NotEmpty(t, data)
}
