package cipher

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var defaultCA = &x509.Certificate{
	NotBefore: time.Now(),
	NotAfter:  time.Now().AddDate(100, 0, 0),
	Subject: pkix.Name{
		Country:            []string{"CN"},
		Organization:       []string{"xxx Co.,Ltd."},
		OrganizationalUnit: []string{"www.example.com"},
		Province:           []string{"Chongqing"},
		CommonName:         "example CA",
	},
	EmailAddresses: []string{"ca@example.com"},
}

func testDescriptors(dir string) []*Descriptor {
	return []*Descriptor{
		{
			Name:       filepath.Join(dir, "device"),
			EncodeType: EncodeDER,
			Info: &x509.Certificate{
				NotBefore: time.Now(),
				NotAfter:  time.Now().AddDate(10, 0, 0),
				Subject: pkix.Name{
					Country:      []string{"CN"},
					Organization: []string{"xxx technologies co.,ltd."},
					Province:     []string{"Beijing"},
					CommonName:   "xxx device",
				},
				EmailAddresses: []string{"dev@xxx.com"},
			},
		}, {
			Name:       filepath.Join(dir, "server"),
			EncodeType: EncodePEM,
			Info: &x509.Certificate{
				NotBefore: time.Now(),
				NotAfter:  time.Now().AddDate(20, 0, 0),
				Subject: pkix.Name{
					Country:      []string{"CN"},
					Organization: []string{"xxx technologies co.,ltd."},
					Province:     []string{"Beijing"},
					CommonName:   "xxx serfver",
				},
				EmailAddresses: []string{"dev@xxx.com"},
				DNSNames:       []string{"www.example.com"},
			},
		},
	}
}

func TestNewSelfSigner(t *testing.T) {
	dir := t.TempDir()
	s := NewSelfSigner()
	require.NoError(t, s.GenerateCA(defaultCA))
	path := filepath.Join(dir, "ca")
	require.NoError(t, s.WriteCACertFiles(path))
	for _, source := range []string{"generated", "loaded"} {
		t.Run(source, func(t *testing.T) {
			signer := s
			if source == "loaded" {
				signer = NewSelfSigner()
				require.NoError(t, signer.LoadCAFromFiles(path+".crt", path+".key"))
			}
			descs := testDescriptors(t.TempDir())
			err, count := signer.CreateSelfSignedCertificates(descs)
			require.NoError(t, err)
			require.Equal(t, 2, count)
			require.NoError(t, signer.WriteFiles(descs))
			key := descs[1].Name + ".key"
			_, err = tls.LoadX509KeyPair(descs[1].Name+".crt", key)
			require.NoError(t, err)
			if runtime.GOOS != "windows" {
				info, err := os.Stat(key)
				require.NoError(t, err)
				require.Zero(t, info.Mode().Perm()&0077)
			}
		})
	}
}

func TestSelfSigner_CreateSelfSigned(t *testing.T) {
	s := NewSelfSigner()
	assert.NotNil(t, s)
	_, _, err := s.CreateSelfSigned(testDescriptors(t.TempDir())[1].Info)
	assert.Error(t, err)
	assert.Error(t, s.LoadCAFromBuf([]byte("invalid"), nil))
	assert.Error(t, s.LoadCAFromFiles("missing.crt", filepath.Join(t.TempDir(), "missing.key")))
}

func TestCertificateWriteErrors(t *testing.T) {
	var buf bytes.Buffer
	out := logrus.StandardLogger().Out
	logrus.SetOutput(&buf)
	defer logrus.SetOutput(out)
	dir := t.TempDir()
	s := NewSelfSigner()
	require.Error(t, s.WriteCACertFiles(filepath.Join(dir, "missing", "test")))
	require.Contains(t, buf.String(), "certificate write failed")
	path := filepath.Join(dir, "test")
	require.NoError(t, os.Mkdir(path+".key", 0700))
	require.Error(t, s.WriteCACertFiles(path))
	require.Contains(t, buf.String(), "private key write failed")
}
