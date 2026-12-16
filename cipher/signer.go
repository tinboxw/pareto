package cipher

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"os"
)

// EncodeType selects the certificate and key representation.
type EncodeType = int

// Certificate and key output encodings.
const (
	EncodeDER EncodeType = iota
	EncodePEM
)

// Descriptor pairs a certificate template with its output name and encoded results.
type Descriptor struct {
	Name string            // file name
	Info *x509.Certificate // basic input info

	EncodeType  EncodeType
	CertEncoded []byte
	KeyEncoded  []byte
}

// SelfSigner issues certificates using an ECDSA certificate authority.
type SelfSigner struct {
	algorithm elliptic.Curve // used when generate private key
	random    io.Reader      // used when generate private key
	snGen     SerialNumberGenerator

	caCertificate *x509.Certificate // ca certificate
	caPrivateKey  *ecdsa.PrivateKey // ca private key

	// used only when generate a ca cert-key pair
	caCertPEM []byte // PEM-encoded ca certificate buf
	caKeyPEM  []byte // PEM-encoded PKCS8 ca private key buf
}

// NewSelfSigner uses P-256 and the system random source.
func NewSelfSigner() *SelfSigner {
	return &SelfSigner{
		algorithm: elliptic.P256(),
		random:    rand.Reader,
		snGen:     &randSerialNum{},
	}
}

// UseAlgorithm sets the curve for new keys.
func (g *SelfSigner) UseAlgorithm(alg elliptic.Curve) {
	g.algorithm = alg
}

// UseRandProvider sets the random source for key generation.
func (g *SelfSigner) UseRandProvider(rand io.Reader) {
	g.random = rand
}

// UseSerialNumberGenerator selects the serial number source for issued certificates.
func (g *SelfSigner) UseSerialNumberGenerator(gen SerialNumberGenerator) {
	g.snGen = gen
}

// LoadCAFromFiles loads certificate and private key data from
// the given file path. Note that both are required to be PEM-encoded.
func (g *SelfSigner) LoadCAFromFiles(certFile, keyFile string) error {
	return g.setCA(LoadKeyAndCertificateFromFile(keyFile, certFile))
}

// LoadCAFromBuf loads certificate and private key data from
// the given slices. Note that both are required to be PEM-encoded.
func (g *SelfSigner) LoadCAFromBuf(certPEM, keyPEM []byte) error {
	return g.setCA(LoadKeyAndCertificate(keyPEM, certPEM))
}

func (g *SelfSigner) setCA(tlsCert *tls.Certificate, err error) error {
	if err != nil {
		return err
	}

	cert, err := x509.ParseCertificate(tlsCert.Certificate[0])
	if err != nil {
		return err
	}

	g.caCertificate = cert
	g.caPrivateKey = tlsCert.PrivateKey.(*ecdsa.PrivateKey)

	return nil
}

// CACert returns the PEM-encoded ca certificate data.
func (g *SelfSigner) CACert() []byte {
	return g.caCertPEM
}

// CAPrivateKey returns the PEM-encoded ca private key data.
func (g *SelfSigner) CAPrivateKey() []byte {
	return g.caKeyPEM
}

// GenerateCA creates a CA from the subject, validity and addresses in info.
func (g *SelfSigner) GenerateCA(info *x509.Certificate) error {
	if info == nil ||
		info.NotBefore.IsZero() ||
		info.NotAfter.IsZero() ||
		len(info.Subject.String()) == 0 {
		return errors.New("necessity must not be nil")
	}

	privateKey, err := g.genPrivateKey()
	if err != nil {
		return err
	}

	serialNumber, err := (&randSerialNum{}).Generate()
	if err != nil {
		return err
	}

	ca := &x509.Certificate{
		NotBefore:      info.NotBefore,
		NotAfter:       info.NotAfter,
		Subject:        info.Subject,
		IPAddresses:    info.IPAddresses,
		EmailAddresses: info.EmailAddresses,

		IsCA:         true,
		SerialNumber: serialNumber,
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageClientAuth,
			x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	// Use the same template as the parent to self-sign the CA.
	derBytes, err := x509.CreateCertificate(rand.Reader, ca, ca, &privateKey.PublicKey, privateKey)
	if err != nil {
		cipherLog.WithError(err).Error("CA certificate creation failed")
		return err
	}

	privateKeyBytes, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		cipherLog.WithError(err).Error("private key encoding failed")
		return err
	}

	g.caCertPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	g.caKeyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: privateKeyBytes})

	g.caCertificate = ca
	g.caPrivateKey = privateKey

	return nil
}

// CreateSelfSignedCertificates creates and signs certificates according to the
// given descriptors and returns number of certificates successfully generated.
func (g *SelfSigner) CreateSelfSignedCertificates(descriptors []*Descriptor) (error, int) {
	count := 0
	for _, desc := range descriptors {
		if len(desc.Name) == 0 {
			return errors.New("name is mandatory"), 0
		}

		if desc.Info == nil ||
			desc.Info.NotBefore.IsZero() ||
			desc.Info.NotAfter.IsZero() ||
			len(desc.Info.Subject.String()) == 0 {
			return errors.New("info NotBefore/NotAfter/Subject is mandatory"), 0
		}

		cert, key, err := g.CreateSelfSigned(desc.Info)
		if err != nil {
			return err, count
		}

		err, desc.CertEncoded, desc.KeyEncoded = g.encode(desc.EncodeType, cert, key)
		if err != nil {
			return err, count
		}

		count++
	}

	return nil, count
}

// CreateSelfSigned issues a certificate under the configured CA and returns DER bytes.
func (g *SelfSigner) CreateSelfSigned(info *x509.Certificate) (cert, key []byte, err error) {
	if g.caCertificate == nil || g.caPrivateKey == nil {
		cipherLog.Error("CA certificate and key are not initialized")
		return nil, nil, errors.New("ca certificate and key not valid")
	}

	pk, err := g.genPrivateKey()
	if err != nil {
		return nil, nil, err
	}

	serialNumber, err := g.snGen.Generate()
	if err != nil {
		return
	}

	template := x509.Certificate{
		NotBefore:      info.NotBefore,
		NotAfter:       info.NotAfter,
		Subject:        info.Subject,
		EmailAddresses: info.EmailAddresses,
		IPAddresses:    info.IPAddresses,
		DNSNames:       info.DNSNames,

		SerialNumber: serialNumber,
		SubjectKeyId: []byte{1, 2, 3, 4, 6},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageClientAuth,
			x509.ExtKeyUsageServerAuth},
	}

	cert, err = x509.CreateCertificate(rand.Reader, &template,
		g.caCertificate, &pk.PublicKey, g.caPrivateKey)
	if err != nil {
		cipherLog.WithError(err).Error("certificate creation failed")
		return
	}

	key, err = x509.MarshalPKCS8PrivateKey(pk)
	if err != nil {
		return
	}

	return
}

func (g *SelfSigner) encode(t EncodeType, certDER, keyDER []byte) (err error, encCert []byte, encKey []byte) {
	switch t {
	case EncodeDER:
		return nil, certDER, keyDER
	case EncodePEM:
		encCert = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
		encKey = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
		return nil, encCert, encKey
	default:
		return errors.New("not supported encoding"), nil, nil
	}
}

func (g *SelfSigner) genPrivateKey() (*ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(g.algorithm, g.random)
	if err != nil {
		cipherLog.WithError(err).Error("private key generation failed")
		return nil, err
	}

	return key, nil
}

func (g *SelfSigner) writePemFilePair(file string, cert, key []byte) error {
	if err := os.WriteFile(file+".crt", cert, 0644); err != nil {
		cipherLog.WithField("path", file+".crt").WithError(err).Error("certificate write failed")
		return err
	}
	if err := os.WriteFile(file+".key", key, 0600); err != nil {
		cipherLog.WithField("path", file+".key").WithError(err).Error("private key write failed")
		return err
	}
	return nil
}

// WriteCACertFiles writes the CA certificate and key using the supplied path prefix.
func (g *SelfSigner) WriteCACertFiles(file string) error {
	return g.writePemFilePair(file, g.caCertPEM, g.caKeyPEM)
}

// WriteFiles writes certificate and key pairs, stopping at the first error.
func (g *SelfSigner) WriteFiles(descriptors []*Descriptor) error {
	for _, desc := range descriptors {
		err := g.writePemFilePair(desc.Name, desc.CertEncoded, desc.KeyEncoded)
		if err != nil {
			return err
		}
	}

	return nil
}
