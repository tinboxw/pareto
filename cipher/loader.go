// Package cipher loads PEM credentials and issues ECDSA certificates.
package cipher

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"strings"

	"github.com/sirupsen/logrus"
)

var cipherLog = logrus.WithField("component", "cipher")

var (
	errBlockIsNotCertificate = errors.New("block is not a certificate, unable to load certificates")
	errNoCertificateFound    = errors.New("no certificate found, unable to load certificates")
	errBlockIsNotPrivateKey  = errors.New("block is not a private key, unable to load key")
	errNoPrivateKeyFound     = errors.New("no private key found, unable to load key")
	errUnknownPrivateKeyType = errors.New("unknown key time in PKCS#8 wrapping, unable to load key")
)

// LoadAllCertPool adds PEM certificates from additionalCAFiles to the system pool.
func LoadAllCertPool(additionalCAFiles []string) (*x509.CertPool, error) {
	// load system default pool
	pool, err := x509.SystemCertPool()
	if err != nil {
		cipherLog.WithError(err).Error("system certificate pool load failed")
		return nil, err
	}

	for _, file := range additionalCAFiles {
		caBytes, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}

		pool.AppendCertsFromPEM(caBytes)
		if logrus.IsLevelEnabled(logrus.DebugLevel) {
			cipherLog.WithField("path", file).Debug("loading certificate pool")
		}
	}

	return pool, nil
}

// LoadCertPoolFromFile builds a new certificate pool from a PEM file.
func LoadCertPoolFromFile(file string) (*x509.CertPool, error) {
	caBytes, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	return LoadCertPoolFromPEM(caBytes)
}

// LoadCertPoolFromPEM builds a certificate pool from PEM blocks without adding system roots.
func LoadCertPoolFromPEM(caBytes []byte) (*x509.CertPool, error) {
	rootCertificate, err := UnmarshalCert(caBytes)
	if err != nil {
		return nil, err
	}

	certPool := x509.NewCertPool()
	for _, certBytes := range rootCertificate.Certificate {
		cert, err := x509.ParseCertificate(certBytes)
		if err != nil {
			return nil, err
		}
		certPool.AddCert(cert)
	}

	return certPool, nil
}

// LoadKeyAndCertificateFromFile loads key and cert for a single pair.
func LoadKeyAndCertificateFromFile(keyPath, certPath string) (*tls.Certificate, error) {
	keyBytes, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, err
	}

	certBytes, err := os.ReadFile(certPath)
	if err != nil {
		return nil, err
	}

	return LoadKeyAndCertificate(keyBytes, certBytes)
}

// LoadKeyAndCertificate combines a tls.Certificate using the given cert and key binary data.
func LoadKeyAndCertificate(keyBytes []byte, certBytes []byte) (*tls.Certificate, error) {
	certificate, err := UnmarshalCert(certBytes)
	if err != nil {
		return nil, err
	}

	key, err := UnmarshalPemKey(keyBytes)
	if err != nil {
		return nil, err
	}

	certificate.PrivateKey = key

	return certificate, nil
}

// LoadCertificateFromFile loads a single PEM-encoded cert from the file.
func LoadCertificateFromFile(file string) (*tls.Certificate, error) {
	certBytes, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	return UnmarshalCert(certBytes)
}

// LoadKeyFromFile loads a single PEM-encoded private key from the file.
func LoadKeyFromFile(file string) (crypto.PrivateKey, error) {
	keyBytes, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}

	return UnmarshalPemKey(keyBytes)
}

// UnmarshalCert collects DER certificates from PEM blocks.
func UnmarshalCert(certBytes []byte) (*tls.Certificate, error) {
	var certificate tls.Certificate

	for {
		block, rest := pem.Decode(certBytes)
		if block == nil {
			break
		}

		if block.Type != "CERTIFICATE" {
			return nil, errBlockIsNotCertificate
		}

		certificate.Certificate = append(certificate.Certificate, block.Bytes)
		certBytes = rest
	}

	if len(certificate.Certificate) == 0 {
		return nil, errNoCertificateFound
	}

	return &certificate, nil
}

// UnmarshalPemKey parses a PEM-encoded RSA or ECDSA private key.
func UnmarshalPemKey(keyBytes []byte) (crypto.PrivateKey, error) {
	block, _ := pem.Decode(keyBytes)
	if block == nil || !strings.HasSuffix(block.Type, "PRIVATE KEY") {
		return nil, errBlockIsNotPrivateKey
	}

	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}

	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		switch key := key.(type) {
		case *rsa.PrivateKey, *ecdsa.PrivateKey:
			return key, nil
		default:
			return nil, errUnknownPrivateKeyType
		}
	}

	if key, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
		return key, nil
	}

	return nil, errNoPrivateKeyFound
}
