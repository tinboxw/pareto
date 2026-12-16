package cipher

import (
	"crypto/rand"
	"math/big"
)

// SerialNumberGenerator supplies serial numbers for issued certificates.
type SerialNumberGenerator interface {
	Generate() (*big.Int, error)
}

type randSerialNum struct{}

// Generate draws a random 128-bit serial number.
func (r *randSerialNum) Generate() (*big.Int, error) {
	serialNumberLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	sn, err := rand.Int(rand.Reader, serialNumberLimit)

	if err != nil {
		cipherLog.WithError(err).Error("certificate serial number generation failed")
		return nil, err
	}

	return sn, nil
}
