package node

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5"
	"encoding/hex"
	"fmt"
)

func pkcs5Padding(cipherText []byte, blockSize int) []byte {
	padding := blockSize - len(cipherText)%blockSize
	padText := bytes.Repeat([]byte{byte(padding)}, padding)
	return append(cipherText, padText...)
}

func getAgentAuthKey(alg uint32, hid string, cipherKey []byte, nanoTs uint64) []byte {
	inner := fmt.Sprintf("%s%s", hid, hex.EncodeToString(cipherKey))
	digest := md5.Sum([]byte(inner))
	text := fmt.Sprintf("%s%d", hex.EncodeToString(digest[:]), nanoTs)

	return encryptAuth(alg, cipherKey, text)
}

func getServerAuthKey(alg uint32, id, hid string, cipherKey []byte, clientTs, expire uint64) []byte {
	inner := fmt.Sprintf("%s%s%s", id, hid, hex.EncodeToString(cipherKey))
	digest := md5.Sum([]byte(inner))
	text := fmt.Sprintf("%s%d%d", hex.EncodeToString(digest[:]), clientTs, expire)

	return encryptAuth(alg, cipherKey, text)
}

// Both S1 peers use the same wire encoding with different identity and time fields.
func encryptAuth(alg uint32, key []byte, text string) []byte {
	if alg != AES {
		nodeLog.WithField("algorithm", alg).Error("unsupported authentication algorithm")
		return nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		nodeLog.WithError(err).Error("authentication cipher creation failed")
		return nil
	}
	size := block.BlockSize()
	padded := pkcs5Padding([]byte(text), size)
	cipher.NewCBCEncrypter(block, key[:size]).CryptBlocks(padded, padded)
	return padded
}

func getCipherKey(alg uint32) []byte {
	if alg == AES {
		str := fmt.Sprintf("%s++%s", "ooEyqiZ", "KdCIOlk")
		return []byte(str)
	} else if alg == DES {
		return []byte("E5QI2exh")
	} else {
		return []byte(fmt.Sprintf("%s%s%s%s%s%s%s%s",
			"2D10", "E80B", "ED23", "71EE", "0C4A", "0742", "B09D", "B296"))
	}
}
