// Package endec provides encoding helpers for message payloads.
package endec

import "encoding/base64"

// Base64 encodes src using the standard padded Base64 alphabet.
func Base64(src []byte) string {
	return base64.StdEncoding.EncodeToString(src)
}
