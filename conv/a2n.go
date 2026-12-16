// Package conv converts numbers to and from their decimal representations.
package conv

import (
	"math"
	"strconv"
)

// Atoi parses a signed decimal integer and returns math.MaxInt64 on failure.
func Atoi(n string) int64 {
	r, err := strconv.ParseInt(n, 10, 64)
	if err != nil {
		return math.MaxInt64
	}

	return r
}
