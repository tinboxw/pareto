package conv

import "strconv"

// I32toa formats n in base ten.
func I32toa(n int32) string {
	return strconv.FormatInt(int64(n), 10)
}

// U32toa formats n in base ten.
func U32toa(n uint32) string {
	return strconv.FormatUint(uint64(n), 10)
}

// U64toa formats n in base ten.
func U64toa(n uint64) string {
	return strconv.FormatUint(n, 10)
}

// I64toa formats n in base ten.
func I64toa(n int64) string {
	return strconv.FormatInt(n, 10)
}

// F64toa formats n without an exponent.
func F64toa(n float64) string {
	return strconv.FormatFloat(n, 'f', -1, 64)
}

// F32toa returns the string presentation of a float32 value.
func F32toa(n float32) string {
	return strconv.FormatFloat(float64(n), 'f', -1, 32)
}

// Itoa formats n in base ten.
func Itoa(n int) string {
	return strconv.Itoa(n)
}
