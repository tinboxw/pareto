// Package box provides numeric, file, network, and time helpers.
package box

import "fmt"

// Number constrains arithmetic to the supported integer and floating-point types.
type Number interface {
	int | uint | int32 | uint32 | int64 | uint64 | float32 | float64
}

// Integer lists the integer types supported by IntToStr.
type Integer interface {
	int | uint | int32 | uint32 | int64 | uint64
}

// Float accepts float32 and float64.
type Float interface {
	float32 | float64
}

// Abs returns the absolute value in the input type.
func Abs[T Number](t T) T {
	if t < 0 {
		return -t
	}

	return t
}

// Clamp bounds *val to [min, max] and returns the resulting value.
func Clamp[T Number](val *T, min, max T) T {
	if *val < min {
		*val = min
		return min
	}

	if *val > max {
		*val = max
		return max
	}

	return *val
}

// ClampDefault writes def to an out-of-range value and returns the crossed bound.
func ClampDefault[T Number](val *T, min, max, def T) T {
	if *val < min {
		*val = def
		return min
	}

	if *val > max {
		*val = def
		return max
	}

	return *val
}

// FEqual reports whether the absolute difference is at most epsilon.
func FEqual[T Number](a, b, epsilon T) bool {
	return Abs(a-b) <= epsilon
}

// FloatToStr formats a decimal value with precision digits after the decimal point.
// Negative precision selects six digits.
func FloatToStr[T Float](t T, precision int) string {
	if precision < 0 {
		precision = 6
	}

	return fmt.Sprintf("%.*f", precision, t)
}

// IntToStr formats an integer in base ten.
func IntToStr[T Integer](t T) string {
	return fmt.Sprintf("%d", t)
}

// SetIfEq sets *v to def when *v equals zero.
func SetIfEq[T Integer](v *T, zero, def T) {
	if *v == zero {
		*v = def
	}
}
