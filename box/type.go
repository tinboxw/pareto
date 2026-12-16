package box

// IsZero reports whether v equals the zero value of its type.
func IsZero[T comparable](v T) bool {
	var zero T
	return v == zero
}
