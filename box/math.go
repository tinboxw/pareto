package box

// MaxI64 returns the larger integer.
func MaxI64(a, b int64) int64 { return max(a, b) }

// MaxI32 returns the larger integer.
func MaxI32(a, b int32) int32 { return max(a, b) }

// MaxInt returns the larger integer.
func MaxInt(a, b int) int { return max(a, b) }

// MaxU64 returns the larger integer.
func MaxU64(a, b uint64) uint64 { return max(a, b) }

// MaxU32 returns the larger integer.
func MaxU32(a, b uint32) uint32 { return max(a, b) }

// MaxUInt returns the larger integer.
func MaxUInt(a, b uint) uint { return max(a, b) }

// ClampI32 limits val to [min, max].
func ClampI32(min, max, val int32) int32 { return Clamp(&val, min, max) }

// ClampU32 limits val to [min, max].
func ClampU32(min, max, val uint32) uint32 { return Clamp(&val, min, max) }

// AbsI64 returns the magnitude of v.
func AbsI64(v int64) uint64 {
	if v > 0 {
		return uint64(v)
	}

	return uint64(-v)
}
