package box

import (
	"math"
	"testing"
)

func TestNumericBounds(t *testing.T) {
	if MaxInt(-2, -1) != -1 || MaxI32(1, 1) != 1 || MaxI64(math.MinInt64, 0) != 0 {
		t.Fatal("incorrect signed maximum")
	}
	if MaxU64(math.MaxUint64, 1) != math.MaxUint64 || MaxU32(0, 1) != 1 || MaxUInt(1, 0) != 1 {
		t.Fatal("incorrect unsigned maximum")
	}
	if ClampI32(-2, 2, -4) != -2 || ClampU32(1, 3, 4) != 3 || AbsI64(math.MinInt64) != 1<<63 {
		t.Fatal("boundary lost")
	}
	v := 42
	if got := ClampDefault(&v, 1, 10, 5); got != 10 || v != 5 {
		t.Fatalf("bound %d, value %d", got, v)
	}
	if FloatToStr(float32(1.25), -1) != "1.250000" || FloatToStr(1.25, 1) != "1.2" {
		t.Fatal("precision changed")
	}
}
