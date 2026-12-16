package service

import (
	"fmt"
	"testing"
)

func BenchmarkRegistrySnapshot(b *testing.B) {
	for _, n := range []int{8, 128} {
		m := &RegistryManager{services: make(map[string]*registry)}
		for i := range n {
			m.record(Status{Name: fmt.Sprint(i), State: Servicing})
		}
		b.Run(fmt.Sprintf("%d/plain", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_ = m.list(nil)
			}
		})
		status := Status{State: Servicing, Metrics: map[string]any{"values": []any{1, 2, 3}}}
		for i := range n {
			status.Name = fmt.Sprint(i)
			m.record(status)
		}
		b.Run(fmt.Sprintf("%d/one", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_ = m.get("0")
			}
		})
		b.Run(fmt.Sprintf("%d/filtered", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_ = m.list([]string{"0", "1", "2", "3"})
			}
		})
		b.Run(fmt.Sprintf("%d/nested", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_ = m.list(nil)
			}
		})
		b.Run(fmt.Sprintf("%d/heartbeat", n), func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					m.record(status)
					_ = m.get("0")
				}
			})
		})
	}
}
