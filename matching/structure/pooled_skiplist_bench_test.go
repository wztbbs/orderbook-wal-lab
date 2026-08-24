//go:build bench

package structure

import (
	"testing"

	"github.com/quagmt/udecimal"
)

// Benchmarks
func BenchmarkPooledSkiplist_Insert(b *testing.B) {
	prices := make([]udecimal.Decimal, 1000)
	for i := 0; i < 1000; i++ {
		prices[i] = udecimal.MustFromInt64(int64(i), 0)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		sl := NewPooledSkiplist(1100, int64(i))
		for _, p := range prices {
			sl.MustInsert(p)
		}
	}
}

func BenchmarkPooledSkiplist_Delete(b *testing.B) {
	prices := make([]udecimal.Decimal, 1000)
	for i := 0; i < 1000; i++ {
		prices[i] = udecimal.MustFromInt64(int64(i), 0)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		sl := NewPooledSkiplist(1100, int64(i))
		for _, p := range prices {
			sl.MustInsert(p)
		}
		b.StartTimer()

		for j := 0; j < 500; j++ {
			sl.Delete(prices[j])
		}
	}
}

func BenchmarkPooledSkiplist_DeleteMin(b *testing.B) {
	prices := make([]udecimal.Decimal, 1000)
	for i := 0; i < 1000; i++ {
		prices[i] = udecimal.MustFromInt64(int64(i), 0)
	}

	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		sl := NewPooledSkiplist(1100, int64(i))
		for _, p := range prices {
			sl.MustInsert(p)
		}
		b.StartTimer()

		for sl.Count() > 0 {
			sl.DeleteMin()
		}
	}
}

func BenchmarkPooledSkiplist_Search(b *testing.B) {
	sl := NewPooledSkiplist(1100, 42)
	for i := 0; i < 1000; i++ {
		sl.MustInsert(udecimal.MustFromInt64(int64(i), 0))
	}

	target := udecimal.MustFromInt64(500, 0)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		sl.Contains(target)
	}
}

func BenchmarkPooledSkiplist_DynamicGrow(b *testing.B) {
	prices := make([]udecimal.Decimal, 1000)
	for i := 0; i < 1000; i++ {
		prices[i] = udecimal.MustFromInt64(int64(i), 0)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		// Start with small capacity to force growth
		sl := NewPooledSkiplist(100, int64(i))
		for _, p := range prices {
			sl.MustInsert(p)
		}
	}
}
