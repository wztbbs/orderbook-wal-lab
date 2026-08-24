//go:build bench

package structure

import (
	"testing"

	"github.com/quagmt/udecimal"
)

// Benchmark against current operations
func BenchmarkPriceLevelTree_Insert(b *testing.B) {
	prices := make([]udecimal.Decimal, 1000)
	for i := 0; i < 1000; i++ {
		prices[i] = udecimal.MustFromInt64(int64(i), 0)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		tree := NewPriceLevelTree(1100)
		for _, p := range prices {
			tree.Insert(p)
		}
	}
}

func BenchmarkPriceLevelTree_Search(b *testing.B) {
	tree := NewPriceLevelTree(10000)
	for i := int64(0); i < 1000; i++ {
		tree.Insert(udecimal.MustFromInt64(i, 0))
	}
	searchTarget := udecimal.MustFromInt64(500, 0)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		// Do 1000 searches per op to normalize units
		for j := 0; j < 1000; j++ {
			tree.Contains(searchTarget)
		}
	}
}

func BenchmarkPriceLevelTree_DeleteMin(b *testing.B) {
	// Create and populate tree for each iteration
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		tree := NewPriceLevelTree(1100)
		for j := int64(0); j < 1000; j++ {
			tree.Insert(udecimal.MustFromInt64(j, 0))
		}
		b.StartTimer()

		// Delete all mins
		for tree.Count() > 0 {
			tree.DeleteMin()
		}
	}
}
