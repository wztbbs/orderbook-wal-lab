package benchrun

import (
	"math"
	"math/bits"
)

// Bounded histogram: exact below 256ns, <= 0.8% bucket width thereafter.
// Quantiles are nearest-rank UPPER bucket bounds, never fabricated from averages.
type histogram struct {
	bins  [8192]uint64
	count uint64
	max   int64
}

func (h *histogram) add(ns int64) {
	if ns < 0 {
		panic("negative latency")
	}
	shift := bits.Len64(uint64(ns)) - 8
	idx := int(ns)
	if shift > 0 {
		idx = 256 + (shift-1)*128 + int(uint64(ns)>>shift) - 128
	}
	h.bins[idx]++
	h.count++
	if ns > h.max {
		h.max = ns
	}
}
func (h *histogram) merge(o *histogram) {
	for i, n := range o.bins {
		h.bins[i] += n
	}
	h.count += o.count
	if o.max > h.max {
		h.max = o.max
	}
}
func (h *histogram) quantile(q float64) int64 {
	if h.count == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(h.count)))
	if rank < 1 {
		rank = 1
	}
	var n uint64
	for i, c := range h.bins {
		n += c
		if n < rank {
			continue
		}
		upper := int64(i)
		if i >= 256 {
			shift := (i-256)/128 + 1
			mantissa := 128 + (i-256)%128
			upper = int64((uint64(mantissa+1) << shift) - 1)
		}
		if upper > h.max {
			return h.max
		}
		return upper
	}
	return h.max
}

type Latency struct {
	Samples uint64  `json:"samples"`
	P50US   float64 `json:"p50_us"`
	P95US   float64 `json:"p95_us"`
	P99US   float64 `json:"p99_us"`
	MaxUS   float64 `json:"max_us"`
}

func (h *histogram) summary() Latency {
	return Latency{h.count, float64(h.quantile(.5)) / 1e3, float64(h.quantile(.95)) / 1e3, float64(h.quantile(.99)) / 1e3, float64(h.max) / 1e3}
}
