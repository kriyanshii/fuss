// Package gen builds deterministic list-append histories for elle.Check.
package gen

import (
	"fmt"
	"math"
	"math/rand"

	"github.com/kriyanshii/fuss/pkg/elle"
)

// Config controls History.
type Config struct {
	KeyCount        int
	MaxWritesPerKey int
	Txns            int
	Processes       int
	MinOps          int
	MaxOps          int
}

func (c Config) withDefaults() Config {
	if c.KeyCount <= 0 {
		c.KeyCount = 8
	}
	if c.MaxWritesPerKey <= 0 {
		c.MaxWritesPerKey = 32
	}
	if c.Txns <= 0 {
		c.Txns = 1
	}
	if c.Processes <= 0 {
		c.Processes = 4
	}
	if c.MinOps <= 0 {
		c.MinOps = 1
	}
	if c.MaxOps < c.MinOps {
		c.MaxOps = c.MinOps
	}
	return c
}

// History returns a seeded, strictly serializable invoke/ok history.
// Append values are unique per key. Key choice follows exponential skew
// over a sliding window of KeyCount active keys; a key is retired after
// MaxWritesPerKey appends so list lengths stay bounded.
func History(seed int64, cfg Config) []elle.Op {
	cfg = cfg.withDefaults()
	rng := rand.New(rand.NewSource(seed))
	activeKeys := make([]string, cfg.KeyCount)
	for i := 0; i < cfg.KeyCount; i++ {
		activeKeys[i] = fmt.Sprintf("k%d", i)
	}
	nextKeyID := cfg.KeyCount
	state := make(map[string][]int64, cfg.KeyCount)
	writes := make(map[string]int, cfg.KeyCount)
	nextVal := make(map[string]int64, cfg.KeyCount)
	weights := skewWeights(cfg.KeyCount)
	ops := make([]elle.Op, 0, cfg.Txns*2)
	index := 0
	for t := 0; t < cfg.Txns; t++ {
		proc := t % cfg.Processes
		nops := cfg.MinOps
		if cfg.MaxOps > cfg.MinOps {
			nops += rng.Intn(cfg.MaxOps - cfg.MinOps + 1)
		}
		mops := make([]elle.MicroOp, 0, nops)
		for i := 0; i < nops; i++ {
			slot := pickSlot(rng, weights)
			k := activeKeys[slot]
			if rng.Intn(2) == 0 {
				rd := append([]int64(nil), state[k]...)
				mops = append(mops, elle.MicroOp{Kind: elle.MicroRead, Key: k, Read: rd})
				continue
			}
			nextVal[k]++
			v := nextVal[k]
			state[k] = append(state[k], v)
			writes[k]++
			mops = append(mops, elle.MicroOp{Kind: elle.MicroAppend, Key: k, Append: v})
			if writes[k] >= cfg.MaxWritesPerKey {
				delete(state, k)
				delete(writes, k)
				delete(nextVal, k)
				activeKeys[slot] = fmt.Sprintf("k%d", nextKeyID)
				nextKeyID++
			}
		}
		ops = append(ops,
			elle.Op{Type: elle.OpInvoke, Process: proc, Index: index, Value: cloneMops(mops)},
		)
		index++
		ops = append(ops,
			elle.Op{Type: elle.OpOk, Process: proc, Index: index, Value: mops},
		)
		index++
	}
	return ops
}

func skewWeights(n int) []float64 {
	weights := make([]float64, n)
	sum := 0.0
	for i := 0; i < n; i++ {
		weights[i] = math.Exp(-float64(i))
		sum += weights[i]
	}
	for i := range weights {
		weights[i] /= sum
	}
	return weights
}

func pickSlot(rng *rand.Rand, weights []float64) int {
	x := rng.Float64()
	for i, w := range weights {
		if x < w {
			return i
		}
		x -= w
	}
	return len(weights) - 1
}

func cloneMops(in []elle.MicroOp) []elle.MicroOp {
	out := make([]elle.MicroOp, len(in))
	for i, m := range in {
		out[i] = m
		if m.Read != nil {
			out[i].Read = append([]int64(nil), m.Read...)
		}
	}
	return out
}
