package elle_test

import (
	"testing"
	"time"

	"github.com/kriyanshii/fuss/pkg/elle"
	"github.com/kriyanshii/fuss/pkg/elle/gen"
)

func BenchmarkCheck1k(b *testing.B)  { benchCheck(b, 1000) }
func BenchmarkCheck10k(b *testing.B) { benchCheck(b, 10000) }
func BenchmarkCheck100k(b *testing.B) {
	benchCheck(b, 100000)
}

func benchCheck(b *testing.B, n int) {
	h := gen.History(1, gen.Config{KeyCount: 32, MaxWritesPerKey: 32, Txns: n, Processes: 8, MinOps: 2, MaxOps: 4})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := elle.Check(h, elle.Options{})
		if !res.Valid {
			b.Fatalf("clean history failed: %s", elle.Explain(res))
		}
	}
}

func TestCheck100kLatency(t *testing.T) {
	h := gen.History(1, gen.Config{KeyCount: 32, MaxWritesPerKey: 32, Txns: 100000, Processes: 8, MinOps: 2, MaxOps: 4})
	res := elle.Check(h, elle.Options{})
	if !res.Valid {
		t.Fatalf("100k clean history failed: %s", elle.Explain(res))
	}
	if !raceEnabled && res.Stats.Elapsed > 15*time.Second {
		t.Fatalf("100k check took %s", res.Stats.Elapsed)
	}
}
