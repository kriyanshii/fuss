package crashfs

import (
	"bytes"
	"testing"
)

func TestCorruptReadDeterminism(t *testing.T) {
	cfg := CorruptReadConfig{Bits: 2, Probability: 1, Mode: "flip"}
	orig := []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77}

	apply := func(seed int64, path string, off int64, in []byte) []byte {
		var c CorruptReadController
		c.Activate(1, seed, cfg)
		buf := append([]byte(nil), in...)
		if !c.Apply(path, off, buf) {
			t.Fatalf("Apply did not mutate seed=%d path=%s off=%d", seed, path, off)
		}
		return buf
	}

	a := apply(7, "data.wal", 0, orig)
	b := apply(7, "data.wal", 0, orig)
	if !bytes.Equal(a, b) {
		t.Fatalf("same inputs produced different flips: %x vs %x", a, b)
	}
	if bytes.Equal(a, orig) {
		t.Fatal("flip left the buffer unchanged")
	}

	flippedBits := 0
	for i := range orig {
		diff := orig[i] ^ a[i]
		for bit := 0; bit < 8; bit++ {
			if diff&(1<<bit) != 0 {
				flippedBits++
			}
		}
	}
	if flippedBits != 2 {
		t.Fatalf("bits=2 flipped %d bits, want 2 distinct bits (flips must not cancel)", flippedBits)
	}

	other := apply(8, "data.wal", 0, orig)
	if bytes.Equal(a, other) {
		t.Fatal("different seeds produced identical flips")
	}

	var zc CorruptReadController
	zc.Activate(1, 3, CorruptReadConfig{Bits: 1, Probability: 1, Mode: "zero"})
	zeroBuf := []byte{0x00, 0x00, 0x00, 0x00}
	if !zc.Apply("zeros", 0, zeroBuf) {
		t.Fatal("zero mode did not mutate")
	}
	changed := 0
	for _, b := range zeroBuf {
		if b == 0xFF {
			changed++
		} else if b != 0x00 {
			t.Fatalf("zero mode wrote unexpected byte %#x", b)
		}
	}
	if changed != 1 {
		t.Fatalf("zero mode 0x00 -> 0xFF count = %d, want 1", changed)
	}

	var empty CorruptReadController
	empty.Activate(1, 1, cfg)
	if empty.Apply("data.wal", 0, nil) {
		t.Fatal("len(buf)==0 should be a no-op")
	}
	if empty.Apply("data.wal", 0, []byte{}) {
		t.Fatal("empty buf should be a no-op")
	}
	hits, flipped := empty.Clear()
	if hits != 0 || flipped != 0 {
		t.Fatalf("empty Apply counted hits=%d bytes=%d", hits, flipped)
	}
}

func TestCorruptReadGlobAndClearGen(t *testing.T) {
	var c CorruptReadController
	c.Activate(4, 11, CorruptReadConfig{Glob: "**/part.*", Bits: 1, Probability: 1, Mode: "flip"})
	part := []byte("abcdef")
	meta := []byte("abcdef")
	if !c.Apply("bucket/obj/part.1", 0, part) {
		t.Fatal("glob should match bucket/obj/part.1")
	}
	if c.Apply("bucket/obj/xl.meta", 0, meta) {
		t.Fatal("glob should not match bucket/obj/xl.meta")
	}
	if bytes.Equal(part, []byte("abcdef")) {
		t.Fatal("matched path was not corrupted")
	}
	if !bytes.Equal(meta, []byte("abcdef")) {
		t.Fatal("unmatched path was mutated")
	}
	hits, flipped, ok := c.ClearGen(4)
	if !ok || hits != 1 || flipped == 0 {
		t.Fatalf("ClearGen hits=%d bytes=%d ok=%v", hits, flipped, ok)
	}
	if _, _, ok := c.ClearGen(4); ok {
		t.Fatal("second ClearGen should miss")
	}
}
