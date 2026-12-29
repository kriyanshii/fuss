package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// Default single-drive inline admission is 128 KiB per shard
// (RUSTFS_STORAGE_CLASS_INLINE_BLOCK). 512 B objects stay inline.
// 256 KiB and 3 MiB objects are stored as shards.
const (
	smallObjectSize = 512
	midObjectSize   = 256 * 1024
	largeObjectSize = 3 * 1024 * 1024
	payloadMagic    = "FUSS1"
)

func payloadSizeForKey(key string, override int) (int, error) {
	if override > 0 {
		return override, nil
	}
	n, err := keyIndex(key)
	if err != nil {
		return 0, err
	}
	if n%2 == 0 {
		return smallObjectSize, nil
	}
	return midObjectSize, nil
}

func keyIndex(key string) (int, error) {
	rest, ok := strings.CutPrefix(key, "k")
	if !ok || rest == "" {
		return 0, fmt.Errorf("%q is not k<n>", key)
	}
	n, err := strconv.Atoi(rest)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%q is not k<n>", key)
	}
	return n, nil
}

func encodePayload(key, value string, sizeOverride int) ([]byte, error) {
	size, err := payloadSizeForKey(key, sizeOverride)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(value))
	header := payloadMagic + " " + strconv.Itoa(size) + " " + hex.EncodeToString(sum[:]) + " " + value + "\n"
	if len(header) > size {
		return nil, fmt.Errorf("value too large for %d-byte object", size)
	}
	buf := make([]byte, size)
	copy(buf, header)
	for i := len(header); i < size; i++ {
		buf[i] = 'x'
	}
	return buf, nil
}

func decodePayload(body []byte) (string, error) {
	line, _, ok := strings.Cut(string(body), "\n")
	if !ok {
		return "", fmt.Errorf("object body is not a fuss rustfs payload")
	}
	parts := strings.SplitN(line, " ", 4)
	if len(parts) != 4 || parts[0] != payloadMagic {
		return "", fmt.Errorf("object body is not a fuss rustfs payload")
	}
	size, err := strconv.Atoi(parts[1])
	if err != nil || size <= 0 {
		return "", fmt.Errorf("object size %q is invalid", parts[1])
	}
	if len(body) != size {
		return "", fmt.Errorf("object length %d does not match declared size %d", len(body), size)
	}
	value := parts[3]
	sum := sha256.Sum256([]byte(value))
	if hex.EncodeToString(sum[:]) != parts[2] {
		return "", fmt.Errorf("object digest mismatch")
	}
	return value, nil
}
