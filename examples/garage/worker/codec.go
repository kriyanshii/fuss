package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

const (
	objectSize   = 4096
	payloadMagic = "FUSS1"
)

func encodePayload(key, value string) ([]byte, error) {
	if _, err := keyIndex(key); err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(value))
	header := payloadMagic + " " + strconv.Itoa(objectSize) + " " + hex.EncodeToString(sum[:]) + " " + value + "\n"
	if len(header) > objectSize {
		return nil, fmt.Errorf("value too large for %d-byte object", objectSize)
	}
	buf := make([]byte, objectSize)
	copy(buf, header)
	for i := len(header); i < objectSize; i++ {
		buf[i] = 'x'
	}
	return buf, nil
}

func decodePayload(body []byte) (string, error) {
	line, _, ok := strings.Cut(string(body), "\n")
	if !ok {
		return "", fmt.Errorf("object body is not a fuss garage payload")
	}
	parts := strings.SplitN(line, " ", 4)
	if len(parts) != 4 || parts[0] != payloadMagic {
		return "", fmt.Errorf("object body is not a fuss garage payload")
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
