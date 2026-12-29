package main

import (
	"fmt"
	"strconv"
	"strings"
)

// Pin a5b4d63c, 4-drive defaults:
//   inlineBlock = 128 KiB (storage-class.go)
//   parity = 2, dataBlocks = 2, blockSize = 1 MiB
//   ShouldInline when ShardFileSize(object) <= 128 KiB
//   ShardFileSize(n) = ceil(n / 2) for n < 1 MiB
//   so objects <= 256 KiB are inline; 256 KiB + 1 is sharded.
const (
	inlineObjectMax = 256 * 1024
	smallObjectSize = 512
	shardObjectSize = 512 * 1024
	payloadMagic    = "FUSS1"
)

type payloadClass string

const (
	classInline payloadClass = "inline"
	classShard  payloadClass = "shard"
)

func classForKey(key string) (payloadClass, int, error) {
	n, err := keyIndex(key)
	if err != nil {
		return "", 0, err
	}
	if n%2 == 0 {
		return classInline, smallObjectSize, nil
	}
	return classShard, shardObjectSize, nil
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

func encodePayload(key, value string) ([]byte, payloadClass, error) {
	class, size, err := classForKey(key)
	if err != nil {
		return nil, "", err
	}
	header := payloadMagic + " " + string(class) + " " + value + "\n"
	if len(header) > size {
		return nil, "", fmt.Errorf("value too large for %s object", class)
	}
	buf := make([]byte, size)
	copy(buf, header)
	for i := len(header); i < size; i++ {
		buf[i] = 'x'
	}
	return buf, class, nil
}

func decodePayload(body []byte) (string, payloadClass, error) {
	line, _, _ := strings.Cut(string(body), "\n")
	parts := strings.SplitN(line, " ", 3)
	if len(parts) != 3 || parts[0] != payloadMagic {
		return "", "", fmt.Errorf("object body is not a fuss silo payload")
	}
	class := payloadClass(parts[1])
	if class != classInline && class != classShard {
		return "", "", fmt.Errorf("unknown payload class %q", parts[1])
	}
	return parts[2], class, nil
}
