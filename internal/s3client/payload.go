package s3client

import (
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
)

const payloadMagic = "fuss-v1"

func envelopePrefix(token string, padLen int, crc uint32) string {
	return fmt.Sprintf("%s|tok=%s|len=%d|crc=%08x|pad=", payloadMagic, token, padLen, crc)
}

// EncodePayload builds fuss-v1|tok={token}|len={N}|crc={CRC32}|pad={bytes}.
// size is the total body length. The CRC covers the pad bytes.
func EncodePayload(token string, size int) (Payload, error) {
	if strings.TrimSpace(token) == "" {
		return Payload{}, fmt.Errorf("s3client: empty payload token")
	}
	if strings.ContainsAny(token, "|=") {
		return Payload{}, fmt.Errorf("s3client: payload token %q contains a delimiter", token)
	}
	if size <= 0 {
		return Payload{}, fmt.Errorf("s3client: payload size must be > 0")
	}
	padLen := size
	for i := 0; i < 4; i++ {
		overhead := len(envelopePrefix(token, padLen, 0))
		next := size - overhead
		if next < 0 {
			return Payload{}, fmt.Errorf("s3client: payload size %d is smaller than envelope overhead %d", size, overhead)
		}
		if next == padLen {
			break
		}
		padLen = next
	}
	pad := make([]byte, padLen)
	for i := range pad {
		pad[i] = byte('a' + (i+len(token))%26)
	}
	sum := crc32.ChecksumIEEE(pad)
	body := append([]byte(envelopePrefix(token, padLen, sum)), pad...)
	if len(body) != size {
		return Payload{}, fmt.Errorf("s3client: encoded payload length %d, want %d", len(body), size)
	}
	digest := md5.Sum(body)
	return Payload{Body: body, MD5Hex: hex.EncodeToString(digest[:])}, nil
}

// DecodePayload verifies the envelope, CRC32, and returns the token.
func DecodePayload(body []byte) (string, error) {
	s := string(body)
	if !strings.HasPrefix(s, payloadMagic+"|") {
		return "", fmt.Errorf("s3client: payload magic mismatch")
	}
	parts := strings.SplitN(s, "|", 5)
	if len(parts) != 5 {
		return "", fmt.Errorf("s3client: payload envelope is truncated")
	}
	token, ok := strings.CutPrefix(parts[1], "tok=")
	if !ok || token == "" {
		return "", fmt.Errorf("s3client: payload token missing")
	}
	lenText, ok := strings.CutPrefix(parts[2], "len=")
	if !ok {
		return "", fmt.Errorf("s3client: payload length missing")
	}
	padLen, err := strconv.Atoi(lenText)
	if err != nil || padLen < 0 {
		return "", fmt.Errorf("s3client: payload length %q is invalid", lenText)
	}
	crcText, ok := strings.CutPrefix(parts[3], "crc=")
	if !ok || len(crcText) != 8 {
		return "", fmt.Errorf("s3client: payload crc missing")
	}
	wantCRC, err := strconv.ParseUint(crcText, 16, 32)
	if err != nil {
		return "", fmt.Errorf("s3client: payload crc %q is invalid", crcText)
	}
	pad, ok := strings.CutPrefix(parts[4], "pad=")
	if !ok {
		return "", fmt.Errorf("s3client: payload pad missing")
	}
	if len(pad) != padLen {
		return "", fmt.Errorf("s3client: payload pad length %d, want %d", len(pad), padLen)
	}
	if crc32.ChecksumIEEE([]byte(pad)) != uint32(wantCRC) {
		return "", fmt.Errorf("s3client: payload crc mismatch")
	}
	return token, nil
}

// NormalizeETag strips quotes and whitespace from an S3 ETag.
func NormalizeETag(etag string) string {
	return strings.Trim(strings.TrimSpace(etag), `"`)
}
