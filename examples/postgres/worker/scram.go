package main

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	scramMechanismSHA256 = "SCRAM-SHA-256"
	scramGS2Header       = "n,,"
	scramGS2HeaderB64    = "biws" // base64("n,,")
	scramMaxIterations   = 10_000_000
)

// md5Password computes PostgreSQL's legacy MD5 password response:
// "md5" + hex(md5(hex(md5(password + user)) + salt)).
func md5Password(user, password string, salt [4]byte) string {
	inner := md5.Sum([]byte(password + user))
	innerHex := hex.EncodeToString(inner[:])
	outerInput := make([]byte, len(innerHex)+len(salt))
	copy(outerInput, innerHex)
	copy(outerInput[len(innerHex):], salt[:])
	outer := md5.Sum(outerInput)
	return "md5" + hex.EncodeToString(outer[:])
}

// pbkdf2SHA256 derives one 32-byte key block using PBKDF2-HMAC-SHA256 (RFC 2898).
func pbkdf2SHA256(password, salt []byte, iter int) []byte {
	mac := hmac.New(sha256.New, password)
	mac.Write(salt)
	var block [4]byte
	binary.BigEndian.PutUint32(block[:], 1)
	mac.Write(block[:])
	u := mac.Sum(nil)

	out := make([]byte, len(u))
	copy(out, u)
	for i := 1; i < iter; i++ {
		mac.Reset()
		mac.Write(u)
		u = mac.Sum(u[:0])
		for j := range out {
			out[j] ^= u[j]
		}
	}
	return out
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

type scramClient struct {
	password        string
	clientNonce     string
	clientFirstBare string
	expectedSig     []byte
}

func newSCRAMClient(password string) (*scramClient, error) {
	var raw [18]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("scram: generate nonce: %w", err)
	}
	nonce := base64.StdEncoding.EncodeToString(raw[:])
	return newSCRAMClientWithNonce(password, nonce), nil
}

func newSCRAMClientWithNonce(password, clientNonce string) *scramClient {
	bare := "n=,r=" + clientNonce
	return &scramClient{
		password:        password,
		clientNonce:     clientNonce,
		clientFirstBare: bare,
	}
}

func (c *scramClient) clientFirstMessage() string {
	return scramGS2Header + c.clientFirstBare
}

func (c *scramClient) processServerFirst(serverFirst string) (string, error) {
	attrs, err := parseSCRAMAttrs(serverFirst)
	if err != nil {
		return "", fmt.Errorf("scram: server-first: %w", err)
	}
	serverNonce := attrs["r"]
	if !strings.HasPrefix(serverNonce, c.clientNonce) || len(serverNonce) <= len(c.clientNonce) {
		return "", errors.New("scram: server nonce does not extend client nonce")
	}
	saltB64, ok := attrs["s"]
	if !ok || saltB64 == "" {
		return "", errors.New("scram: missing salt")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return "", fmt.Errorf("scram: decode salt: %w", err)
	}
	iterStr, ok := attrs["i"]
	if !ok || iterStr == "" {
		return "", errors.New("scram: missing iteration count")
	}
	iter, err := strconv.Atoi(iterStr)
	if err != nil || iter < 1 || iter > scramMaxIterations {
		return "", fmt.Errorf("scram: invalid iteration count %q", iterStr)
	}

	saltedPassword := pbkdf2SHA256([]byte(c.password), salt, iter)
	clientKey := hmacSHA256(saltedPassword, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)

	clientFinalWithoutProof := "c=" + scramGS2HeaderB64 + ",r=" + serverNonce
	authMessage := c.clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof

	clientSignature := hmacSHA256(storedKey[:], []byte(authMessage))
	clientProof := make([]byte, len(clientKey))
	for i := range clientKey {
		clientProof[i] = clientKey[i] ^ clientSignature[i]
	}

	serverKey := hmacSHA256(saltedPassword, []byte("Server Key"))
	c.expectedSig = hmacSHA256(serverKey, []byte(authMessage))

	return clientFinalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(clientProof), nil
}

func (c *scramClient) verifyServerFinal(serverFinal string) error {
	attrs, err := parseSCRAMAttrs(serverFinal)
	if err != nil {
		return fmt.Errorf("scram: server-final: %w", err)
	}
	if errVal, hasErr := attrs["e"]; hasErr {
		return fmt.Errorf("scram: server error: %s", errVal)
	}
	vB64, ok := attrs["v"]
	if !ok || vB64 == "" {
		return errors.New("scram: missing server signature")
	}
	gotSig, err := base64.StdEncoding.DecodeString(vB64)
	if err != nil {
		return fmt.Errorf("scram: decode server signature: %w", err)
	}
	if len(c.expectedSig) == 0 || !hmac.Equal(gotSig, c.expectedSig) {
		return errors.New("scram: server signature mismatch")
	}
	return nil
}

func parseSCRAMAttrs(msg string) (map[string]string, error) {
	if msg == "" {
		return nil, errors.New("empty message")
	}
	parts := strings.Split(msg, ",")
	attrs := make(map[string]string, len(parts))
	for _, p := range parts {
		if len(p) < 2 || p[1] != '=' {
			return nil, fmt.Errorf("malformed attribute %q", p)
		}
		attrs[p[:1]] = p[2:]
	}
	return attrs, nil
}
