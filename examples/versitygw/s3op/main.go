// Command s3op is a stdlib-only Fuss exec_op driver for VersityGW S3 probes.
//
//	s3op put-new <baseURL> <key> <value> <access> <secret>
//	s3op get-new <baseURL> <key> <ignored> <access> <secret>
//	s3op put-preexisting <baseURL> <key> <value> <access> <secret>
//	s3op get-preexisting <baseURL> <key> <ignored> <access> <secret>
//	s3op init-preexisting <baseURL> <dataDir> <access> <secret>
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	region            = "us-east-1"
	defaultInfoExit   = 120
	preexistingBucket = "preexisting-bucket"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) < 1 {
		fmt.Fprintf(os.Stderr, "usage: s3op <op> ...\n")
		return 1
	}
	client := &http.Client{
		Timeout: 6 * time.Second,
		Transport: &http.Transport{
			DisableCompression: true,
			DisableKeepAlives:  true,
		},
	}

	switch args[0] {
	case "init-preexisting":
		if len(args) != 5 {
			fmt.Fprintf(os.Stderr, "usage: s3op init-preexisting <baseURL> <dataDir> <access> <secret>\n")
			return 1
		}
		return initPreexisting(client, args[1], args[2], args[3], args[4])

	case "put-new", "get-new", "put-preexisting", "get-preexisting":
		if len(args) != 6 {
			fmt.Fprintf(os.Stderr, "usage: s3op %s <baseURL> <key> <value> <access> <secret>\n", args[0])
			return 1
		}
		op, base, key, value, access, secret := args[0], args[1], args[2], args[3], args[4], args[5]
		if access == "" || secret == "" {
			fmt.Fprintf(os.Stderr, "access key and secret are required\n")
			return 1
		}
		n, err := parseKeyNum(key)
		if err != nil {
			fmt.Fprintf(os.Stderr, "key: %v\n", err)
			return 1
		}
		switch op {
		case "put-new":
			return putNew(client, base, "bucket-new-"+n, "obj-"+n, value, access, secret)
		case "get-new":
			return getObj(client, base, "bucket-new-"+n, "obj-"+n, access, secret)
		case "put-preexisting":
			return putObj(client, base, preexistingBucket, "obj-"+n, value, access, secret)
		case "get-preexisting":
			return getObj(client, base, preexistingBucket, "obj-"+n, access, secret)
		}
	}

	fmt.Fprintf(os.Stderr, "unknown op %q\n", args[0])
	return 1
}

func parseKeyNum(key string) (string, error) {
	n, ok := strings.CutPrefix(key, "k")
	if !ok || n == "" {
		return "", fmt.Errorf("%q is not k<n>", key)
	}
	for _, c := range n {
		if c < '0' || c > '9' {
			return "", fmt.Errorf("%q is not k<n>", key)
		}
	}
	return n, nil
}

func initPreexisting(client *http.Client, base, dataDir, access, secret string) int {
	code, body, err := do(client, http.MethodPut, base+"/"+preexistingBucket, nil, access, secret)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create preexisting bucket: %v\n", err)
		return 1
	}
	if code != http.StatusOK && !isBucketExists(code, body) {
		fmt.Fprintf(os.Stderr, "create preexisting bucket: HTTP %d: %s\n", code, string(body))
		return 1
	}
	if err := syncDir(filepath.Join(dataDir, preexistingBucket)); err != nil {
		fmt.Fprintf(os.Stderr, "sync preexisting bucket dir: %v\n", err)
		return 1
	}
	if err := syncDir(dataDir); err != nil {
		fmt.Fprintf(os.Stderr, "sync root dir: %v\n", err)
		return 1
	}
	return 0
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func isBucketExists(code int, body []byte) bool {
	if code != http.StatusConflict {
		return false
	}
	return bytes.Contains(body, []byte("BucketAlreadyExists")) ||
		bytes.Contains(body, []byte("BucketAlreadyOwnedByYou"))
}

func putNew(client *http.Client, base, bucket, objectKey, value, access, secret string) int {
	if value == "" {
		fmt.Fprintf(os.Stderr, "empty payload\n")
		return 1
	}
	code, body, err := do(client, http.MethodPut, base+"/"+bucket, nil, access, secret)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create bucket: %v\n", err)
		return infoExit()
	}
	switch {
	case code == http.StatusOK:
	case isBucketExists(code, body):
	case code >= 400 && code < 500:
		fmt.Fprintf(os.Stderr, "create bucket: HTTP %d\n", code)
		return 1
	default:
		fmt.Fprintf(os.Stderr, "create bucket: HTTP %d\n", code)
		return infoExit()
	}
	return putObj(client, base, bucket, objectKey, value, access, secret)
}

func putObj(client *http.Client, base, bucket, objectKey, value, access, secret string) int {
	if value == "" {
		fmt.Fprintf(os.Stderr, "empty payload\n")
		return 1
	}
	code, _, err := do(client, http.MethodPut, base+"/"+bucket+"/"+objectKey, []byte(value), access, secret)
	if err != nil {
		fmt.Fprintf(os.Stderr, "put object: %v\n", err)
		return infoExit()
	}
	if code == http.StatusOK {
		return 0
	}
	if code >= 400 && code < 500 {
		fmt.Fprintf(os.Stderr, "put object: HTTP %d\n", code)
		return 1
	}
	fmt.Fprintf(os.Stderr, "put object: HTTP %d\n", code)
	return infoExit()
}

func getObj(client *http.Client, base, bucket, objectKey, access, secret string) int {
	code, _, err := do(client, http.MethodHead, base+"/"+bucket, nil, access, secret)
	if err != nil {
		fmt.Fprintf(os.Stderr, "head bucket: %v\n", err)
		return 1
	}
	if code == http.StatusNotFound {
		return 0
	}
	if code != http.StatusOK {
		fmt.Fprintf(os.Stderr, "head bucket: HTTP %d\n", code)
		return 1
	}
	code, body, err := do(client, http.MethodGet, base+"/"+bucket+"/"+objectKey, nil, access, secret)
	if err != nil {
		fmt.Fprintf(os.Stderr, "get object: %v\n", err)
		return 1
	}
	if code == http.StatusNotFound {
		return 0
	}
	if code != http.StatusOK {
		fmt.Fprintf(os.Stderr, "get object: HTTP %d\n", code)
		return 1
	}
	if _, err := os.Stdout.Write(body); err != nil {
		fmt.Fprintf(os.Stderr, "stdout: %v\n", err)
		return 1
	}
	return 0
}

func infoExit() int {
	if v := os.Getenv("FUSS_INFO_EXIT_CODE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return defaultInfoExit
}

func do(client *http.Client, method, rawURL string, body []byte, access, secret string) (int, []byte, error) {
	req, err := http.NewRequest(method, rawURL, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.ContentLength = int64(len(body))
	req.Host = req.URL.Host
	sign(req, body, access, secret)
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	buf, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, buf, nil
}

func sign(req *http.Request, body []byte, access, secret string) {
	now := time.Now().UTC()
	date := now.Format("20060102")
	amz := now.Format("20060102T150405Z")
	sum := sha256.Sum256(body)
	payload := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Date", amz)
	req.Header.Set("X-Amz-Content-Sha256", payload)
	host := req.URL.Host
	signed := "host;x-amz-content-sha256;x-amz-date"
	canonHeaders := "host:" + host + "\n" +
		"x-amz-content-sha256:" + payload + "\n" +
		"x-amz-date:" + amz + "\n"
	uri := uriEncodePath(req.URL.Path)
	if uri == "" {
		uri = "/"
	}
	canon := strings.Join([]string{
		req.Method,
		uri,
		"",
		canonHeaders,
		signed,
		payload,
	}, "\n")
	scope := date + "/" + region + "/s3/aws4_request"
	canonHash := sha256.Sum256([]byte(canon))
	stringToSign := "AWS4-HMAC-SHA256\n" + amz + "\n" + scope + "\n" + hex.EncodeToString(canonHash[:])
	signingKey := deriveSigningKey(secret, date)
	sig := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		access, scope, signed, sig,
	))
}

func deriveSigningKey(secret, date string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), []byte(date))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte("s3"))
	return hmacSHA256(kService, []byte("aws4_request"))
}

func hmacSHA256(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}

func uriEncodePath(p string) string {
	segs := strings.Split(p, "/")
	for i, seg := range segs {
		segs[i] = uriEncode(seg)
	}
	return strings.Join(segs, "/")
}

func uriEncode(s string) string {
	var buf strings.Builder
	for _, b := range []byte(s) {
		if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '-' || b == '_' || b == '.' || b == '~' {
			buf.WriteByte(b)
		} else {
			fmt.Fprintf(&buf, "%%%02X", b)
		}
	}
	return buf.String()
}
