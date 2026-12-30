package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const s3Region = "us-east-1"

type s3Client struct {
	base   string
	bucket string
	access string
	secret string
	http   *http.Client
}

func newS3Client(target, bucket, access, secret string, timeout time.Duration) *s3Client {
	base := strings.TrimSpace(target)
	if base != "" && !strings.Contains(base, "://") {
		base = "http://" + base
	}
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	return &s3Client{
		base:   strings.TrimRight(base, "/"),
		bucket: bucket,
		access: access,
		secret: secret,
		http: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				DisableCompression: true,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (c *s3Client) closeIdle() {
	if c == nil || c.http == nil {
		return
	}
	c.http.CloseIdleConnections()
}

func (c *s3Client) createBucket(ctx context.Context) error {
	code, body, err := c.do(ctx, http.MethodPut, "/"+c.bucket, "", nil)
	if err != nil {
		return err
	}
	switch {
	case code == http.StatusOK:
		return nil
	case code == http.StatusConflict:
		return nil
	case bytes.Contains(body, []byte("BucketAlreadyOwnedByYou")) || bytes.Contains(body, []byte("BucketAlreadyExists")):
		return nil
	default:
		return fmt.Errorf("create bucket: HTTP %d %s", code, bytes.TrimSpace(body))
	}
}

func (c *s3Client) putObject(ctx context.Context, key string, body []byte) (int, error) {
	code, _, err := c.do(ctx, http.MethodPut, "/"+c.bucket+"/"+key, "", body)
	return code, err
}

func (c *s3Client) getObject(ctx context.Context, key string) (int, []byte, error) {
	return c.do(ctx, http.MethodGet, "/"+c.bucket+"/"+key, "", nil)
}

func (c *s3Client) listKeys(ctx context.Context) (map[string]struct{}, error) {
	keys := make(map[string]struct{})
	token := ""
	for {
		query := "list-type=2"
		if token != "" {
			query += "&continuation-token=" + url.QueryEscape(token)
		}
		code, body, err := c.do(ctx, http.MethodGet, "/"+c.bucket, query, nil)
		if err != nil {
			return nil, err
		}
		if code != http.StatusOK {
			return nil, fmt.Errorf("list: HTTP %d %s", code, bytes.TrimSpace(body))
		}
		var parsed listBucketResult
		if err := xml.Unmarshal(body, &parsed); err != nil {
			return nil, fmt.Errorf("list xml: %w", err)
		}
		for _, obj := range parsed.Contents {
			keys[obj.Key] = struct{}{}
		}
		if !parsed.IsTruncated || parsed.NextContinuationToken == "" {
			return keys, nil
		}
		token = parsed.NextContinuationToken
	}
}

type listBucketResult struct {
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
	Contents              []struct {
		Key string `xml:"Key"`
	} `xml:"Contents"`
}

func (c *s3Client) do(ctx context.Context, method, path, rawQuery string, body []byte) (int, []byte, error) {
	u := c.base + path
	if rawQuery != "" {
		u += "?" + rawQuery
	}
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	req.Host = req.URL.Host
	signS3(req, body, c.access, c.secret)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	buf, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return resp.StatusCode, buf, err
	}
	return resp.StatusCode, buf, nil
}

func signS3(req *http.Request, body []byte, access, secret string) {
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
		canonicalQuery(req.URL.Query()),
		canonHeaders,
		signed,
		payload,
	}, "\n")
	scope := date + "/" + s3Region + "/s3/aws4_request"
	canonHash := sha256.Sum256([]byte(canon))
	stringToSign := "AWS4-HMAC-SHA256\n" + amz + "\n" + scope + "\n" + hex.EncodeToString(canonHash[:])
	signingKey := deriveSigningKey(secret, date)
	sig := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		access, scope, signed, sig,
	))
}

func canonicalQuery(values url.Values) string {
	if len(values) == 0 {
		return ""
	}
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vs := append([]string(nil), values[k]...)
		sort.Strings(vs)
		for _, v := range vs {
			parts = append(parts, uriEncode(k)+"="+uriEncode(v))
		}
	}
	return strings.Join(parts, "&")
}

func deriveSigningKey(secret, date string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secret), []byte(date))
	kRegion := hmacSHA256(kDate, []byte(s3Region))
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
