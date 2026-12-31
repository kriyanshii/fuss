package s3client

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const maxObjectGet = 8 << 20

// Client is a path-style SigV4 S3 client. It never retries.
type Client struct {
	cfg  Config
	http *http.Client
	now  func() time.Time
}

// NewClient builds a client with retries and redirects disabled.
func NewClient(cfg Config) (*Client, error) {
	cfg.Bucket = strings.TrimSpace(cfg.Bucket)
	cfg.Region = strings.TrimSpace(cfg.Region)
	cfg.AccessKey = strings.TrimSpace(cfg.AccessKey)
	cfg.SecretKey = strings.TrimSpace(cfg.SecretKey)
	if cfg.Bucket == "" {
		return nil, fmt.Errorf("s3client: bucket is required")
	}
	if cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, fmt.Errorf("s3client: access_key and secret_key are required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 3 * time.Second
	}
	if cfg.PayloadBytes <= 0 {
		cfg.PayloadBytes = 256
	}
	return &Client{
		cfg: cfg,
		http: &http.Client{
			Timeout: cfg.RequestTimeout,
			Transport: &http.Transport{
				DisableCompression: true,
				DisableKeepAlives:  true,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		now: time.Now,
	}, nil
}

// CloseIdleConnections releases pooled sockets.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.http != nil {
		c.http.CloseIdleConnections()
	}
}

// Config returns the normalized client configuration.
func (c *Client) Config() Config {
	return c.cfg
}

// EnsureBucket creates the configured bucket on endpoint. Existing buckets succeed.
func (c *Client) EnsureBucket(ctx context.Context, endpoint string) error {
	status, body, _, err := c.do(ctx, endpoint, http.MethodPut, "/"+c.cfg.Bucket, "", nil, nil)
	if err != nil {
		return err
	}
	switch {
	case status == http.StatusOK:
		return nil
	case status == http.StatusConflict:
		return nil
	case bytes.Contains(body, []byte("BucketAlreadyOwnedByYou")) || bytes.Contains(body, []byte("BucketAlreadyExists")):
		return nil
	default:
		return fmt.Errorf("s3client: create bucket: HTTP %d %s", status, bytes.TrimSpace(body))
	}
}

// Execute performs one signed HTTP round trip against endpoint.
func (c *Client) Execute(ctx context.Context, endpoint string, in OpInput) OpOutput {
	endpoint = strings.TrimRight(strings.TrimSpace(endpoint), "/")
	out := OpOutput{Endpoint: endpoint}
	if endpoint == "" {
		out.Class = OutcomeProtocolError
		out.Err = "missing endpoint"
		return out
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return withEndpoint(classifyTransport(err), endpoint)
	}

	var (
		method  string
		path    string
		query   string
		body    []byte
		headers http.Header
		payload Payload
		err     error
	)
	switch in.Kind {
	case OpGet:
		method, path = http.MethodGet, c.objectPath(in.Key)
	case OpDelete:
		method, path = http.MethodDelete, c.objectPath(in.Key)
	case OpListV2:
		method, path = http.MethodGet, "/"+c.cfg.Bucket
		query = "list-type=2"
		if in.Prefix != "" {
			query += "&prefix=" + url.QueryEscape(in.Prefix)
		}
	case OpPut, OpPutIfAbsent, OpPutIfMatch:
		payload, err = EncodePayload(in.ValueToken, c.cfg.PayloadBytes)
		if err != nil {
			out.Class = OutcomeProtocolError
			out.Err = err.Error()
			return out
		}
		body = payload.Body
		method, path = http.MethodPut, c.objectPath(in.Key)
		headers = make(http.Header)
		sum := md5.Sum(body)
		headers.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
		if in.Kind == OpPutIfAbsent {
			headers.Set("If-None-Match", "*")
		}
		if in.Kind == OpPutIfMatch {
			headers.Set("If-Match", `"`+NormalizeETag(in.ExpectedETag)+`"`)
		}
	default:
		out.Class = OutcomeProtocolError
		out.Err = fmt.Sprintf("unsupported op %q", in.Kind)
		return out
	}

	status, respBody, respHeader, err := c.do(ctx, endpoint, method, path, query, body, headers)
	if err != nil {
		return withEndpoint(classifyTransport(err), endpoint)
	}
	code := parseS3Code(respBody)
	classified := classifyResponse(in.Kind, status, code, respBody)
	classified.Endpoint = endpoint
	classified.ETag = NormalizeETag(respHeader.Get("ETag"))

	switch in.Kind {
	case OpGet:
		if classified.Class != OutcomeOK {
			return classified
		}
		if len(respBody) > maxObjectGet {
			classified.Class = OutcomeCorruptBody
			classified.Err = fmt.Sprintf("object body exceeds %d bytes", maxObjectGet)
			return classified
		}
		if cl := respHeader.Get("Content-Length"); cl != "" {
			var n int
			if _, scanErr := fmt.Sscanf(cl, "%d", &n); scanErr == nil && n != len(respBody) {
				classified.Class = OutcomeCorruptBody
				classified.Err = fmt.Sprintf("content-length %d, body %d", n, len(respBody))
				return classified
			}
		}
		token, decErr := DecodePayload(respBody)
		if decErr != nil {
			classified.Class = OutcomeCorruptBody
			classified.Err = decErr.Error()
			return classified
		}
		classified.ValueToken = token
		return classified
	case OpListV2:
		if classified.Class != OutcomeOK {
			return classified
		}
		keys, listErr := parseListKeys(respBody)
		if listErr != nil {
			classified.Class = OutcomeProtocolError
			classified.Err = listErr.Error()
			return classified
		}
		classified.ListedKeys = keys
		return classified
	default:
		return classified
	}
}

func (c *Client) objectPath(key string) string {
	return "/" + c.cfg.Bucket + "/" + strings.TrimPrefix(key, "/")
}

func (c *Client) do(ctx context.Context, endpoint, method, path, rawQuery string, body []byte, extra http.Header) (int, []byte, http.Header, error) {
	base := strings.TrimSpace(endpoint)
	if base != "" && !strings.Contains(base, "://") {
		base = "http://" + base
	}
	u := strings.TrimRight(base, "/") + path
	if rawQuery != "" {
		u += "?" + rawQuery
	}
	var rdr io.Reader
	if body != nil {
		rdr = io.NopCloser(bytes.NewReader(body))
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rdr)
	if err != nil {
		return 0, nil, nil, err
	}
	if body != nil {
		req.ContentLength = int64(len(body))
		req.GetBody = nil
	}
	for k, vs := range extra {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Host = req.URL.Host
	signRequest(req, body, c.cfg.AccessKey, c.cfg.SecretKey, c.cfg.Region, c.now())
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	buf, err := io.ReadAll(io.LimitReader(resp.Body, maxObjectGet+1))
	if err != nil {
		return resp.StatusCode, buf, resp.Header.Clone(), err
	}
	return resp.StatusCode, buf, resp.Header.Clone(), nil
}

type listBucketResult struct {
	IsTruncated bool `xml:"IsTruncated"`
	Contents    []struct {
		Key string `xml:"Key"`
	} `xml:"Contents"`
}

func parseListKeys(body []byte) ([]string, error) {
	var parsed listBucketResult
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("s3client: list xml: %w", err)
	}
	if parsed.IsTruncated {
		return nil, fmt.Errorf("s3client: list truncated")
	}
	keys := make([]string, 0, len(parsed.Contents))
	for _, obj := range parsed.Contents {
		keys = append(keys, obj.Key)
	}
	return keys, nil
}

func withEndpoint(out OpOutput, endpoint string) OpOutput {
	out.Endpoint = endpoint
	return out
}
