package main

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestConditionalProbeSequence(t *testing.T) {
	h := httptest.NewServer(newStore())
	defer h.Close()
	key := "/fuss-t4/.t4-conditional-probe/node-0"
	put(t, h.URL+key, bytes.NewReader([]byte("1")), "If-None-Match", "*", http.StatusOK)
	etag1 := put(t, h.URL+key, bytes.NewReader([]byte("2")), "If-None-Match", "*", http.StatusConflict)
	if etag1 != "" {
		t.Fatal("conflict returned an etag")
	}
	if code := errorCode(t, h.Client(), h.URL+key, "2", "If-None-Match", "*"); code != "ConditionalRequestConflict" {
		t.Fatalf("code %s", code)
	}
	etag1 = headerGet(t, h.URL+key)
	if etag1 == "" {
		t.Fatal("empty etag")
	}
	etag2 := put(t, h.URL+key, bytes.NewReader([]byte("3")), "If-Match", etag1, http.StatusOK)
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("etag did not move: %q %q", etag1, etag2)
	}
	put(t, h.URL+key, bytes.NewReader([]byte("4")), "If-Match", etag1, http.StatusPreconditionFailed)
	if code := errorCode(t, h.Client(), h.URL+key, "4", "If-Match", etag1); code != "PreconditionFailed" {
		t.Fatalf("code %s", code)
	}
	body, etag := get(t, h.URL+key)
	if string(body) != "3" || etag != etag2 {
		t.Fatalf("body %q etag %q", body, etag)
	}
	unquoted := strings.Trim(etag2, `"`)
	moved := put(t, h.URL+key, bytes.NewReader([]byte("5")), "If-Match", unquoted, http.StatusOK)
	if moved == etag2 {
		t.Fatal("unquoted match did not write")
	}
}

func TestAWSChunkedPutIfAbsent(t *testing.T) {
	h := httptest.NewServer(newStore())
	defer h.Close()
	payload := "1;chunk-signature=abc\r\n1\r\n0;chunk-signature=def\r\n\r\n"
	req, err := http.NewRequest(http.MethodPut, h.URL+"/fuss-t4/leader-lock", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("If-None-Match", "*")
	req.Header.Set("X-Amz-Content-Sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
	req.Header.Set("Content-Encoding", "aws-chunked")
	res, err := h.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("chunked put %d", res.StatusCode)
	}
	body, _ := get(t, h.URL+"/fuss-t4/leader-lock")
	if string(body) != "1" {
		t.Fatalf("decoded %q", body)
	}
	req, err = http.NewRequest(http.MethodPut, h.URL+"/fuss-t4/leader-lock", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("If-None-Match", "*")
	req.Header.Set("X-Amz-Content-Sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
	res, err = h.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusConflict || !strings.Contains(string(raw), "ConditionalRequestConflict") {
		t.Fatalf("second chunked put %d %s", res.StatusCode, raw)
	}
}

func TestListEncodingTypeURL(t *testing.T) {
	h := httptest.NewServer(newStore())
	defer h.Close()
	put(t, h.URL+"/fuss-t4/trials/wal/0000000001/00000000000000000048", bytes.NewReader([]byte("seg")), "", "", http.StatusOK)
	res, err := h.Client().Get(h.URL + "/fuss-t4?list-type=2&encoding-type=url&prefix=trials/")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	body := string(raw)
	if !strings.Contains(body, "<EncodingType>url</EncodingType>") {
		t.Fatalf("missing encoding type: %s", body)
	}
	if !strings.Contains(body, "trials%2Fwal%2F0000000001%2F00000000000000000048") {
		t.Fatalf("key not url-encoded: %s", body)
	}
}

func TestListDeleteAndMultipart(t *testing.T) {
	h := httptest.NewServer(newStore())
	defer h.Close()
	put(t, h.URL+"/fuss-t4/a/one", bytes.NewReader([]byte("one")), "", "", http.StatusOK)
	put(t, h.URL+"/fuss-t4/a/two", bytes.NewReader([]byte("two")), "", "", http.StatusOK)
	put(t, h.URL+"/fuss-t4/b", bytes.NewReader([]byte("b")), "", "", http.StatusOK)
	res, err := h.Client().Get(h.URL + "/fuss-t4?list-type=2&prefix=a/")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.Contains(string(raw), ">a/one<") || strings.Contains(string(raw), ">b<") {
		t.Fatalf("list %d %s", res.StatusCode, raw)
	}
	empty, err := h.Client().Get(h.URL + "/fuss-t4?list-type=2&prefix=missing/")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(empty.Body)
	_ = empty.Body.Close()
	if strings.Contains(string(raw), "<Contents>") {
		t.Fatalf("empty prefix listed %s", raw)
	}
	req, err := http.NewRequest(http.MethodPost, h.URL+"/fuss-t4?delete", strings.NewReader(
		`<Delete><Object><Key>a/one</Key></Object></Delete>`))
	if err != nil {
		t.Fatal(err)
	}
	res, err = h.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("delete many %d", res.StatusCode)
	}
	res, err = h.Client().Get(h.URL + "/fuss-t4/a/one")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("deleted key status %d", res.StatusCode)
	}

	req, err = http.NewRequest(http.MethodPost, h.URL+"/fuss-t4/seg?uploads", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("If-None-Match", "*")
	res, err = h.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(res.Body)
	_ = res.Body.Close()
	var init struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(raw, &init); err != nil || init.UploadID == "" {
		t.Fatalf("initiate %s %v", raw, err)
	}
	part, err := http.NewRequest(http.MethodPut, h.URL+"/fuss-t4/seg?uploadId="+init.UploadID+"&partNumber=1", strings.NewReader("wal"))
	if err != nil {
		t.Fatal(err)
	}
	res, err = h.Client().Do(part)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	partETag := res.Header.Get("ETag")
	done, err := http.NewRequest(http.MethodPost, h.URL+"/fuss-t4/seg?uploadId="+init.UploadID, strings.NewReader(
		`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>`+partETag+`</ETag></Part></CompleteMultipartUpload>`))
	if err != nil {
		t.Fatal(err)
	}
	res, err = h.Client().Do(done)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("complete %d", res.StatusCode)
	}
	body, _ := get(t, h.URL+"/fuss-t4/seg")
	if string(body) != "wal" {
		t.Fatalf("multipart body %q", body)
	}
	req, err = http.NewRequest(http.MethodPost, h.URL+"/fuss-t4/seg?uploads", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("If-None-Match", "*")
	res, err = h.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err := xml.Unmarshal(raw, &init); err != nil {
		t.Fatal(err)
	}
	part, err = http.NewRequest(http.MethodPut, h.URL+"/fuss-t4/seg?uploadId="+init.UploadID+"&partNumber=1", strings.NewReader("nope"))
	if err != nil {
		t.Fatal(err)
	}
	res, err = h.Client().Do(part)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	done, err = http.NewRequest(http.MethodPost, h.URL+"/fuss-t4/seg?uploadId="+init.UploadID, strings.NewReader(
		`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>`))
	if err != nil {
		t.Fatal(err)
	}
	res, err = h.Client().Do(done)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(res.Body)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusConflict || !strings.Contains(string(raw), "ConditionalRequestConflict") {
		t.Fatalf("second multipart %d %s", res.StatusCode, raw)
	}
	body, _ = get(t, h.URL+"/fuss-t4/seg")
	if string(body) != "wal" {
		t.Fatalf("conflict overwrote %q", body)
	}
}

func TestLeaderLockWritesNodeFile(t *testing.T) {
	path := t.TempDir() + "/leader_node"
	t.Setenv("T4_LEADER_FILE", path)
	h := httptest.NewServer(newStore())
	defer h.Close()
	put(t, h.URL+"/fuss-t4/trials/one/leader-lock", strings.NewReader(`{"node_id":"node-0"}`), "If-None-Match", "*", http.StatusOK)
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "node_0\n" {
		t.Fatalf("leader file %q", got)
	}
	put(t, h.URL+"/fuss-t4/trials/one/leader-lock", strings.NewReader(`{"node_id":"node-1"}`), "If-None-Match", "*", http.StatusConflict)
	got, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "node_0\n" {
		t.Fatalf("rejected put changed leader file %q", got)
	}
}

func put(t *testing.T, url string, body io.Reader, header, value string, want int) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, url, body)
	if err != nil {
		t.Fatal(err)
	}
	if header != "" {
		req.Header.Set(header, value)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		raw, _ := io.ReadAll(res.Body)
		t.Fatalf("PUT %s: %d %s, want %d", url, res.StatusCode, raw, want)
	}
	return res.Header.Get("ETag")
}

func get(t *testing.T, url string) ([]byte, string) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET %d %s", res.StatusCode, raw)
	}
	return raw, res.Header.Get("ETag")
}

func headerGet(t *testing.T, url string) string {
	t.Helper()
	_, etag := get(t, url)
	return etag
}

func errorCode(t *testing.T, c *http.Client, url, body, header, value string) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(header, value)
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	var doc struct {
		Code string `xml:"Code"`
	}
	if err := xml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc.Code
}
