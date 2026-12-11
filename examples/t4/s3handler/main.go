// Command s3handler is a small S3 endpoint for the t4 scenarios.
// It enforces If-None-Match and If-Match. A conflicting If-None-Match
// returns 409 ConditionalRequestConflict. A failed If-Match returns
// 412 PreconditionFailed. Those are the codes t4's S3 client treats as
// a lost conditional race.
package main

import (
	"bufio"
	"bytes"
	"crypto/md5"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxBody = 64 << 20

func main() {
	addr := flag.String("listen", "127.0.0.1:19090", "listen address")
	flag.Parse()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("s3handler listening on %s", ln.Addr())
	log.Fatal(http.Serve(ln, newStore()))
}

type object struct {
	body []byte
	etag string
	mod  time.Time
}

type partUpload struct {
	bucket  string
	key     string
	parts   map[int][]byte
	ifMatch string
	ifNone  string
}

type store struct {
	mu   sync.Mutex
	objs map[string]object
	ups  map[string]*partUpload
	next uint64
}

func newStore() *store {
	return &store{objs: map[string]object{}, ups: map[string]*partUpload{}}
}

func objKey(bucket, key string) string { return bucket + "\x00" + key }

func (s *store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	bucket, key := splitPath(r.URL.EscapedPath())
	q := r.URL.Query()
	switch {
	case r.URL.Path == "/" || r.URL.Path == "":
		s.listBuckets(w)
	case r.Method == http.MethodHead && key == "":
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet && key == "" && q.Has("location"):
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+
			`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></LocationConstraint>`)
	case r.Method == http.MethodGet && key == "":
		s.list(w, r, bucket)
	case r.Method == http.MethodPut && key == "":
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodPost && q.Has("delete"):
		s.deleteMany(w, r, bucket)
	case r.Method == http.MethodPost && q.Has("uploads"):
		s.initiate(w, r, bucket, key)
	case r.Method == http.MethodPut && q.Get("uploadId") != "" && q.Get("partNumber") != "":
		s.putPart(w, r, q.Get("uploadId"), q.Get("partNumber"))
	case r.Method == http.MethodPost && q.Get("uploadId") != "":
		s.complete(w, r, bucket, key, q.Get("uploadId"))
	case r.Method == http.MethodDelete && q.Get("uploadId") != "":
		s.abort(w, q.Get("uploadId"))
	case r.Method == http.MethodPut && key != "":
		s.put(w, r, bucket, key)
	case r.Method == http.MethodGet && key != "":
		s.get(w, r, bucket, key, false)
	case r.Method == http.MethodHead && key != "":
		s.get(w, r, bucket, key, true)
	case r.Method == http.MethodDelete && key != "":
		s.del(w, bucket, key)
	default:
		writeErr(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "method not allowed", bucket, key)
	}
}

func splitPath(escaped string) (bucket, key string) {
	escaped = strings.TrimPrefix(escaped, "/")
	bucket, key, _ = strings.Cut(escaped, "/")
	if b, err := url.PathUnescape(bucket); err == nil {
		bucket = b
	}
	if k, err := url.PathUnescape(key); err == nil {
		key = k
	}
	return bucket, key
}

func (s *store) put(w http.ResponseWriter, r *http.Request, bucket, key string) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "InvalidRequest", err.Error(), bucket, key)
		return
	}
	ifMatch := r.Header.Get("If-Match")
	ifNone := r.Header.Get("If-None-Match")
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, exists := s.objs[objKey(bucket, key)]
	if status, code, msg := condition(exists, cur.etag, ifMatch, ifNone); status != 0 {
		writeErr(w, status, code, msg, bucket, key)
		return
	}
	etag := etagOf(body)
	s.objs[objKey(bucket, key)] = object{body: body, etag: etag, mod: time.Now().UTC()}
	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
	noteLeader(key, body)
}

// noteLeader records a successful leader-lock put for fuss target: leader.
// T4_LEADER_FILE is read by the handler process, which is not in a t4 process group.
// The file is left unchanged when the variable is empty or the body has no node_id.
func noteLeader(key string, body []byte) {
	path := os.Getenv("T4_LEADER_FILE")
	if path == "" || !strings.HasSuffix(key, "leader-lock") {
		return
	}
	var rec struct {
		NodeID string `json:"node_id"`
	}
	if json.Unmarshal(body, &rec) != nil || rec.NodeID == "" {
		return
	}
	name := strings.ReplaceAll(rec.NodeID, "-", "_")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(name+"\n"), 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}

func (s *store) get(w http.ResponseWriter, r *http.Request, bucket, key string, head bool) {
	s.mu.Lock()
	ob, ok := s.objs[objKey(bucket, key)]
	s.mu.Unlock()
	if !ok {
		writeErr(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", bucket, key)
		return
	}
	body := ob.body
	status := http.StatusOK
	if rng := r.Header.Get("Range"); rng != "" {
		start, end, ok := parseRange(rng, len(ob.body))
		if !ok {
			writeErr(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "invalid range", bucket, key)
			return
		}
		body = ob.body[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(ob.body)))
		status = http.StatusPartialContent
	}
	w.Header().Set("ETag", ob.etag)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("Last-Modified", ob.mod.Format(http.TimeFormat))
	w.Header().Set("Content-Type", "application/octet-stream")
	if head {
		w.WriteHeader(status)
		return
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (s *store) del(w http.ResponseWriter, bucket, key string) {
	s.mu.Lock()
	delete(s.objs, objKey(bucket, key))
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *store) listBuckets(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+
		`<ListAllMyBucketsResult><Buckets></Buckets></ListAllMyBucketsResult>`)
}

func (s *store) list(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 && n < maxKeys {
			maxKeys = n
		}
	}
	token := q.Get("continuation-token")
	if token == "" {
		token = q.Get("marker")
	}
	encode := q.Get("encoding-type") == "url"
	s.mu.Lock()
	var keys []string
	for id, ob := range s.objs {
		b, k, _ := strings.Cut(id, "\x00")
		if b != bucket || !strings.HasPrefix(k, prefix) {
			continue
		}
		if token != "" && k <= token {
			continue
		}
		_ = ob
		keys = append(keys, k)
	}
	s.mu.Unlock()
	sort.Strings(keys)
	trunc := false
	if len(keys) > maxKeys {
		keys = keys[:maxKeys]
		trunc = true
	}
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<ListBucketResult>`)
	fmt.Fprintf(&b, `<Name>%s</Name><Prefix>%s</Prefix><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated><KeyCount>%d</KeyCount>`,
		xmlEscape(bucket), xmlEscape(showKey(prefix, encode)), maxKeys, trunc, len(keys))
	if encode {
		// minio only decodes keys when the body says the encoding is url.
		b.WriteString(`<EncodingType>url</EncodingType>`)
	}
	s.mu.Lock()
	for _, k := range keys {
		ob := s.objs[objKey(bucket, k)]
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>%s</ETag><Size>%d</Size><StorageClass>STANDARD</StorageClass></Contents>`,
			xmlEscape(showKey(k, encode)), ob.mod.Format("2006-01-02T15:04:05.000Z"), xmlEscape(ob.etag), len(ob.body))
	}
	s.mu.Unlock()
	if trunc && len(keys) > 0 {
		fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, xmlEscape(keys[len(keys)-1]))
	}
	b.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, b.String())
}

func (s *store) deleteMany(w http.ResponseWriter, r *http.Request, bucket string) {
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "InvalidRequest", err.Error(), bucket, "")
		return
	}
	var req struct {
		Objects []struct {
			Key string `xml:"Key"`
		} `xml:"Object"`
	}
	if err := xml.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "MalformedXML", err.Error(), bucket, "")
		return
	}
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n<DeleteResult>")
	s.mu.Lock()
	for _, o := range req.Objects {
		delete(s.objs, objKey(bucket, o.Key))
		fmt.Fprintf(&b, `<Deleted><Key>%s</Key></Deleted>`, xmlEscape(o.Key))
	}
	s.mu.Unlock()
	b.WriteString(`</DeleteResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, b.String())
}

func (s *store) initiate(w http.ResponseWriter, r *http.Request, bucket, key string) {
	if key == "" {
		writeErr(w, http.StatusBadRequest, "InvalidRequest", "missing key", bucket, key)
		return
	}
	s.mu.Lock()
	s.next++
	id := strconv.FormatUint(s.next, 10)
	s.ups[id] = &partUpload{
		bucket:  bucket,
		key:     key,
		parts:   map[int][]byte{},
		ifMatch: r.Header.Get("If-Match"),
		ifNone:  r.Header.Get("If-None-Match"),
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+
		`<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`,
		xmlEscape(bucket), xmlEscape(key), xmlEscape(id))
}

func (s *store) putPart(w http.ResponseWriter, r *http.Request, uploadID, partRaw string) {
	n, err := strconv.Atoi(partRaw)
	if err != nil || n < 1 {
		writeErr(w, http.StatusBadRequest, "InvalidArgument", "bad part number", "", "")
		return
	}
	body, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "InvalidRequest", err.Error(), "", "")
		return
	}
	s.mu.Lock()
	up := s.ups[uploadID]
	if up == nil {
		s.mu.Unlock()
		writeErr(w, http.StatusNotFound, "NoSuchUpload", "upload not found", "", "")
		return
	}
	up.parts[n] = body
	s.mu.Unlock()
	w.Header().Set("ETag", etagOf(body))
	w.WriteHeader(http.StatusOK)
}

func (s *store) complete(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) {
	raw, err := readBody(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "InvalidRequest", err.Error(), bucket, key)
		return
	}
	var req struct {
		Parts []struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		} `xml:"Part"`
	}
	if err := xml.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "MalformedXML", err.Error(), bucket, key)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	up := s.ups[uploadID]
	if up == nil || up.bucket != bucket || up.key != key {
		writeErr(w, http.StatusNotFound, "NoSuchUpload", "upload not found", bucket, key)
		return
	}
	ifMatch := r.Header.Get("If-Match")
	ifNone := r.Header.Get("If-None-Match")
	if ifMatch == "" {
		ifMatch = up.ifMatch
	}
	if ifNone == "" {
		ifNone = up.ifNone
	}
	nums := make([]int, 0, len(up.parts))
	for n := range up.parts {
		nums = append(nums, n)
	}
	sort.Ints(nums)
	if len(req.Parts) > 0 {
		nums = nums[:0]
		for _, p := range req.Parts {
			part, ok := up.parts[p.PartNumber]
			if !ok || (p.ETag != "" && !etagEqual(etagOf(part), p.ETag)) {
				writeErr(w, http.StatusBadRequest, "InvalidPart", "part etag mismatch", bucket, key)
				return
			}
			nums = append(nums, p.PartNumber)
		}
	}
	var body []byte
	for _, n := range nums {
		body = append(body, up.parts[n]...)
	}
	cur, exists := s.objs[objKey(bucket, key)]
	if status, code, msg := condition(exists, cur.etag, ifMatch, ifNone); status != 0 {
		writeErr(w, status, code, msg, bucket, key)
		return
	}
	etag := etagOf(body)
	s.objs[objKey(bucket, key)] = object{body: body, etag: etag, mod: time.Now().UTC()}
	delete(s.ups, uploadID)
	w.Header().Set("Content-Type", "application/xml")
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+
		`<CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><ETag>%s</ETag></CompleteMultipartUploadResult>`,
		xmlEscape(bucket), xmlEscape(key), xmlEscape(etag))
}

func (s *store) abort(w http.ResponseWriter, uploadID string) {
	s.mu.Lock()
	delete(s.ups, uploadID)
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func condition(exists bool, current, ifMatch, ifNone string) (status int, code, msg string) {
	if ifNone == "*" || etagEqual(ifNone, "*") {
		if exists {
			return http.StatusConflict, "ConditionalRequestConflict", "If-None-Match matched an existing object"
		}
	}
	if strings.TrimSpace(ifMatch) != "" {
		if !exists || !etagEqual(current, ifMatch) {
			return http.StatusPreconditionFailed, "PreconditionFailed", "If-Match did not match"
		}
	}
	return 0, "", ""
}

func etagOf(body []byte) string {
	sum := md5.Sum(body)
	return fmt.Sprintf("\"%x\"", sum)
}

func etagEqual(a, b string) bool {
	return strings.Trim(strings.TrimSpace(a), `"`) == strings.Trim(strings.TrimSpace(b), `"`)
}

func readBody(r *http.Request) ([]byte, error) {
	defer r.Body.Close()
	sha := r.Header.Get("X-Amz-Content-Sha256")
	enc := r.Header.Get("Content-Encoding")
	if strings.Contains(sha, "STREAMING") || strings.Contains(strings.ToLower(enc), "aws-chunked") {
		return decodeAWSChunked(io.LimitReader(r.Body, maxBody*2))
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBody {
		return nil, fmt.Errorf("body exceeds %d bytes", maxBody)
	}
	return body, nil
}

// decodeAWSChunked reads an aws-chunked body and drops chunk signatures.
// t4's S3 client sends PutIfAbsent this way when it does not know the size
// ahead of the signature.
func decodeAWSChunked(r io.Reader) ([]byte, error) {
	br := bufio.NewReader(r)
	var out bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sizePart, _, _ := strings.Cut(strings.TrimRight(line, "\r\n"), ";")
		n, err := strconv.ParseInt(strings.TrimSpace(sizePart), 16, 64)
		if err != nil {
			return nil, fmt.Errorf("aws-chunked size: %w", err)
		}
		if n == 0 {
			for {
				trailer, terr := br.ReadString('\n')
				if terr == io.EOF || strings.TrimRight(trailer, "\r\n") == "" {
					break
				}
				if terr != nil {
					return nil, terr
				}
			}
			return out.Bytes(), nil
		}
		if n < 0 || out.Len()+int(n) > maxBody {
			return nil, fmt.Errorf("aws-chunked body exceeds %d bytes", maxBody)
		}
		if _, err := io.CopyN(&out, br, n); err != nil {
			return nil, err
		}
		if _, err := br.ReadString('\n'); err != nil {
			return nil, err
		}
	}
}

func parseRange(h string, n int) (start, end int, ok bool) {
	rest, found := strings.CutPrefix(h, "bytes=")
	if !found || n == 0 {
		return 0, 0, false
	}
	left, right, found := strings.Cut(rest, "-")
	if !found {
		return 0, 0, false
	}
	if left == "" {
		return 0, 0, false
	}
	s, err := strconv.Atoi(left)
	if err != nil || s < 0 || s >= n {
		return 0, 0, false
	}
	e := n - 1
	if right != "" {
		e, err = strconv.Atoi(right)
		if err != nil || e < s || e >= n {
			return 0, 0, false
		}
	}
	return s, e, true
}

func showKey(k string, encode bool) string {
	if encode {
		return url.PathEscape(k)
	}
	return k
}

func xmlEscape(s string) string {
	var b strings.Builder
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func writeErr(w http.ResponseWriter, status int, code, msg, bucket, key string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+
		`<Error><Code>%s</Code><Message>%s</Message><BucketName>%s</BucketName><Key>%s</Key><RequestId>fuss</RequestId></Error>`,
		xmlEscape(code), xmlEscape(msg), xmlEscape(bucket), xmlEscape(key))
}
