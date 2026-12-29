package main

import (
	"fmt"
	"strings"
)

const (
	bucketName    = "fusskv"
	seqWidth      = 20
	maxRedirects  = 3
	contentType   = "application/octet-stream"
	leaderQuery   = "offset=-1&consistency=leader"
	localQuery    = "offset=-1"
	kvPathPrefix  = "/kv/"
	streamPathFmt = "/" + bucketName + "/%s"
)

func encodeRecord(value string) []byte {
	return []byte(value + "\n")
}

func parseRecords(body []byte) []string {
	if len(body) == 0 {
		return nil
	}
	text := string(body)
	parts := strings.Split(text, "\n")
	if parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	return parts
}

func lastRecord(body []byte) (string, bool) {
	recs := parseRecords(body)
	if len(recs) == 0 {
		return "", false
	}
	return recs[len(recs)-1], true
}

func formatSeq(n int) string {
	return fmt.Sprintf("%0*d", seqWidth, n)
}

func streamPath(key string) string {
	return fmt.Sprintf(streamPathFmt, key)
}
