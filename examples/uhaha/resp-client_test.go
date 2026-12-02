package main

import (
	"bufio"
	"strings"
	"testing"
)

func TestReadRESP(t *testing.T) {
	for _, tc := range []struct {
		name, reply, want string
		status            int
	}{
		{"set", "+OK\r\n", "OK", replyOK},
		{"get", "$5\r\nvalue\r\n", "value", replyOK},
		{"null", "$-1\r\n", "", replyOK},
		{"literal nil", "$5\r\n(nil)\r\n", "(nil)", replyOK},
		{"moved", "-MOVED 0 127.0.0.1:1234\r\n", "", replyFailed},
		{"try", "-TRY 127.0.0.1:1234\r\n", "", replyFailed},
		{"not leader", "-ERR node is not the leader\r\n", "", replyFailed},
		{"eof", "", "", transportFailure},
		{"truncated error", "-MOVED 0", "", transportFailure},
		{"truncated bulk", "$5\r\nval", "", transportFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, status := readRESP(bufio.NewReader(strings.NewReader(tc.reply)))
			if got != tc.want || status != tc.status {
				t.Fatalf("reply = (%q, %d), want (%q, %d)", got, status, tc.want, tc.status)
			}
		})
	}
}
