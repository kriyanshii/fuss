package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const (
	replyOK = iota
	replyFailed
	transportFailure
)

func main() {
	if len(os.Args) < 4 {
		os.Exit(replyFailed)
	}
	cli, target, args := os.Args[1], os.Args[2], os.Args[3:]
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	result, status := request(ctx, cli, target, args)
	cancel()
	if status == replyOK {
		fmt.Print(result)
	}
	os.Exit(status)
}

func request(ctx context.Context, cli, target string, args []string) (string, int) {
	if cli == "" {
		return requestRESP(ctx, target, args)
	}
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return "", replyFailed
	}
	// The CLI's connect timeout does not cover a stalled response. Bound
	// the whole command so lost reads can fail before Fuss's deadline.
	cmd := exec.CommandContext(ctx, cli, append([]string{"-h", host, "-p", port, "--raw", "-e"}, args...)...)
	output, err := cmd.Output()
	if err == nil {
		return strings.TrimSuffix(string(output), "\n"), replyOK
	}
	if ctx.Err() != nil {
		return "", transportFailure
	}
	if exit, ok := err.(*exec.ExitError); ok {
		// With -e, RESP errors and transport diagnostics both use stderr.
		diagnostic := strings.ToLower(string(exit.Stderr))
		for _, message := range []string{"could not connect", "i/o error", "server closed the connection", "connection reset", "broken pipe", "timed out", "eof"} {
			if strings.Contains(diagnostic, message) {
				return "", transportFailure
			}
		}
	}
	return "", replyFailed
}

func requestRESP(ctx context.Context, target string, args []string) (string, int) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", target)
	if err != nil {
		return "", transportFailure
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return "", transportFailure
	}
	var command strings.Builder
	fmt.Fprintf(&command, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&command, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := io.WriteString(conn, command.String()); err != nil {
		return "", transportFailure
	}
	return readRESP(bufio.NewReader(conn))
}

func readRESP(reader *bufio.Reader) (string, int) {
	header, err := reader.ReadSlice('\n')
	if err != nil || len(header) < 3 || string(header[len(header)-2:]) != "\r\n" {
		return "", transportFailure
	}
	payload := string(header[1 : len(header)-2])
	switch header[0] {
	case '+':
		return payload, replyOK
	case '-':
		return "", replyFailed
	case '$':
		size, err := strconv.Atoi(payload)
		if err != nil || size < -1 || size > 1<<20 {
			return "", transportFailure
		}
		if size == -1 {
			return "", replyOK
		}
		value := make([]byte, size+2)
		if _, err := io.ReadFull(reader, value); err != nil || string(value[size:]) != "\r\n" {
			return "", transportFailure
		}
		return string(value[:size]), replyOK
	default:
		return "", transportFailure
	}
}
