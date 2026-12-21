package elle

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ParseJSONHistory reads a native []Op JSON document, a Jepsen/elle-cli
// JSON array, or JSONL history lines. Numeric keys become decimal strings.
// A null read value becomes an empty list.
func ParseJSONHistory(r io.Reader) ([]Op, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, nil
	}
	if data[0] == '[' {
		return parseJSONArray(data)
	}
	return parseJSONLines(data)
}

func parseJSONArray(data []byte) ([]Op, error) {
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("elle: parse JSON array: %w", err)
	}
	ops := make([]Op, 0, len(raw))
	for i, item := range raw {
		op, err := parseJSONOp(item, i)
		if err != nil {
			return nil, fmt.Errorf("elle: history[%d]: %w", i, err)
		}
		ops = append(ops, op)
	}
	return ops, nil
}

func parseJSONLines(data []byte) ([]Op, error) {
	sc := bufio.NewScanner(bytes.NewReader(data))
	// Histories can carry large transactions.
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	var ops []Op
	lineNo := 0
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		op, err := parseJSONOp(line, lineNo)
		if err != nil {
			return nil, fmt.Errorf("elle: jsonl line %d: %w", lineNo+1, err)
		}
		ops = append(ops, op)
		lineNo++
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return ops, nil
}

func parseJSONOp(raw []byte, fallbackIndex int) (Op, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return Op{}, err
	}
	if _, native := probe["Type"]; native {
		var op Op
		if err := json.Unmarshal(raw, &op); err != nil {
			return Op{}, err
		}
		if op.Index == 0 && fallbackIndex != 0 {
			// Native encoding may omit Index; keep explicit zeros only
			// when the field was present.
			if _, ok := probe["Index"]; !ok {
				op.Index = fallbackIndex
			}
		}
		return op, nil
	}
	if _, native := probe["type"]; !native {
		return Op{}, fmt.Errorf("missing type")
	}
	return parseJepsenOp(probe, fallbackIndex)
}

func parseJepsenOp(probe map[string]json.RawMessage, fallbackIndex int) (Op, error) {
	var op Op
	if err := json.Unmarshal(probe["type"], &op.Type); err != nil {
		return Op{}, fmt.Errorf("type: %w", err)
	}
	if raw, ok := probe["process"]; ok {
		if err := json.Unmarshal(raw, &op.Process); err != nil {
			return Op{}, fmt.Errorf("process: %w", err)
		}
	}
	if raw, ok := probe["index"]; ok {
		if err := json.Unmarshal(raw, &op.Index); err != nil {
			return Op{}, fmt.Errorf("index: %w", err)
		}
	} else {
		op.Index = fallbackIndex
	}
	if raw, ok := probe["time"]; ok && string(raw) != "null" {
		if err := json.Unmarshal(raw, &op.Time); err != nil {
			return Op{}, fmt.Errorf("time: %w", err)
		}
	}
	if raw, ok := probe["value"]; ok && string(raw) != "null" {
		mops, err := parseMops(raw)
		if err != nil {
			return Op{}, err
		}
		op.Value = mops
	}
	return op, nil
}

func parseMops(raw json.RawMessage) ([]MicroOp, error) {
	// Native []MicroOp objects.
	trim := bytes.TrimSpace(raw)
	if len(trim) > 0 && trim[0] == '[' {
		var peek []json.RawMessage
		if err := json.Unmarshal(trim, &peek); err != nil {
			return nil, fmt.Errorf("value: %w", err)
		}
		if len(peek) == 0 {
			return nil, nil
		}
		first := bytes.TrimSpace(peek[0])
		if len(first) > 0 && first[0] == '{' {
			var mops []MicroOp
			if err := json.Unmarshal(trim, &mops); err != nil {
				return nil, fmt.Errorf("value: %w", err)
			}
			return mops, nil
		}
		mops := make([]MicroOp, 0, len(peek))
		for i, item := range peek {
			mop, err := parseJepsenMop(item)
			if err != nil {
				return nil, fmt.Errorf("mop[%d]: %w", i, err)
			}
			mops = append(mops, mop)
		}
		return mops, nil
	}
	return nil, fmt.Errorf("value must be an array")
}

func parseJepsenMop(raw json.RawMessage) (MicroOp, error) {
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		return MicroOp{}, err
	}
	if len(parts) < 2 {
		return MicroOp{}, fmt.Errorf("micro-op needs at least [f k]")
	}
	var kind string
	if err := json.Unmarshal(parts[0], &kind); err != nil {
		return MicroOp{}, fmt.Errorf("kind: %w", err)
	}
	key, err := parseKey(parts[1])
	if err != nil {
		return MicroOp{}, err
	}
	switch kind {
	case "r", "read":
		mop := MicroOp{Kind: MicroRead, Key: key}
		if len(parts) >= 3 && string(bytes.TrimSpace(parts[2])) != "null" {
			var vals []int64
			if err := json.Unmarshal(parts[2], &vals); err != nil {
				return MicroOp{}, fmt.Errorf("read list: %w", err)
			}
			mop.Read = vals
		}
		return mop, nil
	case "append", "w":
		if len(parts) < 3 {
			return MicroOp{}, fmt.Errorf("append missing value")
		}
		var v int64
		if err := json.Unmarshal(parts[2], &v); err != nil {
			return MicroOp{}, fmt.Errorf("append value: %w", err)
		}
		return MicroOp{Kind: MicroAppend, Key: key, Append: v}, nil
	default:
		return MicroOp{}, fmt.Errorf("unknown micro-op %q", kind)
	}
}

func parseKey(raw json.RawMessage) (string, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return "", fmt.Errorf("empty key")
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", err
		}
		return s, nil
	}
	// Numeric key: keep the decimal spelling without a float round-trip.
	if raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9') {
		if i, err := strconv.ParseInt(string(raw), 10, 64); err == nil {
			return strconv.FormatInt(i, 10), nil
		}
		var n json.Number
		if err := json.Unmarshal(raw, &n); err != nil {
			return "", fmt.Errorf("key: %w", err)
		}
		return n.String(), nil
	}
	return "", fmt.Errorf("unsupported key %s", strings.TrimSpace(string(raw)))
}
