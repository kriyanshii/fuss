package s3client

import (
	"encoding/xml"
	"net/http"
	"strings"
)

type s3ErrorBody struct {
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

func parseS3Code(body []byte) string {
	var parsed s3ErrorBody
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return ""
	}
	return strings.TrimSpace(parsed.Code)
}

func classifyTransport(err error) OpOutput {
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return OpOutput{Class: OutcomeIndeterminate, Err: msg}
}

func classifyResponse(kind OpKind, status int, code string, body []byte) OpOutput {
	out := OpOutput{HTTPStatus: status, S3Code: code}
	switch {
	case status == http.StatusOK || (kind == OpDelete && status == http.StatusNoContent):
		out.Class = OutcomeOK
		return out
	case status == http.StatusNotFound && code == "NoSuchBucket":
		out.Class = OutcomeProtocolError
		out.Err = conflictDetail(status, code, body)
		return out
	case kind == OpGet && status == http.StatusNotFound:
		out.Class = OutcomeNotFound
		return out
	case (kind == OpPutIfAbsent || kind == OpPutIfMatch) && status == http.StatusPreconditionFailed:
		out.Class = OutcomePrecondFailed
		return out
	case kind == OpPutIfMatch && status == http.StatusNotFound:
		out.Class = OutcomePrecondFailed
		return out
	case status == http.StatusConflict && (code == "ConditionalRequestConflict" || code == "OperationAborted" || code == ""):
		out.Class = OutcomeIndeterminate
		out.Err = conflictDetail(status, code, body)
		return out
	case status >= 500:
		out.Class = OutcomeIndeterminate
		out.Err = conflictDetail(status, code, body)
		return out
	case status == http.StatusBadRequest && (code == "BadDigest" || code == "XAmzContentSHA256Mismatch"):
		out.Class = OutcomeProtocolError
		out.Err = conflictDetail(status, code, body)
		return out
	case status == http.StatusForbidden:
		out.Class = OutcomeProtocolError
		out.Err = conflictDetail(status, code, body)
		return out
	case status >= 400 && status < 500:
		out.Class = OutcomeProtocolError
		out.Err = conflictDetail(status, code, body)
		return out
	default:
		out.Class = OutcomeIndeterminate
		out.Err = conflictDetail(status, code, body)
		return out
	}
}

func conflictDetail(status int, code string, body []byte) string {
	if code != "" {
		return code
	}
	text := strings.TrimSpace(string(body))
	if text == "" {
		return http.StatusText(status)
	}
	if len(text) > 200 {
		return text[:200]
	}
	return text
}
