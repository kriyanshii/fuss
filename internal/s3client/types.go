// Package s3client is a stdlib path-style S3 client with SigV4 signing and
// no automatic retries. Each Execute call is one HTTP round trip.
package s3client

import "time"

// OpKind is one S3 invocation issued by the worker.
type OpKind string

const (
	OpPut         OpKind = "put"
	OpGet         OpKind = "get"
	OpPutIfAbsent OpKind = "put_if_absent"
	OpPutIfMatch  OpKind = "put_if_match"
	OpDelete      OpKind = "delete"
	OpListV2      OpKind = "list_v2"
)

// OutcomeClass is the strict classification of one HTTP round trip.
type OutcomeClass string

const (
	OutcomeOK            OutcomeClass = "ok"
	OutcomeNotFound      OutcomeClass = "not_found"
	OutcomePrecondFailed OutcomeClass = "precondition_failed"
	OutcomeIndeterminate OutcomeClass = "indeterminate"
	OutcomeProtocolError OutcomeClass = "protocol_error"
	OutcomeCorruptBody   OutcomeClass = "corrupt_body"
)

// Config holds bucket credentials and request limits. Endpoints are chosen
// per call by the worker, not stored on the client.
type Config struct {
	Bucket         string
	Region         string
	AccessKey      string
	SecretKey      string
	RequestTimeout time.Duration
	PayloadBytes   int
}

// OpInput is one S3 request.
type OpInput struct {
	Kind         OpKind
	Key          string
	ValueToken   string
	ExpectedETag string
	Prefix       string
}

// OpOutput is the classified result of one HTTP round trip.
type OpOutput struct {
	Class      OutcomeClass
	HTTPStatus int
	S3Code     string
	ValueToken string
	ETag       string
	ListedKeys []string
	Endpoint   string
	Err        string
}

// Payload is a self-verifying write body and its MD5 ETag.
type Payload struct {
	Body   []byte
	MD5Hex string
}
