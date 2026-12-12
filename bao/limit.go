package bao

import (
	"fmt"
	"io"
	"net/http"
)

// maxResponseBytes bounds every response body read from OpenBao: secret reads
// and writes, logins and error responses. The library reads each one whole into
// memory. The services read API keys and tokens here, a few KiB at most. The
// value also clears a secret at the default max_entry_size of OpenBao's
// integrated (Raft) storage, 1 MiB, when JSON escapes each of its bytes into
// six.
const maxResponseBytes = 8 << 20

// responseTooLargeError is the read error of a body over maxResponseBytes. It
// keeps the response's status: for an error status the library returns the
// read error in place of its openbao.ResponseError, and a 403 must still be
// seen as one (see is403).
type responseTooLargeError struct{ status int }

func (e responseTooLargeError) Error() string {
	return fmt.Sprintf("bao: response body is over the %d byte limit (HTTP status %d)", maxResponseBytes, e.status)
}

// forbiddenReadError is a 403 whose body could not be read, a cut connection
// for one. Like an oversized one it has no openbao.ResponseError (see is403).
type forbiddenReadError struct{ err error }

func (e forbiddenReadError) Error() string {
	return fmt.Sprintf("bao: reading the body of an HTTP status 403 response: %v", e.err)
}

func (e forbiddenReadError) Unwrap() error { return e.err }

// cappedTransport makes reading a response body past maxResponseBytes fail.
type cappedTransport struct{ base http.RoundTripper }

func (t cappedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	resp.Body = &cappedBody{ReadCloser: resp.Body, status: resp.StatusCode, left: maxResponseBytes}
	return resp, nil
}

type cappedBody struct {
	io.ReadCloser
	status int
	left   int64 // bytes still allowed; -1 once the body has gone over
}

func (b *cappedBody) Read(p []byte) (int, error) {
	if b.left < 0 {
		return 0, responseTooLargeError{b.status}
	}
	// One byte past the limit is asked for, which tells a body that ends at
	// the limit from a longer one.
	if int64(len(p)) > b.left+1 {
		p = p[:b.left+1]
	}
	n, err := b.ReadCloser.Read(p)
	if int64(n) > b.left {
		n, b.left = int(b.left), -1
		return n, responseTooLargeError{b.status}
	}
	b.left -= int64(n)
	if err != nil && err != io.EOF && b.status == http.StatusForbidden {
		err = forbiddenReadError{err}
	}
	return n, err
}
