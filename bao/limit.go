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

var errResponseTooLarge = fmt.Errorf("bao: response body is over the %d byte limit", maxResponseBytes)

// cappedTransport makes reading a response body past maxResponseBytes fail.
type cappedTransport struct{ base http.RoundTripper }

func (t cappedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	resp.Body = &cappedBody{ReadCloser: resp.Body, left: maxResponseBytes}
	return resp, nil
}

type cappedBody struct {
	io.ReadCloser
	left int64 // bytes still allowed; -1 once the body has gone over
}

func (b *cappedBody) Read(p []byte) (int, error) {
	if b.left < 0 {
		return 0, errResponseTooLarge
	}
	// One byte past the limit is asked for, which tells a body that ends at
	// the limit from a longer one.
	if int64(len(p)) > b.left+1 {
		p = p[:b.left+1]
	}
	n, err := b.ReadCloser.Read(p)
	if int64(n) > b.left {
		n, b.left = int(b.left), -1
		return n, errResponseTooLarge
	}
	b.left -= int64(n)
	return n, err
}
