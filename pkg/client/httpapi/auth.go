package httpapi

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"
	"time"
)

// credentialsTTL is how long the headers that authenticate requests are used before they are asked for again. A
// request asks the credentials for their current token, which they renew when it has expired, so a command that runs
// for a long time keeps working. Some credentials are expensive to ask, such as a command that is run each time, so
// the answer is kept for a short while.
//
// It must be well under the time before expiry at which a token is renewed, or a token could be sent after it has
// expired. The OIDC credentials renew a token ten seconds before it expires (oauth2's expiry delta), so a token is
// asked for with at least that long left, and kept for half of it at most.
//
// A token that the server rejects, whatever the reason, is asked for again at once: see authTransport.
const credentialsTTL = 5 * time.Second

// authTransport adds the credentials to every request to the host of the API, and to no other host. A redirect to
// another host is not sent them, whatever the other host is.
//
// A request that is answered with 401 Unauthorized, when the credentials were kept from an earlier request, is sent
// again once with the credentials asked for afresh: the token may have been revoked or may have expired, which the
// credentials did not know when they were kept. A request that is still not accepted is not sent again.
type authTransport struct {
	next         http.RoundTripper
	host         string
	authenticate func(ctx context.Context, url string) (map[string]string, error)
	ttl          time.Duration
	now          func() time.Time
	// lookupTimeout is the longest a lookup of the credentials is given, whichever request started it.
	lookupTimeout time.Duration

	// mu guards the fields below. It is only held briefly, never while the credentials are asked.
	mu       sync.Mutex
	headers  map[string]string
	fetched  time.Time
	inflight *lookup
}

// lookup is a question to the credentials that is being answered, which every request that needs the answer waits for.
// The answer is in headers and err once done is closed.
type lookup struct {
	done    chan struct{}
	headers map[string]string
	err     error
}

func newAuthTransport(next http.RoundTripper, host string, authenticate func(ctx context.Context, url string) (map[string]string, error), headers map[string]string, o *options) *authTransport {
	lookupTimeout := o.timeout
	if lookupTimeout <= 0 {
		lookupTimeout = defaultTimeout
	}
	return &authTransport{
		next: next, host: host, authenticate: authenticate, ttl: o.credentialsTTL, now: o.now,
		lookupTimeout: lookupTimeout, headers: headers, fetched: o.now(),
	}
}

func (t *authTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.EqualFold(req.URL.Hostname(), t.host) {
		return t.next.RoundTrip(req)
	}
	headers, fresh, err := t.current(req, false)
	if err != nil {
		return nil, err
	}
	resp, err := t.send(req, req.Body, headers)
	if err != nil || resp.StatusCode != http.StatusUnauthorized || fresh {
		// Credentials that were just asked for are not asked for again: they would be the same.
		return resp, err
	}
	body, replayable := replayableBody(req)
	if !replayable {
		return resp, nil
	}

	refreshed, _, err := t.current(req, true)
	if err != nil {
		resp.Body.Close()
		return nil, fmt.Errorf("asking for new credentials after the request was not authorized: %w", err)
	}
	if maps.Equal(refreshed, headers) {
		// The same credentials cannot be expected to be accepted this time.
		return resp, nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	return t.send(req, body(), refreshed)
}

// send sends a copy of the request with the headers and the body given. A round tripper must not change the request it
// is given.
func (t *authTransport) send(req *http.Request, body io.ReadCloser, headers map[string]string) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Body = body
	for k, v := range headers {
		if req.Header.Get(k) == "" {
			req.Header.Set(k, v)
		}
	}
	return t.next.RoundTrip(req)
}

// replayableBody returns how to get the body of a request again, if it can be: it has none, or says how.
func replayableBody(req *http.Request) (body func() io.ReadCloser, ok bool) {
	if req.Body == nil || req.Body == http.NoBody {
		return func() io.ReadCloser { return http.NoBody }, true
	}
	if req.GetBody == nil {
		return nil, false
	}
	return func() io.ReadCloser {
		b, err := req.GetBody()
		if err != nil {
			return http.NoBody
		}
		return b
	}, true
}

// current returns the headers to authenticate the request with, and whether they were just asked for. They are asked
// for again when they are older than the ttl, or when force is set.
//
// Waiting for the credentials does not outlast the request. Some credentials do not stop when the context ends, such as
// a command that is run to get a token, and a command that hangs must not hang the request. Only one question is asked
// of the credentials at a time, which an interactive command needs, and every request that needs an answer while it is
// being asked waits for that one, each until its own time is up. So a command that hangs is run once, however many
// requests give up on it, and its answer is kept when it comes, for the next request.
func (t *authTransport) current(req *http.Request, force bool) (headers map[string]string, fresh bool, err error) {
	t.mu.Lock()
	if !force && t.headers != nil && t.now().Sub(t.fetched) < t.ttl {
		headers = t.headers
		t.mu.Unlock()
		return headers, false, nil
	}
	l := t.inflight
	if l == nil {
		l = t.startLookup(req)
	}
	t.mu.Unlock()

	select {
	case <-l.done:
		if l.err != nil {
			return nil, false, l.err
		}
		return l.headers, true, nil
	case <-req.Context().Done():
		return nil, false, req.Context().Err()
	}
}

// startLookup asks the credentials in the background, for the request that needs them, and makes it the lookup that
// the requests that come while it is running wait for. It must be called with mu held.
//
// The question is not asked with the context of the request, which ends when that request gives up, and would end the
// lookup for the ones waiting with it. It has the values of that context and a time of its own, so credentials that do
// stop when their context ends do so, and the question is not asked for longer than a request is given.
func (t *authTransport) startLookup(req *http.Request) *lookup {
	l := &lookup{done: make(chan struct{})}
	t.inflight = l
	ctx, cancel := context.WithTimeout(context.WithoutCancel(req.Context()), t.lookupTimeout)
	url := req.URL.String()
	go func() {
		defer cancel()
		headers, err := t.authenticate(ctx, url)

		t.mu.Lock()
		l.headers, l.err = headers, err
		if err == nil {
			t.headers, t.fetched = headers, t.now()
		}
		t.inflight = nil
		t.mu.Unlock()
		close(l.done)
	}()
	return l
}

// askCredentials asks the credentials once, for the headers to authenticate a request to url, and gives up when ctx
// ends. It is for the one question that is asked when the client is made, when nothing else is asking: after it gives
// up there is no client, so there is no later question for a lookup that is still running to hold up.
// Some credentials do not stop when the context ends, such as a command that is run to get a token, so the question is
// asked in the background: when it is not answered in time it is left to finish on its own, and its answer is not used.
func askCredentials(
	ctx context.Context,
	authenticate func(ctx context.Context, url string) (map[string]string, error),
	url string,
) (map[string]string, error) {
	type answer struct {
		headers map[string]string
		err     error
	}
	done := make(chan answer, 1)
	go func() {
		h, err := authenticate(ctx, url)
		done <- answer{h, err}
	}()
	select {
	case a := <-done:
		return a.headers, a.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
