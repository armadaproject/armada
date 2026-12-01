package httpapi

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/pkg/client"
	"github.com/armadaproject/armada/pkg/client/auth/basic"
)

func newTestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// fakeAuth stands for the credentials: it counts the logins and the lookups of a token, and gives the headers
// authorization: Bearer token-N for the Nth lookup, so a request shows which lookup its token came from.
type fakeAuth struct {
	mu      sync.Mutex
	logins  int
	lookups int
	urls    []string
	// failFrom makes the lookups from the Nth on fail, if it is set.
	failFrom int
	loginErr error
}

func (f *fakeAuth) login() (func(context.Context, string) (map[string]string, error), error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logins++
	if f.loginErr != nil {
		return nil, f.loginErr
	}
	return f.lookup, nil
}

func (f *fakeAuth) lookup(_ context.Context, url string) (map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups++
	f.urls = append(f.urls, url)
	if f.failFrom > 0 && f.lookups >= f.failFrom {
		return nil, assert.AnError
	}
	return map[string]string{"authorization": fmt.Sprintf("Bearer token-%d", f.lookups)}, nil
}

// recordingServer records the authorization header of each request it gets.
type recordingServer struct {
	*httptest.Server
	mu   sync.Mutex
	seen []string
}

func newRecordingServer(t *testing.T) *recordingServer {
	t.Helper()
	s := &recordingServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.seen = append(s.seen, r.Header.Get("authorization"))
		s.mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(s.Close)
	return s
}

func TestPost_SendsTheBodyAsJsonAndDecodesTheResponse(t *testing.T) {
	var method, path, contentType, body string
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		method, path, contentType, body = r.Method, r.URL.Path, r.Header.Get("Content-Type"), string(b)
		_, _ = w.Write([]byte(`{"answer": 42}`))
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL)
	require.NoError(t, err)

	var out struct{ Answer int }
	err = c.Post("/api/thing", map[string]any{"question": "?"}, &out)

	require.NoError(t, err)
	assert.Equal(t, http.MethodPost, method)
	assert.Equal(t, "/api/thing", path)
	assert.Equal(t, "application/json", contentType)
	assert.JSONEq(t, `{"question": "?"}`, body)
	assert.Equal(t, 42, out.Answer)
}

func TestGet_SendsNoBody(t *testing.T) {
	var method, contentType, body string
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		method, contentType, body = r.Method, r.Header.Get("Content-Type"), string(b)
		_, _ = w.Write([]byte(`{"answer": 42}`))
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL)
	require.NoError(t, err)

	var out struct{ Answer int }
	require.NoError(t, c.Get("/api/thing", &out))

	assert.Equal(t, http.MethodGet, method)
	assert.Empty(t, contentType)
	assert.Empty(t, body)
	assert.Equal(t, 42, out.Answer)
}

func TestDo_IgnoresTheResponseWhenThereIsNowhereToDecodeItTo(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL)
	require.NoError(t, err)

	assert.NoError(t, c.Do(http.MethodDelete, "/api/thing", nil, nil))
}

func TestDo_ReportsTheStatusAndTheStartOfTheResponseOfAFailedRequest(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("auth error: bad credentials"))
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL)
	require.NoError(t, err)

	err = c.Post("/api/thing", map[string]any{}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "POST /api/thing returned 500")
	assert.Contains(t, err.Error(), "auth error: bad credentials")
	// Callers that know what a status means can find it.
	var status *StatusError
	require.ErrorAs(t, err, &status)
	assert.Equal(t, http.StatusInternalServerError, status.Code)
	assert.Equal(t, "auth error: bad credentials", status.Body)
	assert.Equal(t, http.MethodPost, status.Method)
	assert.Equal(t, "/api/thing", status.Path)
}

func TestNew_NeedsAUrl(t *testing.T) {
	_, err := New(&client.ApiConnectionDetails{}, "")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "no url given")
}

func TestNew_SendsTheCredentialsOfTheConnectionOnEveryRequest(t *testing.T) {
	srv := newRecordingServer(t)
	c, err := New(&client.ApiConnectionDetails{BasicAuth: basic.LoginCredentials{Username: "u", Password: "p"}}, srv.URL)
	require.NoError(t, err)

	require.NoError(t, c.Get("/a", nil))
	require.NoError(t, c.Post("/b", map[string]any{}, nil))

	want := "basic " + base64.StdEncoding.EncodeToString([]byte("u:p"))
	assert.Equal(t, []string{want, want}, srv.seen)
}

func TestNew_SendsNothingWhenThereAreNoCredentials(t *testing.T) {
	srv := newRecordingServer(t)
	c, err := New(&client.ApiConnectionDetails{}, srv.URL)
	require.NoError(t, err)

	require.NoError(t, c.Get("/a", nil))

	assert.Equal(t, []string{""}, srv.seen)
}

// Logging in can be interactive, so it happens once. What each request asks for is the current token, which the
// credentials renew when it has expired, so a command that runs longer than a token lasts keeps working.
func TestNew_LogsInOnceAndAsksForTheTokenOfEachRequest(t *testing.T) {
	srv := newRecordingServer(t)
	auth := &fakeAuth{}
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, auth.login, withCredentialsTTL(0))
	require.NoError(t, err)

	for i := 0; i < 4; i++ {
		require.NoError(t, c.Get("/a", nil))
	}

	assert.Equal(t, 1, auth.logins)
	assert.Equal(t, 5, auth.lookups, "one when the client was made, to check the url, and one for each request")
	assert.Equal(t, []string{"Bearer token-2", "Bearer token-3", "Bearer token-4", "Bearer token-5"}, srv.seen)
	assert.Equal(t, srv.URL, auth.urls[0], "the check is of the url of the api")
}

// Some credentials run a command to get a token, so the answer is kept for a short while.
func TestNew_KeepsTheTokenForAShortWhile(t *testing.T) {
	srv := newRecordingServer(t)
	auth := &fakeAuth{}
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, auth.login, withClock(func() time.Time { return now }))
	require.NoError(t, err)

	for i := 0; i < 4; i++ {
		require.NoError(t, c.Get("/a", nil))
	}
	assert.Equal(t, 1, auth.lookups)
	assert.Equal(t, []string{"Bearer token-1", "Bearer token-1", "Bearer token-1", "Bearer token-1"}, srv.seen)

	now = now.Add(credentialsTTL + time.Second)
	require.NoError(t, c.Get("/a", nil))
	assert.Equal(t, 2, auth.lookups)
	assert.Equal(t, "Bearer token-2", srv.seen[4], "asked again once the time is up")
}

func TestNew_AFailureToGetTheTokenFailsTheRequestAndSendsNothing(t *testing.T) {
	srv := newRecordingServer(t)
	auth := &fakeAuth{failFrom: 2}
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, auth.login, withCredentialsTTL(0))
	require.NoError(t, err)

	err = c.Get("/a", nil)

	require.Error(t, err)
	assert.ErrorIs(t, err, assert.AnError)
	assert.Empty(t, srv.seen)
}

func TestNew_ReportsAFailureToLogIn(t *testing.T) {
	auth := &fakeAuth{loginErr: assert.AnError}

	_, err := newClient(&client.ApiConnectionDetails{}, "localhost:8089", auth.login)

	assert.ErrorIs(t, err, assert.AnError)
}

func TestNew_ReportsAFailureToGetTheFirstToken(t *testing.T) {
	auth := &fakeAuth{failFrom: 1}

	_, err := newClient(&client.ApiConnectionDetails{}, "localhost:8089", auth.login)

	assert.ErrorIs(t, err, assert.AnError)
}

func TestNew_RefusesToSendCredentialsOverPlainHttpToARemoteHost(t *testing.T) {
	credentials := basic.LoginCredentials{Username: "u", Password: "p"}

	_, err := New(&client.ApiConnectionDetails{BasicAuth: credentials}, "http://api.example.com")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "refusing to send credentials over plain http")

	// There is nothing to protect without credentials, and a connection that forces no tls has chosen this.
	_, err = New(&client.ApiConnectionDetails{}, "http://api.example.com")
	assert.NoError(t, err)
	_, err = New(&client.ApiConnectionDetails{BasicAuth: credentials, ForceNoTls: true}, "http://api.example.com")
	assert.NoError(t, err)
}

// redirectingTo is a client for a TLS server that redirects every request to target, except those to /moved.
// The credentials the server sees on /moved are recorded in seen.
func redirectingTo(t *testing.T, target string, seen *string) *Client {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			*seen = r.Header.Get("authorization")
			_, _ = w.Write([]byte(`{}`))
			return
		}
		http.Redirect(w, r, target, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, (&fakeAuth{}).login, WithTransport(srv.Client().Transport))
	require.NoError(t, err)
	return c
}

// The credentials are checked against the url a request starts at, and a redirect to the same host keeps
// them, so a redirect must not be able to move the request from https to plain http.
func TestDo_RefusesToFollowARedirectToPlainHttpWithCredentials(t *testing.T) {
	var seen string
	c := redirectingTo(t, "http://api.example.com/moved", &seen)

	err := c.Post("/api/thing", map[string]any{}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "refusing to follow a redirect to http://api.example.com/moved")
	assert.Empty(t, seen)
}

func TestDo_FollowsARedirectOverHttpsWithCredentials(t *testing.T) {
	var seen string
	c := redirectingTo(t, "/moved", &seen)

	require.NoError(t, c.Post("/api/thing", map[string]any{}, nil))

	assert.Equal(t, "Bearer token-1", seen)
}

// The credentials are for the host of the API. A redirect to another host does not get them, even one that is local.
func TestDo_DoesNotSendTheCredentialsToAnotherHost(t *testing.T) {
	other := newRecordingServer(t)
	var seen string
	// The other server is the same machine but another host name, which is what makes it another host.
	otherUrl := "http://localhost:" + other.Listener.Addr().String()[len("127.0.0.1:"):] + "/api/thing"
	c := redirectingTo(t, otherUrl, &seen)

	require.NoError(t, c.Post("/api/thing", map[string]any{}, nil))

	assert.Equal(t, []string{""}, other.seen, "the request got there, and without the credentials")
}

func TestDo_StopsAfterTooManyRedirects(t *testing.T) {
	var seen string
	c := redirectingTo(t, "/api/thing", &seen)

	err := c.Post("/api/thing", map[string]any{}, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "stopped after 10 redirects")
}

func TestBaseUrl(t *testing.T) {
	for in, want := range map[string]string{
		"localhost:8089":                  "http://localhost:8089",
		"127.0.0.1:8089":                  "http://127.0.0.1:8089",
		"api.example.com":                 "https://api.example.com",
		"localhost.evil.com":              "https://localhost.evil.com",
		"http://api.example.com":          "http://api.example.com",
		"https://api.example.com/":        "https://api.example.com",
		"https://api.example.com///":      "https://api.example.com",
		"https://api.example.com/prefix/": "https://api.example.com/prefix",
	} {
		assert.Equal(t, want, baseUrl(in), in)
	}
}

// The headers are kept for less than the time before expiry at which the OIDC credentials renew a token (oauth2 does it
// ten seconds early), so that a token that was valid when it was asked for has not expired when it is used.
func TestCredentialsTTL_IsShorterThanTheTimeBeforeExpiryATokenIsRenewed(t *testing.T) {
	const oauth2ExpiryDelta = 10 * time.Second

	assert.LessOrEqual(t, 2*credentialsTTL, oauth2ExpiryDelta)
	assert.Positive(t, credentialsTTL, "some credentials are expensive to ask")
}

func TestDo_ReportsATimeoutWhenTheServerIsSlowToAnswer(t *testing.T) {
	release := make(chan struct{})
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	t.Cleanup(func() { close(release) })
	c, err := New(&client.ApiConnectionDetails{}, srv.URL, WithTimeout(50*time.Millisecond))
	require.NoError(t, err)

	err = c.Get("/api/slow", &struct{}{})

	var timeout *TimeoutError
	require.ErrorAs(t, err, &timeout)
	assert.Equal(t, http.MethodGet, timeout.Method)
	assert.Equal(t, "/api/slow", timeout.Path)
	assert.Equal(t, 50*time.Millisecond, timeout.Timeout)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "no complete response within 50ms")
}

// A response that stops partway would otherwise be reported as a failure to decode it.
func TestDo_ReportsATimeoutWhenTheResponseStopsPartway(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"answer": `))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL, WithTimeout(50*time.Millisecond))
	require.NoError(t, err)

	err = c.Get("/api/stalled", &struct{ Answer int }{})

	var timeout *TimeoutError
	assert.ErrorAs(t, err, &timeout)
}

func TestDo_ReportsOtherFailuresAsTheyAre(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`not json`))
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL)
	require.NoError(t, err)

	err = c.Get("/api/thing", &struct{}{})

	require.Error(t, err)
	var timeout *TimeoutError
	assert.False(t, errors.As(err, &timeout))
}

func TestDo_AnswersWithinTheTimeoutWhenTheServerIsFastEnough(t *testing.T) {
	srv := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Millisecond)
		_, _ = w.Write([]byte(`{"answer": 42}`))
	})
	c, err := New(&client.ApiConnectionDetails{}, srv.URL, WithTimeout(5*time.Second))
	require.NoError(t, err)

	var out struct{ Answer int }
	require.NoError(t, c.Get("/api/thing", &out))
	assert.Equal(t, 42, out.Answer)
}

// hangingAuth gives its first token at once and then hangs on every lookup until it is released, ignoring the context,
// as a command that is run to get a token does when it hangs.
func hangingAuth(release <-chan struct{}) func() (func(context.Context, string) (map[string]string, error), error) {
	var mu sync.Mutex
	lookups := 0
	return func() (func(context.Context, string) (map[string]string, error), error) {
		return func(context.Context, string) (map[string]string, error) {
			mu.Lock()
			lookups++
			first := lookups == 1
			mu.Unlock()
			if !first {
				<-release
			}
			return map[string]string{"authorization": "Bearer token"}, nil
		}, nil
	}
}

func TestDo_AHangingLookupOfTheCredentialsDoesNotHangTheRequest(t *testing.T) {
	srv := newRecordingServer(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, hangingAuth(release),
		withClock(func() time.Time { return now }), WithTimeout(50*time.Millisecond))
	require.NoError(t, err)
	now = now.Add(credentialsTTL + time.Second) // the token the client was made with is old, so it is asked for again

	started := time.Now()
	err = c.Get("/a", nil)

	var timeout *TimeoutError
	assert.ErrorAs(t, err, &timeout)
	assert.Less(t, time.Since(started), 2*time.Second)
	assert.Empty(t, srv.seen, "a request without credentials is not sent")
}

// A request waits for the lookup another request is making, rather than making its own, but not for longer than it has.
func TestDo_ARequestWaitingForAHangingLookupStopsWaitingWhenItsTimeIsUp(t *testing.T) {
	srv := newRecordingServer(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, hangingAuth(release),
		withClock(func() time.Time { return now }), WithTimeout(100*time.Millisecond))
	require.NoError(t, err)
	now = now.Add(credentialsTTL + time.Second)

	errs := make(chan error, 3)
	for i := 0; i < cap(errs); i++ {
		go func() { errs <- c.Get("/a", nil) }()
	}

	for i := 0; i < cap(errs); i++ {
		select {
		case err := <-errs:
			var timeout *TimeoutError
			assert.ErrorAs(t, err, &timeout)
		case <-time.After(2 * time.Second):
			t.Fatal("a request is still waiting for the credentials after its time was up")
		}
	}
}

// The credentials are asked once when the client is made, to check them, and a command that hangs must not hang that.
func TestNew_AHangingLookupOfTheCredentialsDoesNotHangMakingTheClient(t *testing.T) {
	srv := newRecordingServer(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	login := func() (func(context.Context, string) (map[string]string, error), error) {
		return func(context.Context, string) (map[string]string, error) {
			<-release // ignores the context, as a command that is run to get a token does
			return map[string]string{"authorization": "Bearer token"}, nil
		}, nil
	}

	started := time.Now()
	_, err := newClient(&client.ApiConnectionDetails{}, srv.URL, login, WithTimeout(50*time.Millisecond))

	require.Error(t, err)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Contains(t, err.Error(), "the credentials did not answer within 50ms")
	assert.Less(t, time.Since(started), 2*time.Second)
	assert.Empty(t, srv.seen)
}

// A command that hangs is run once, not once for each request that gives up on it: the requests that come while it is
// running wait for it, each for as long as it has, and the answer is kept when it comes.
func TestDo_RequestsThatGiveUpOnAHangingLookupDoNotStartMoreLookups(t *testing.T) {
	srv := newRecordingServer(t)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseLookup := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseLookup)
	var asked atomic.Int32
	first := true
	login := func() (func(context.Context, string) (map[string]string, error), error) {
		return func(context.Context, string) (map[string]string, error) {
			if first { // the question when the client is made
				first = false
				return map[string]string{"authorization": "Bearer first"}, nil
			}
			asked.Add(1)
			<-release // ignores the context, as a command that is run to get a token does
			return map[string]string{"authorization": "Bearer renewed"}, nil
		}, nil
	}
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	c, err := newClient(&client.ApiConnectionDetails{}, srv.URL, login,
		withClock(func() time.Time { return now }), WithTimeout(30*time.Millisecond))
	require.NoError(t, err)
	now = now.Add(credentialsTTL + time.Second) // the token is old, so the next request asks for another

	for i := 0; i < 5; i++ {
		var timeout *TimeoutError
		assert.ErrorAs(t, c.Get("/a", nil), &timeout)
	}
	assert.EqualValues(t, 1, asked.Load(), "one lookup, which every request waited for, not one for each")

	releaseLookup()
	require.Eventually(t, func() bool { return c.Get("/a", nil) == nil }, 2*time.Second, 10*time.Millisecond)
	assert.EqualValues(t, 1, asked.Load(), "the answer of the lookup was kept, so no other was needed")
	assert.Equal(t, "Bearer renewed", srv.seen[len(srv.seen)-1])
}
