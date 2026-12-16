package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
)

func TestBoundsShardsCoverRange(t *testing.T) {
	const total = 5000001
	for _, workers := range []int{1, 3, 7, 64} {
		seen := 0
		previousEnd := 0
		for worker := 0; worker < workers; worker++ {
			start, end := config{Total: total, Start: -1, End: -1, WorkerIndex: worker, WorkersTotal: workers}.bounds()
			if start != previousEnd {
				t.Fatalf("workers=%d worker=%d: start=%d, want %d", workers, worker, start, previousEnd)
			}
			if end < start {
				t.Fatalf("workers=%d worker=%d: end=%d < start=%d", workers, worker, end, start)
			}
			seen += end - start
			previousEnd = end
		}
		if seen != total || previousEnd != total {
			t.Fatalf("workers=%d: covered=%d, last end=%d, want %d", workers, seen, previousEnd, total)
		}
	}
}

func TestBoundsExplicitRange(t *testing.T) {
	tests := map[string]struct {
		cfg      config
		wantFrom int
		wantTo   int
	}{
		"start and end": {config{Total: 100, Start: 10, End: 20}, 10, 20},
		"start only":    {config{Total: 100, Start: 10, End: -1}, 10, 100},
		"end only":      {config{Total: 100, Start: -1, End: 20}, 0, 20},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			from, to := test.cfg.bounds()
			if from != test.wantFrom || to != test.wantTo {
				t.Fatalf("bounds() = [%d,%d), want [%d,%d)", from, to, test.wantFrom, test.wantTo)
			}
		})
	}
}

func TestTopicName(t *testing.T) {
	cfg := config{Tenant: "public", Namespace: "default", Prefix: "bench"}
	if got, want := topicName(cfg, 42), "persistent://public/default/bench-00000042"; got != want {
		t.Fatalf("topicName() = %q, want %q", got, want)
	}
}

func TestInitialPosition(t *testing.T) {
	if got := initialPosition("earliest"); got != pulsar.SubscriptionPositionEarliest {
		t.Fatalf("initialPosition(earliest) = %v", got)
	}
	if got := initialPosition("anything-else"); got != pulsar.SubscriptionPositionLatest {
		t.Fatalf("initialPosition(default) = %v", got)
	}
}

func TestTokenTransportAddsBearerToken(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var got string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client := &http.Client{Transport: &tokenTransport{base: http.DefaultTransport, tokenFile: tokenPath}}
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	_ = resp.Body.Close()
	if got != "Bearer secret" {
		t.Fatalf("Authorization = %q, want %q", got, "Bearer secret")
	}
}
