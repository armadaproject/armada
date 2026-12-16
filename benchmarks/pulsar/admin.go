package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

func adminBase(cfg config) string {
	return strings.TrimRight(cfg.AdminURL, "/")
}

func topicShortName(cfg config, i int) string {
	return fmt.Sprintf("%s-%08d", cfg.Prefix, i)
}

func topicName(cfg config, i int) string {
	return fmt.Sprintf("persistent://%s/%s/%s", cfg.Tenant, cfg.Namespace, topicShortName(cfg, i))
}

func topicAdminURL(cfg config, i int) string {
	return fmt.Sprintf(
		"%s/admin/v2/persistent/%s/%s/%s",
		adminBase(cfg),
		url.PathEscape(cfg.Tenant),
		url.PathEscape(cfg.Namespace),
		url.PathEscape(topicShortName(cfg, i)),
	)
}

type tokenTransport struct {
	base      http.RoundTripper
	tokenFile string
}

func (t *tokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	token, err := os.ReadFile(t.tokenFile)
	if err != nil {
		return nil, err
	}
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	return t.base.RoundTrip(clone)
}

func newHTTPClient(cfg config) (*http.Client, error) {
	conns := cfg.Concurrency * 2
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		MaxIdleConns:        conns,
		MaxIdleConnsPerHost: conns,
		MaxConnsPerHost:     conns,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	if cfg.TLSCA != "" || cfg.TLSInsecure {
		tlsConfig := &tls.Config{InsecureSkipVerify: cfg.TLSInsecure}
		if cfg.TLSCA != "" {
			caPEM, err := os.ReadFile(cfg.TLSCA)
			if err != nil {
				return nil, fmt.Errorf("read tls-ca: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, fmt.Errorf("tls-ca %s contains no certificates", cfg.TLSCA)
			}
			tlsConfig.RootCAs = pool
		}
		transport.TLSClientConfig = tlsConfig
	}
	var roundTripper http.RoundTripper = transport
	if cfg.TokenFile != "" {
		roundTripper = &tokenTransport{base: transport, tokenFile: cfg.TokenFile}
	}
	return &http.Client{Timeout: cfg.RequestTimeout, Transport: roundTripper}, nil
}

func newLimiter(r float64, burst int) *rate.Limiter {
	if r <= 0 {
		return nil
	}
	if burst < 1 {
		burst = 1
	}
	return rate.NewLimiter(rate.Limit(r), burst)
}

func doRetry(ctx context.Context, client *http.Client, method, endpoint string, body []byte, attempts int) (int, error) {
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			delay := time.Duration(1<<uint(attempt-1)) * 100 * time.Millisecond
			if delay > 5*time.Second {
				delay = 5 * time.Second
			}
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
		if err != nil {
			return 0, err
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
			continue
		}
		return resp.StatusCode, nil
	}
	return 0, lastErr
}

// parallelRange runs fn for every index in [start, end) using a bounded worker pool.
func parallelRange(ctx context.Context, start, end, concurrency int, lim *rate.Limiter, fn func(context.Context, int)) {
	workers := concurrency
	if workers > end-start {
		workers = end - start
	}
	if workers < 1 {
		return
	}
	jobs := make(chan int, workers*2)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if lim != nil {
					if err := lim.Wait(ctx); err != nil {
						return
					}
				}
				if ctx.Err() != nil {
					return
				}
				fn(ctx, idx)
			}
		}()
	}
loop:
	for i := start; i < end; i++ {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break loop
		}
	}
	close(jobs)
	wg.Wait()
}

func runSetup(ctx context.Context, cfg config) error {
	client, err := newHTTPClient(cfg)
	if err != nil {
		return err
	}
	tenantBody, err := json.Marshal(map[string]any{"allowedClusters": []string{cfg.Cluster}})
	if err != nil {
		return err
	}
	tenantURL := fmt.Sprintf("%s/admin/v2/tenants/%s", adminBase(cfg), url.PathEscape(cfg.Tenant))
	if code, err := doRetry(ctx, client, http.MethodPut, tenantURL, tenantBody, 3); err != nil {
		log.Printf("create tenant %s: %v", cfg.Tenant, err)
	} else if code != http.StatusNoContent && code != http.StatusOK && code != http.StatusConflict {
		log.Printf("create tenant %s: unexpected status %d", cfg.Tenant, code)
	}

	namespaceURL := fmt.Sprintf(
		"%s/admin/v2/namespaces/%s/%s",
		adminBase(cfg),
		url.PathEscape(cfg.Tenant),
		url.PathEscape(cfg.Namespace),
	)
	if code, err := doRetry(ctx, client, http.MethodPut, namespaceURL, nil, 3); err != nil {
		return fmt.Errorf("create namespace %s/%s: %w", cfg.Tenant, cfg.Namespace, err)
	} else if code != http.StatusNoContent && code != http.StatusOK && code != http.StatusConflict {
		return fmt.Errorf("create namespace %s/%s: unexpected status %d", cfg.Tenant, cfg.Namespace, code)
	}
	log.Printf("tenant %s and namespace %s/%s ready", cfg.Tenant, cfg.Tenant, cfg.Namespace)
	return nil
}

func runCreate(ctx context.Context, cfg config, m *benchMetrics) error {
	start, end := cfg.bounds()
	if end <= start {
		return fmt.Errorf("empty topic range [%d,%d)", start, end)
	}
	client, err := newHTTPClient(cfg)
	if err != nil {
		return err
	}
	lim := newLimiter(cfg.Rate, cfg.Concurrency)
	log.Printf("creating %d topics in [%d,%d) with %d workers", end-start, start, end, cfg.Concurrency)
	parallelRange(ctx, start, end, cfg.Concurrency, lim, func(ctx context.Context, i int) {
		begin := time.Now()
		code, err := doRetry(ctx, client, http.MethodPut, topicAdminURL(cfg, i), nil, cfg.Attempts)
		m.createLatency.Observe(time.Since(begin).Seconds())
		if err != nil {
			m.topicCreateError.Inc()
			log.Printf("create %s: %v", topicShortName(cfg, i), err)
			return
		}
		switch code {
		case http.StatusNoContent, http.StatusOK, http.StatusCreated:
			m.topicsCreated.Inc()
		case http.StatusConflict:
			m.topicsExisting.Inc()
		default:
			m.topicCreateError.Inc()
			log.Printf("create %s: unexpected status %d", topicShortName(cfg, i), code)
		}
	})
	return ctx.Err()
}

func runDelete(ctx context.Context, cfg config, m *benchMetrics) error {
	start, end := cfg.bounds()
	if end <= start {
		return fmt.Errorf("empty topic range [%d,%d)", start, end)
	}
	client, err := newHTTPClient(cfg)
	if err != nil {
		return err
	}
	lim := newLimiter(cfg.Rate, cfg.Concurrency)
	log.Printf("deleting %d topics in [%d,%d) with %d workers", end-start, start, end, cfg.Concurrency)
	parallelRange(ctx, start, end, cfg.Concurrency, lim, func(ctx context.Context, i int) {
		begin := time.Now()
		code, err := doRetry(ctx, client, http.MethodDelete, topicAdminURL(cfg, i)+"?force=true", nil, cfg.Attempts)
		m.deleteLatency.Observe(time.Since(begin).Seconds())
		if err != nil {
			m.topicDeleteError.Inc()
			log.Printf("delete %s: %v", topicShortName(cfg, i), err)
			return
		}
		switch code {
		case http.StatusNoContent, http.StatusOK:
			m.topicsDeleted.Inc()
		case http.StatusNotFound:
			m.topicsMissing.Inc()
		default:
			m.topicDeleteError.Inc()
			log.Printf("delete %s: unexpected status %d", topicShortName(cfg, i), code)
		}
	})
	return ctx.Err()
}

func runVerify(ctx context.Context, cfg config, m *benchMetrics) error {
	start, end := cfg.bounds()
	n := end - start
	if n <= 0 {
		return fmt.Errorf("empty topic range [%d,%d)", start, end)
	}
	sample := cfg.Sample
	if sample <= 0 || sample > n {
		sample = n
	}
	client, err := newHTTPClient(cfg)
	if err != nil {
		return err
	}
	log.Printf("verifying %d sampled topics in [%d,%d)", sample, start, end)
	parallelRange(ctx, 0, sample, cfg.Concurrency, nil, func(ctx context.Context, offset int) {
		idx := start
		if sample > 1 {
			idx = start + offset*(n-1)/(sample-1)
		}
		code, err := doRetry(ctx, client, http.MethodGet, topicAdminURL(cfg, idx)+"/stats", nil, 2)
		switch {
		case err != nil:
			m.verifyErrors.Inc()
			log.Printf("verify %s: %v", topicShortName(cfg, idx), err)
		case code == http.StatusOK:
			m.topicsExisting.Inc()
		case code == http.StatusNotFound:
			m.topicsMissing.Inc()
		default:
			m.verifyErrors.Inc()
			log.Printf("verify %s: unexpected status %d", topicShortName(cfg, idx), code)
		}
	})
	return ctx.Err()
}
