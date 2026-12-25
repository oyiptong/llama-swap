package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestProxy_NoWake(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	defer upstream.Close()
	u, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	p := newProxyServer(u)
	p.noWake = "/health, /v1/models,,"
	p.sendPacket = func(string) error {
		t.Fatal("unexpected wake packet")
		return nil
	}
	for _, path := range []string{"/health", "/v1/models?all=true", "/v1/models/example"} {
		if rec := serve(p, "GET", path); rec.Code != http.StatusServiceUnavailable || rec.Body.Len() == 0 {
			t.Fatalf("%s: got %d %q, want 503 with explanation", path, rec.Code, rec.Body)
		}
	}
	p.setStatus(ready)
	if rec := serve(p, "GET", "/v1/models"); rec.Code != http.StatusAccepted {
		t.Fatalf("got %d, want upstream status 202", rec.Code)
	}
}

func TestProxy_SharedWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestProxy(t, false)
		p.noWake = "/v1/models,"
		var packets atomic.Int32
		p.sendPacket = func(string) error { packets.Add(1); return nil }
		p.upstreamProxy.Transport = readyTransport{}
		const clients = 32
		results := make(chan int, clients)
		for range clients {
			go func() { results <- serve(p, "POST", "/v1/chat/completions").Code }()
		}
		check := func(want int32) {
			t.Helper()
			synctest.Wait()
			if got := packets.Load(); got != want {
				t.Fatalf("got %d packets, want %d", got, want)
			}
		}
		check(1)
		<-time.After(15 * time.Second)
		check(2)
		<-time.After(15 * time.Second)
		check(3)
		p.setStatus(ready)
		for range clients {
			if code := <-results; code != http.StatusNoContent {
				t.Fatalf("got %d, want 204", code)
			}
		}
		p.setStatus(notready)
		<-time.After(time.Minute)
		check(3)
	})
}

type readyTransport struct{}

func (readyTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
}

func TestProxy_LastWaiterLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newTestProxy(t, false)
		var packets atomic.Int32
		p.sendPacket = func(string) error { packets.Add(1); return nil }
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "GET", "/chat", nil))
		}()
		synctest.Wait()
		cancel()
		<-done
		<-time.After(time.Minute)
		if got := packets.Load(); got != 1 {
			t.Fatalf("got %d packets after cancellation, want 1", got)
		}

		p.wakeInterval = 0
		if rec := serve(p, "GET", "/chat"); rec.Code != http.StatusRequestTimeout || packets.Load() != 2 {
			t.Fatalf("retries disabled: got %d and %d total packets, want 408 and 2", rec.Code, packets.Load())
		}
	})
}
