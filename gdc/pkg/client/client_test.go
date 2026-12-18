// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package client

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"

	"github.com/gardener/machine-controller-manager-provider-gdc/gdc/pkg/auth"
)

func generateTestECPrivateKeyPEM(t *testing.T) string {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ECDSA key: %v", err)
	}
	der, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal ECDSA key: %v", err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}))
}

func TestGetRESTConfig_RetriesWithNewTokenOn401(t *testing.T) {
	var stsCalls atomic.Int32
	stsServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := stsCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("sts-token-%d", n),
			"expires_in":   43200,
		})
	}))
	defer stsServer.Close()

	var invalidateFirstToken atomic.Bool
	var lastAuthHeader atomic.Value
	apiServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHdr := r.Header.Get("Authorization")
		lastAuthHeader.Store(authHdr)
		if invalidateFirstToken.Load() && authHdr == "Bearer sts-token-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","reason":"Unauthorized","code":401}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer apiServer.Close()

	var caBundle []byte
	for _, cert := range []*x509.Certificate{stsServer.Certificate(), apiServer.Certificate()} {
		caBundle = append(caBundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})...)
	}

	sa := &auth.ServiceAccount{
		Name:         "test-sa",
		Project:      "test-project",
		PrivateKeyID: "test-key-id",
		PrivateKey:   generateTestECPrivateKeyPEM(t),
		TokenURI:     stsServer.URL,
	}

	restCfg, err := getRESTConfig(&OrgClusterConfig{
		OrgClusterURL: apiServer.URL,
		CAData:        base64.StdEncoding.EncodeToString(caBundle),
	}, sa)
	if err != nil {
		t.Fatalf("getRESTConfig: %v", err)
	}

	httpClient, err := rest.HTTPClientFor(restCfg)
	if err != nil {
		t.Fatalf("rest.HTTPClientFor: %v", err)
	}

	doRequest := func() int {
		t.Helper()
		resp, err := httpClient.Get(apiServer.URL + "/api/v1/nodes")
		if err != nil {
			t.Fatalf("GET failed: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	if got := doRequest(); got != http.StatusOK {
		t.Fatalf("request 1 status = %d, want 200", got)
	}
	if got := stsCalls.Load(); got != 1 {
		t.Fatalf("after request 1 stsCalls = %d, want 1", got)
	}
	if got := lastAuthHeader.Load().(string); got != "Bearer sts-token-1" {
		t.Fatalf("request 1 auth = %q, want Bearer sts-token-1", got)
	}

	if got := doRequest(); got != http.StatusOK {
		t.Fatalf("request 2 status = %d, want 200", got)
	}
	if got := stsCalls.Load(); got != 1 {
		t.Fatalf("after request 2 stsCalls = %d, want 1 (cached)", got)
	}

	invalidateFirstToken.Store(true)

	// Request 3 receives 401 for the cached token and is retried once with a new one.
	if got := doRequest(); got != http.StatusOK {
		t.Fatalf("request 3 status = %d, want 200 (retried with a new token)", got)
	}
	if got := stsCalls.Load(); got != 2 {
		t.Fatalf("after request 3 stsCalls = %d, want 2", got)
	}
	if got := lastAuthHeader.Load().(string); got != "Bearer sts-token-2" {
		t.Fatalf("request 3 auth = %q, want Bearer sts-token-2", got)
	}

	// Request 4 reuses the refreshed cached sts-token-2.
	if got := doRequest(); got != http.StatusOK {
		t.Fatalf("request 4 status = %d, want 200", got)
	}
	if got := stsCalls.Load(); got != 2 {
		t.Fatalf("after request 4 stsCalls = %d, want 2 (cached)", got)
	}
}

type countingTokenSource struct {
	calls atomic.Int32
	err   error
}

func (c *countingTokenSource) Token() (*oauth2.Token, error) {
	n := c.calls.Add(1)
	if c.err != nil {
		return nil, c.err
	}
	return &oauth2.Token{AccessToken: fmt.Sprintf("tok-%d", n), Expiry: time.Now().Add(time.Hour)}, nil
}

// fakeBase is the innermost transport of a test: it counts attempts and
// CloseIdleConnections calls.
type fakeBase struct {
	fn         func(attempt int32, req *http.Request) (*http.Response, error)
	attempts   atomic.Int32
	idleClosed atomic.Int32
}

func (f *fakeBase) RoundTrip(req *http.Request) (*http.Response, error) {
	return f.fn(f.attempts.Add(1), req)
}

func (f *fakeBase) CloseIdleConnections() { f.idleClosed.Add(1) }

func response(code int, header http.Header) *http.Response {
	return &http.Response{StatusCode: code, Header: header, Body: io.NopCloser(strings.NewReader("body"))}
}

// newTestTransport builds the same chain as getRESTConfig: retry transport
// around client-go's resettable token transport around base.
func newTestTransport(base http.RoundTripper, ts oauth2.TokenSource) *retryTransport {
	cached := markTokenErrors(transport.NewCachedTokenSource(ts))
	return &retryTransport{
		base:           transport.ResettableTokenSourceWrapTransport(cached)(base),
		maxAttempts:    defaultMaxTransportAttempts,
		initialBackoff: time.Millisecond,
		sleepFn:        func(context.Context, time.Duration) error { return nil },
	}
}

func newTestRequest(t *testing.T, method string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, "https://mgmt.example.com/api", body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	return req
}

func TestRetryTransportRetriesUnauthorizedOnceWithNewTokenAndRewoundBody(t *testing.T) {
	const payload = `{"kind":"Backend"}`
	var rejectFirstToken atomic.Bool
	ts := &countingTokenSource{}
	base := &fakeBase{fn: func(attempt int32, req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		if string(body) != payload {
			t.Errorf("attempt %d: body = %q, want %q", attempt, body, payload)
		}
		if rejectFirstToken.Load() && req.Header.Get("Authorization") == "Bearer tok-1" {
			return response(http.StatusUnauthorized, nil), nil
		}
		return response(http.StatusOK, nil), nil
	}}
	rt := newTestTransport(base, ts)

	post := func() int {
		t.Helper()
		resp, err := rt.RoundTrip(newTestRequest(t, http.MethodPost, bytes.NewReader([]byte(payload))))
		if err != nil {
			t.Fatalf("RoundTrip: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}

	// Request 1 caches tok-1.
	if got := post(); got != http.StatusOK {
		t.Fatalf("request 1 status = %d, want 200", got)
	}

	// The server stops accepting tok-1. client-go drops a rejected token only if
	// it was cached before the request started, hence the short sleep.
	time.Sleep(2 * time.Millisecond)
	rejectFirstToken.Store(true)

	// Request 2 is rejected with tok-1 and retried once with tok-2.
	if got := post(); got != http.StatusOK {
		t.Fatalf("request 2 status = %d, want 200", got)
	}
	if got := base.attempts.Load(); got != 3 {
		t.Errorf("attempts = %d, want 3", got)
	}
	if got := ts.calls.Load(); got != 2 {
		t.Errorf("token fetches = %d, want 2", got)
	}
	if base.idleClosed.Load() == 0 {
		t.Errorf("idle connections were not closed before the 401 retry")
	}
}

// timeoutError is a net.Error that reports a timeout.
type timeoutError string

func (e timeoutError) Error() string { return string(e) }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestRetryTransportRetryPolicy(t *testing.T) {
	errDial := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	errDialDNS := &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "mgmt.example.com"}}
	errDialTimeout := &net.OpError{Op: "dial", Net: "tcp", Err: timeoutError("i/o timeout")}
	errDialProxy := &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errDial}
	errDialWrapped := fmt.Errorf("round trip: %w", errDial)
	errTLSTimeout := timeoutError("net/http: TLS handshake timeout")
	errReadReset := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	errCert := errors.New("tls: failed to verify certificate: x509: certificate signed by unknown authority")

	tests := []struct {
		name string
		// method defaults to GET; POST, PUT, and PATCH carry a body.
		method string
		// watch marks the request as a watch (GET with watch=true).
		watch bool
		// explicitAuth sets an Authorization header on the request.
		explicitAuth bool
		// noReplay removes GetBody, so the body cannot be sent twice.
		noReplay bool
		// retryAfter adds a Retry-After header to every response.
		retryAfter bool
		// answers lists what the server returns per attempt (a status code or
		// an error); the last entry repeats.
		answers        []any
		wantAttempts   int32
		wantStatus     int
		wantErr        error
		wantIdleClosed bool
	}{
		{name: "dial error, then 503, then 200", answers: []any{errDial, 503, 200}, wantAttempts: 3, wantStatus: 200, wantIdleClosed: true},
		{name: "DNS dial error is retried", answers: []any{errDialDNS, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "dial error on POST is retried", method: http.MethodPost, answers: []any{errDial, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "dial error on PATCH is retried", method: http.MethodPatch, answers: []any{errDial, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "dial error to a proxy is retried", method: http.MethodPost, answers: []any{errDialProxy, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "wrapped dial error is retried", method: http.MethodPost, answers: []any{errDialWrapped, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "dial timeout is retried", answers: []any{errDialTimeout, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "TLS handshake timeout is retried", answers: []any{errTLSTimeout, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "TLS handshake timeout on POST is retried", method: http.MethodPost, answers: []any{errTLSTimeout, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "dial error on POST is not retried when the body cannot be replayed", method: http.MethodPost, noReplay: true, answers: []any{errDial}, wantAttempts: 1, wantErr: errDial},
		{name: "persistent dial error gives up after 4 attempts", answers: []any{errDial}, wantAttempts: 4, wantErr: errDial, wantIdleClosed: true},
		{name: "502 and 504 are retried", answers: []any{502, 504, 200}, wantAttempts: 3, wantStatus: 200, wantIdleClosed: true},
		{name: "gateway error on POST is retried", method: http.MethodPost, answers: []any{503, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "persistent 503 gives up after 4 attempts", answers: []any{503}, wantAttempts: 4, wantStatus: 503, wantIdleClosed: true},
		{name: "429 is retried and keeps idle connections", answers: []any{429, 200}, wantAttempts: 2, wantStatus: 200},
		{name: "429 with Retry-After is left to client-go", retryAfter: true, answers: []any{429}, wantAttempts: 1, wantStatus: 429},
		{name: "503 with Retry-After is left to client-go", retryAfter: true, answers: []any{503}, wantAttempts: 1, wantStatus: 503},
		{name: "persistent 401 is retried once", answers: []any{401}, wantAttempts: 2, wantStatus: 401, wantIdleClosed: true},
		{name: "401 with a caller-supplied Authorization header is not retried", explicitAuth: true, answers: []any{401}, wantAttempts: 1, wantStatus: 401},
		{name: "500 is not retried", answers: []any{500}, wantAttempts: 1, wantStatus: 500},
		{name: "read reset on GET is left to client-go", answers: []any{errReadReset}, wantAttempts: 1, wantErr: errReadReset},
		{name: "EOF on GET is left to client-go", answers: []any{io.EOF}, wantAttempts: 1, wantErr: io.EOF},
		{name: "read reset on PUT is retried", method: http.MethodPut, answers: []any{errReadReset, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "read reset on DELETE is retried", method: http.MethodDelete, answers: []any{errReadReset, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "persistent EOF on DELETE gives up after 4 attempts", method: http.MethodDelete, answers: []any{io.EOF}, wantAttempts: 4, wantErr: io.EOF, wantIdleClosed: true},
		{name: "read reset on POST is not retried", method: http.MethodPost, answers: []any{errReadReset}, wantAttempts: 1, wantErr: errReadReset},
		{name: "read reset on PATCH is not retried", method: http.MethodPatch, answers: []any{errReadReset}, wantAttempts: 1, wantErr: errReadReset},
		{name: "certificate error on DELETE is not retried", method: http.MethodDelete, answers: []any{errCert}, wantAttempts: 1, wantErr: errCert},
		{name: "dial error on watch is retried", watch: true, answers: []any{errDial, 200}, wantAttempts: 2, wantStatus: 200, wantIdleClosed: true},
		{name: "dial timeout on watch is left to client-go", watch: true, answers: []any{errDialTimeout}, wantAttempts: 1, wantErr: errDialTimeout},
		{name: "TLS handshake timeout on watch is left to client-go", watch: true, answers: []any{errTLSTimeout}, wantAttempts: 1, wantErr: errTLSTimeout},
		{name: "EOF on watch is left to client-go", watch: true, answers: []any{io.EOF}, wantAttempts: 1, wantErr: io.EOF},
		{name: "503 is not retried when the body cannot be replayed", method: http.MethodPost, noReplay: true, answers: []any{503}, wantAttempts: 1, wantStatus: 503},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			base := &fakeBase{fn: func(attempt int32, _ *http.Request) (*http.Response, error) {
				answer := tc.answers[min(int(attempt), len(tc.answers))-1]
				if err, ok := answer.(error); ok {
					return nil, err
				}
				header := http.Header{}
				if tc.retryAfter {
					header.Set("Retry-After", "5")
				}
				return response(answer.(int), header), nil
			}}
			rt := newTestTransport(base, &countingTokenSource{})

			method := tc.method
			if method == "" {
				method = http.MethodGet
			}
			var body io.Reader
			if method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch {
				body = bytes.NewReader([]byte("{}"))
			}
			req := newTestRequest(t, method, body)
			if tc.watch {
				req.URL.RawQuery = "watch=true"
			}
			if tc.noReplay {
				req.GetBody = nil
			}
			if tc.explicitAuth {
				req.Header.Set("Authorization", "Bearer supplied-by-caller")
			}

			resp, err := rt.RoundTrip(req)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode != tc.wantStatus {
					t.Errorf("status = %d, want %d", resp.StatusCode, tc.wantStatus)
				}
			}
			if got := base.attempts.Load(); got != tc.wantAttempts {
				t.Errorf("attempts = %d, want %d", got, tc.wantAttempts)
			}
			if got := base.idleClosed.Load() > 0; got != tc.wantIdleClosed {
				t.Errorf("idle connections closed = %t, want %t", got, tc.wantIdleClosed)
			}
		})
	}
}

func TestRetryTransportDoesNotRetryTokenErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "generic STS error", err: errors.New("sts unavailable")},
		{name: "STS dial error", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ts := &countingTokenSource{err: tc.err}
			base := &fakeBase{fn: func(int32, *http.Request) (*http.Response, error) {
				return response(http.StatusOK, nil), nil
			}}

			_, err := newTestTransport(base, ts).RoundTrip(newTestRequest(t, http.MethodGet, nil))
			if !errors.Is(err, tc.err) {
				t.Fatalf("error = %v, want %v", err, tc.err)
			}
			if got := ts.calls.Load(); got != 1 {
				t.Errorf("token fetches = %d, want 1 (the STS token source retries on its own)", got)
			}
			if got := base.attempts.Load(); got != 0 {
				t.Errorf("requests sent = %d, want 0", got)
			}
		})
	}
}

func TestRetryTransportStopsWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	base := &fakeBase{fn: func(int32, *http.Request) (*http.Response, error) {
		cancel()
		return response(http.StatusServiceUnavailable, nil), nil
	}}
	rt := newTestTransport(base, &countingTokenSource{})

	resp, err := rt.RoundTrip(newTestRequest(t, http.MethodGet, nil).WithContext(ctx))
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	_ = resp.Body.Close()
	if got := base.attempts.Load(); got != 1 {
		t.Errorf("attempts = %d, want 1", got)
	}
}
