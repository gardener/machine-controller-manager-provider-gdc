// Copyright 2025 Google LLC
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

// Package client provides a common function to authenticate and instantiate a
// Kubernetes client for GDC.
package client

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"k8s.io/apimachinery/pkg/runtime"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gardener/machine-controller-manager-provider-gdc/gdc/pkg/auth"
)

const (
	// Short TCP dial timeout so new connections to Global or Zonal API servers
	// fail fast when an upstream load-balancer backend is unreachable.
	defaultDialTimeout     = 5 * time.Second
	defaultKeepAlivePeriod = 30 * time.Second

	// A request is sent at most 4 times, waiting 250ms, 500ms and 1s in between.
	defaultMaxTransportAttempts = 4
	defaultInitialRetryBackoff  = 250 * time.Millisecond
	defaultMaxRetryBackoff      = 2 * time.Second
)

// Get returns a Kubernetes client to the specified cluster of GDC.
func Get(
	config *OrgClusterConfig,
	serviceAccount *auth.ServiceAccount,
	scheme *runtime.Scheme,
) (client.WithWatch, error) {
	restConfig, err := getRESTConfig(config, serviceAccount)
	if err != nil {
		return nil, fmt.Errorf("retrieving Kubernetes REST configuration: %w", err)
	}

	c, err := client.NewWithWatch(restConfig, client.Options{
		Scheme: scheme,
	})
	if err != nil {
		return nil, fmt.Errorf("create kubernetes client from config: %w", err)
	}

	return c, nil
}

func getRESTConfig(config *OrgClusterConfig, serviceAccount *auth.ServiceAccount) (*rest.Config, error) {
	certData, err := base64.StdEncoding.DecodeString(config.CAData)
	if err != nil {
		return nil, fmt.Errorf("decode cadata: %w", err)
	}
	audience := config.OrgClusterURL

	stsTS := markTokenErrors(auth.NewCachedSTSTokenSource(audience, serviceAccount, auth.WithCACert(certData)))
	cfg := &rest.Config{
		Host: config.OrgClusterURL,
		Dial: (&net.Dialer{
			Timeout:   defaultDialTimeout,
			KeepAlive: defaultKeepAlivePeriod,
		}).DialContext,
		TLSClientConfig: rest.TLSClientConfig{
			CAData: certData,
		},
	}

	// Injects STS tokens as the bearer authorization header and evicts the cached
	// token on HTTP 401 Unauthorized so server-side token invalidation or key
	// rotation recovers automatically on the next request.
	cfg.Wrap(transport.ResettableTokenSourceWrapTransport(stsTS))
	// Outermost wrapper: retries transient failures. On 401, the retry carries a
	// new token only if the rejected token was cached before that attempt started;
	// client-go's ResetTokenOlderThan does not evict a token minted during the
	// same request.
	cfg.Wrap(newRetryWrapTransport())

	return cfg, nil
}

// tokenError marks a failure to obtain an STS token. The retry transport returns
// it without retrying, because the STS token source already retries on its own.
type tokenError struct{ err error }

func (e *tokenError) Error() string { return e.err.Error() }
func (e *tokenError) Unwrap() error { return e.err }

type tokenErrorMarker struct {
	transport.ResettableTokenSource
}

func markTokenErrors(ts transport.ResettableTokenSource) transport.ResettableTokenSource {
	return tokenErrorMarker{ts}
}

func (s tokenErrorMarker) Token() (*oauth2.Token, error) {
	tok, err := s.ResettableTokenSource.Token()
	if err != nil {
		return nil, &tokenError{err: err}
	}
	return tok, nil
}

func newRetryWrapTransport() func(http.RoundTripper) http.RoundTripper {
	return func(rt http.RoundTripper) http.RoundTripper {
		return &retryTransport{
			base:           rt,
			maxAttempts:    defaultMaxTransportAttempts,
			initialBackoff: defaultInitialRetryBackoff,
			sleepFn:        sleepWithContext,
		}
	}
}

// retryTransport resends a request that failed for a transient reason:
//   - 401, once: the token wrapper below it drops a rejected token that was
//     cached before the attempt started, so the retry carries a new one on
//     later requests of the same client. On a client's first request (when the
//     token was just minted), client-go does not evict it and the retry sends
//     the same token.
//   - 429, 502, 503 and 504 without a Retry-After header (client-go handles
//     responses that have one).
//   - errors before any request bytes are sent, for all verbs: dial errors (DNS
//     lookup and TCP connect, to the server or its proxy) and TLS handshake
//     timeouts.
//   - connection errors (EOF, connection reset, lost HTTP/2 connection) on
//     PUT, DELETE, HEAD and OPTIONS. client-go retries these on GET only.
//
// An error that client-go retries on its own is returned at once, so that the
// two layers do not multiply attempts: connection errors on GET, and EOF and
// timeouts on watch requests.
//
// Requests whose body cannot be replayed are sent once.
type retryTransport struct {
	base           http.RoundTripper
	maxAttempts    int
	initialBackoff time.Duration
	sleepFn        func(context.Context, time.Duration) error
}

var _ utilnet.RoundTripperWrapper = (*retryTransport)(nil)

func (t *retryTransport) WrappedRoundTripper() http.RoundTripper {
	return t.base
}

func (t *retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	maxAttempts := t.maxAttempts
	if !isReplayableBody(req) {
		maxAttempts = 1
	}
	// A caller-supplied Authorization header bypasses the token wrapper, so a
	// retry would send the same rejected credential.
	retryUnauthorized := req.Header.Get("Authorization") == ""
	backoff := t.initialBackoff

	for attempt := 1; ; attempt++ {
		attemptReq, err := cloneRequestForAttempt(req, attempt)
		if err != nil {
			return nil, err
		}
		resp, doErr := t.base.RoundTrip(attemptReq)
		lastAttempt := attempt >= maxAttempts || req.Context().Err() != nil

		var tokErr *tokenError
		switch {
		case doErr != nil:
			if lastAttempt || errors.As(doErr, &tokErr) || !isRetryableError(req, doErr) {
				return nil, doErr
			}
			closeIdleConnections(t.base)
		case resp.StatusCode == http.StatusUnauthorized && retryUnauthorized:
			if lastAttempt {
				return resp, nil
			}
			retryUnauthorized = false
			drainAndClose(resp.Body)
			closeIdleConnections(t.base)
		case isRetryableGatewayStatus(resp.StatusCode) && !hasRetryAfterHeader(resp):
			// POST and PATCH are replayed as well: callers use fixed object names
			// (a create that already went through fails with AlreadyExists, which
			// the caller converges on) and merge patches.
			if lastAttempt {
				return resp, nil
			}
			drainAndClose(resp.Body)
			// 429 is throttling, not a sign of a dead connection: keep the pool.
			if resp.StatusCode != http.StatusTooManyRequests {
				closeIdleConnections(t.base)
			}
		default:
			return resp, nil
		}

		if sleepErr := t.sleepFn(req.Context(), backoff); sleepErr != nil {
			if doErr != nil {
				return nil, doErr
			}
			return nil, sleepErr
		}
		backoff = min(backoff*2, defaultMaxRetryBackoff)
	}
}

func isReplayableBody(req *http.Request) bool {
	return req.Body == nil || req.Body == http.NoBody || req.GetBody != nil
}

func cloneRequestForAttempt(req *http.Request, attempt int) (*http.Request, error) {
	cloned := req.Clone(req.Context())
	if attempt == 1 || req.Body == nil || req.Body == http.NoBody {
		return cloned, nil
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, fmt.Errorf("rewind request body for retry: %w", err)
	}
	cloned.Body = body
	return cloned, nil
}

// isRetryableError reports whether the retry transport resends req after err.
func isRetryableError(req *http.Request, err error) bool {
	if clientGoRetries(req, err) {
		return false
	}
	if isPreRequestError(err) {
		return true
	}
	return isIdempotentMethod(req.Method) && isConnectionError(err)
}

// clientGoRetries reports whether client-go resends req itself after err. Its
// request loop retries up to 10 times: connection errors on GET, and EOF and
// timeouts on watch requests (Request.request and Request.Watch in
// k8s.io/client-go/rest).
func clientGoRetries(req *http.Request, err error) bool {
	if req.Method != http.MethodGet {
		return false
	}
	if isWatchRequest(req) {
		return utilnet.IsProbableEOF(err) || utilnet.IsTimeout(err)
	}
	return isConnectionError(err)
}

func isWatchRequest(req *http.Request) bool {
	return req.Method == http.MethodGet && req.URL.Query().Get("watch") == "true"
}

// isConnectionError reports whether err is a broken connection: EOF, connection
// reset or a lost HTTP/2 connection. The request may have reached the server.
func isConnectionError(err error) bool {
	return utilnet.IsConnectionReset(err) || utilnet.IsProbableEOF(err) || utilnet.IsHTTP2ConnectionLost(err)
}

// isPreRequestError reports whether err happened before any HTTP request bytes
// were sent: while resolving or connecting to the server or its proxy, or while
// waiting for the TLS handshake.
func isPreRequestError(err error) bool {
	if err == nil {
		return false
	}
	// A dial error to a proxy is an OpError "proxyconnect" around the "dial"
	// one, so every OpError in the chain is checked, not only the first.
	var opErr *net.OpError
	for e := err; errors.As(e, &opErr) && opErr != nil; e = opErr.Err {
		if opErr.Op == "dial" {
			return true
		}
	}
	// net/http does not export its TLS handshake timeout error.
	return strings.Contains(err.Error(), "net/http: TLS handshake timeout")
}

func isIdempotentMethod(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

func isRetryableGatewayStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func hasRetryAfterHeader(resp *http.Response) bool {
	return strings.TrimSpace(resp.Header.Get("Retry-After")) != ""
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// drainAndClose reads the rest of a response body so that the connection can be reused.
func drainAndClose(rc io.ReadCloser) {
	if rc == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(rc, 4<<10))
	_ = rc.Close()
}

// closeIdleConnections closes the idle connections of the innermost transport,
// so that a retry does not reuse a connection to a backend that is gone.
func closeIdleConnections(rt http.RoundTripper) {
	type idleCloser interface {
		CloseIdleConnections()
	}
	for rt != nil {
		if ic, ok := rt.(idleCloser); ok {
			ic.CloseIdleConnections()
			return
		}
		wrapper, ok := rt.(utilnet.RoundTripperWrapper)
		if !ok {
			return
		}
		rt = wrapper.WrappedRoundTripper()
	}
}
