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

package auth

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"golang.org/x/oauth2"
	"k8s.io/client-go/transport"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/clock"
)

// #nosec G101 -- RFC 8693 OAuth 2.0 token-type URN constants, not credentials
const (
	tokenExchangeType       = "urn:ietf:params:oauth:token-type:token-exchange"
	accessTokenType         = "urn:ietf:params:oauth:token-type:access_token"
	serviceAccountTokenType = "urn:k8s:params:oauth:token-type:serviceaccount"

	maxSTSResponseBytes  = 1 << 20
	maxSTSErrorBodyBytes = 4 << 10
)

type Option func(*optionalConfig)

// WithCACert sets the CA certificate to be used for server certificate
// validation.
func WithCACert(caCert []byte) Option {
	return func(cfg *optionalConfig) {
		cfg.caCert = caCert
	}
}

// NewCachedSTSTokenSource creates a resettable oauth2.TokenSource that caches
// STS tokens for the specified audience. The returned token source requests a
// new STS token when the cached token is expired or explicitly reset (for
// example, after an HTTP 401 Unauthorized response).
func NewCachedSTSTokenSource(
	audience string,
	saConfig *ServiceAccount,
	opts ...Option,
) transport.ResettableTokenSource {
	stsTS := NewSTSTokenSource(audience, saConfig, opts...)
	return transport.NewCachedTokenSource(stsTS)
}

type optionalConfig struct {
	caCert []byte
}

func NewSTSTokenSource(
	audience string,
	saConfig *ServiceAccount,
	opts ...Option,
) oauth2.TokenSource {
	cfg := &optionalConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	jwtTS := newJWTTokenSource(saConfig)

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if len(cfg.caCert) != 0 {
		caCertPool := x509.NewCertPool()
		caCertPool.AppendCertsFromPEM(cfg.caCert)
		tlsCfg.RootCAs = caCertPool
	}
	tr.TLSClientConfig = tlsCfg

	return &stsTokenSource{
		tokenURI:       saConfig.TokenURI,
		audience:       audience,
		jwtTokenSource: jwtTS,
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   30 * time.Second,
		},
		clock: clock.RealClock{},
	}
}

type stsTokenSource struct {
	tokenURI       string
	audience       string
	jwtTokenSource oauth2.TokenSource
	httpClient     *http.Client
	clock          clock.PassiveClock
}

type generateAccessTokenResp struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"` // relative seconds from now
}

// Exchanges signed JWT token for STS token.
// Equivalent python method: https://github.com/googleapis/google-auth-library-python/blob/main/google/oauth2/gdch_credentials.py#L124
func (ts *stsTokenSource) Token() (*oauth2.Token, error) {
	jwtToken, err := ts.jwtTokenSource.Token()
	if err != nil {
		return nil, fmt.Errorf("jwt token: %v", err)
	}

	data := map[string]string{
		"grant_type":           tokenExchangeType,
		"audience":             ts.audience,
		"requested_token_type": accessTokenType,
		"subject_token":        jwtToken.AccessToken,
		"subject_token_type":   serviceAccountTokenType,
	}
	jsonData, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("marshal request body: %v", err)
	}

	client := ts.httpClient
	if client == nil {
		client = http.DefaultClient
	}

	// Use Kubernetes' standard retry.OnError (retry.DefaultBackoff) to retry
	// transient network errors, TLS handshake resets, or HTTP 5xx responses when
	// exchanging tokens against the GDC STS endpoint from external CI runners.
	var (
		resp     *http.Response
		respBody []byte
	)
	err = retry.OnError(retry.DefaultBackoff, func(err error) bool {
		return err != nil
	}, func() error {
		req, reqErr := http.NewRequest("POST", ts.tokenURI, bytes.NewReader(jsonData))
		if reqErr != nil {
			return fmt.Errorf("create request: %v", reqErr)
		}
		req.Header.Set("Content-Type", "application/json")

		var doErr error
		resp, doErr = client.Do(req)
		if doErr != nil {
			return fmt.Errorf("fetch token: %w", doErr)
		}
		var readErr error
		respBody, readErr = io.ReadAll(io.LimitReader(resp.Body, maxSTSResponseBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return fmt.Errorf("read fetched token: %w", readErr)
		}
		if resp.StatusCode >= http.StatusInternalServerError {
			errBody := respBody
			if len(errBody) > maxSTSErrorBodyBytes {
				errBody = errBody[:maxSTSErrorBodyBytes]
			}
			// Retry on HTTP 5xx server errors; 4xx client errors do not retry.
			return &oauth2.RetrieveError{
				Response: resp,
				Body:     errBody,
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		errBody := respBody
		if len(errBody) > maxSTSErrorBodyBytes {
			errBody = errBody[:maxSTSErrorBodyBytes]
		}
		return nil, &oauth2.RetrieveError{
			Response: resp,
			Body:     errBody,
		}
	}

	var tokenResp generateAccessTokenResp
	if err := json.Unmarshal(respBody, &tokenResp); err != nil {
		return nil, fmt.Errorf("unmarshal: %v", err)
	}
	expiry := ts.clock.Now().Add(time.Duration(tokenResp.ExpiresIn) * time.Second)
	return &oauth2.Token{
		AccessToken: tokenResp.AccessToken,
		TokenType:   "Bearer",
		Expiry:      expiry,
	}, nil
}
