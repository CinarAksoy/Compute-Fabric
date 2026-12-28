package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"
)

type HTTP struct {
	URL    string
	Client *http.Client
	Roots  *x509.CertPool
}

func NewHTTP(endpoint, ca string) (*HTTP, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("FABRIC_CONTROLLER_URL must be an HTTPS origin")
	}
	data, err := os.ReadFile(ca)
	if err != nil {
		return nil, errors.New("trusted CA is unreadable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, errors.New("invalid trusted CA")
	}
	return &HTTP{URL: "https://" + u.Host, Roots: roots, Client: &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

type HTTPError struct{ Status int }

var ErrUnavailable = errors.New("Controller connection failed or reply was lost")

func (e *HTTPError) Error() string {
	return fmt.Sprintf("Controller HTTP %d (%s)", e.Status, http.StatusText(e.Status))
}

func (h *HTTP) Request(ctx context.Context, method, path, token, key string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, h.URL+path, bytes.NewReader(body))
	if err != nil {
		return errors.New("cannot construct request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := h.Client.Do(req)
	if err != nil {
		return ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return &HTTPError{resp.StatusCode}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || json.Unmarshal(data, out) != nil {
		return errors.New("invalid or incomplete Controller reply")
	}
	return nil
}
