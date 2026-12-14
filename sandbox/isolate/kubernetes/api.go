package kubernetes

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// apiError is a failed API call: the HTTP status and the API's Status body.
type apiError struct {
	Code    int
	Reason  string
	Message string
}

func (e *apiError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("kubernetes API: %d %s: %s", e.Code, e.Reason, e.Message)
	}
	return fmt.Sprintf("kubernetes API: %d %s", e.Code, e.Reason)
}

func isNotFound(err error) bool {
	var e *apiError
	return errors.As(err, &e) && e.Code == http.StatusNotFound
}

// isQuota reports whether err is a create the namespace's ResourceQuota
// refused: the cluster-wide capacity is used up for now.
func isQuota(err error) bool {
	var e *apiError
	return errors.As(err, &e) && e.Code == http.StatusForbidden && strings.Contains(e.Message, "exceeded quota")
}

// client is the few Kubernetes API calls the driver makes, in one
// namespace, as the service account whose token is in a file.
type client struct {
	base      *url.URL
	namespace string
	http      *http.Client
	tokenFile string

	mu      sync.Mutex
	token   string
	tokenAt time.Time
}

// tokenRefresh is how long a read token is reused. The kubelet rotates a
// projected token well before it expires, so reading it again each minute
// always holds a valid one.
const tokenRefresh = time.Minute

func newClient(server, namespace, tokenFile, caFile string, hc *http.Client) (*client, error) {
	base, err := url.Parse(server)
	if err != nil || base.Scheme != "https" || base.Host == "" {
		return nil, fmt.Errorf("isolate: kubernetes: API server %q: want an https:// URL", server)
	}
	if hc == nil {
		pem, err := os.ReadFile(caFile) //nolint:gosec // the operator names the CA file
		if err != nil {
			return nil, fmt.Errorf("isolate: kubernetes: CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("isolate: kubernetes: CA file %s: no certificate", caFile)
		}
		// HTTP/1.1 only: an exec stream is a WebSocket upgrade, which
		// HTTP/2 does not carry.
		hc = &http.Client{Transport: &http.Transport{
			Proxy:               nil,
			TLSClientConfig:     &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
		}}
	}
	return &client{base: base, namespace: namespace, http: hc, tokenFile: tokenFile}, nil
}

// bearer returns the service account token, read again after tokenRefresh.
func (c *client) bearer() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && time.Since(c.tokenAt) < tokenRefresh {
		return c.token, nil
	}
	b, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return "", fmt.Errorf("isolate: kubernetes: token: %w", err)
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", fmt.Errorf("isolate: kubernetes: token file %s is empty", c.tokenFile)
	}
	c.token, c.tokenAt = t, time.Now()
	return t, nil
}

// url is the API URL of path, with query.
func (c *client) url(path string, query url.Values) string {
	u := *c.base
	u.Path = strings.TrimSuffix(u.Path, "/") + path
	u.RawQuery = query.Encode()
	return u.String()
}

// maxBody bounds what the driver reads of one response.
const maxBody = 8 << 20

// do sends one API request. A body is sent as JSON (contentType empty) or
// with contentType; out, when set, receives the JSON response.
func (c *client) do(ctx context.Context, method, path string, query url.Values, body any, contentType string, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
		if contentType == "" {
			contentType = "application/json"
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url(path, query), rd)
	if err != nil {
		return err
	}
	token, err := c.bearer()
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("kubernetes API: %s %s: %w", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return fmt.Errorf("kubernetes API: %s %s: %w", method, path, err)
	}
	if resp.StatusCode/100 != 2 {
		return decodeError(resp.StatusCode, raw)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("kubernetes API: %s %s: %w", method, path, err)
		}
	}
	return nil
}

// decodeError turns a failed response into an apiError.
func decodeError(code int, raw []byte) error {
	var st status
	if json.Unmarshal(raw, &st) == nil && (st.Message != "" || st.Reason != "") {
		return &apiError{Code: code, Reason: st.Reason, Message: st.Message}
	}
	msg := strings.TrimSpace(string(raw))
	if len(msg) > 512 {
		msg = msg[:512]
	}
	return &apiError{Code: code, Reason: http.StatusText(code), Message: msg}
}

func (c *client) podsPath() string {
	return "/api/v1/namespaces/" + url.PathEscape(c.namespace) + "/pods"
}

func (c *client) createPod(ctx context.Context, p *pod) (*pod, error) {
	var out pod
	if err := c.do(ctx, http.MethodPost, c.podsPath(), nil, p, "", &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *client) getPod(ctx context.Context, name string) (*pod, error) {
	var out pod
	if err := c.do(ctx, http.MethodGet, c.podsPath()+"/"+url.PathEscape(name), nil, nil, "", &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *client) listPods(ctx context.Context, selector string) ([]pod, error) {
	var out podList
	if err := c.do(ctx, http.MethodGet, c.podsPath(), url.Values{"labelSelector": {selector}}, nil, "", &out); err != nil {
		return nil, err
	}
	return out.Items, nil
}

// deletePod deletes a pod with a one second grace period: the kubelet
// kills its processes and confirms before the object, and the quota it
// holds, go away. Zero would remove the object at once, before the node
// has stopped anything. A pod already gone is not an error.
func (c *client) deletePod(ctx context.Context, name string) error {
	grace := int64(1)
	opts := map[string]any{"gracePeriodSeconds": &grace, "propagationPolicy": "Background"}
	err := c.do(ctx, http.MethodDelete, c.podsPath()+"/"+url.PathEscape(name), nil, opts, "", nil)
	if isNotFound(err) {
		return nil
	}
	return err
}

func (c *client) listNetworkPolicies(ctx context.Context) ([]networkPolicy, error) {
	var out networkPolicyList
	path := "/apis/networking.k8s.io/v1/namespaces/" + url.PathEscape(c.namespace) + "/networkpolicies"
	if err := c.do(ctx, http.MethodGet, path, nil, nil, "", &out); err != nil {
		return nil, err
	}
	return out.Items, nil
}

func (c *client) leasesPath() string {
	return "/apis/coordination.k8s.io/v1/namespaces/" + url.PathEscape(c.namespace) + "/leases"
}

func (c *client) createLease(ctx context.Context, l *lease) error {
	return c.do(ctx, http.MethodPost, c.leasesPath(), nil, l, "", nil)
}

// patchLease merges spec into the lease name.
func (c *client) patchLease(ctx context.Context, name string, spec leaseSpec) error {
	return c.do(ctx, http.MethodPatch, c.leasesPath()+"/"+url.PathEscape(name), nil,
		map[string]any{"spec": spec}, "application/merge-patch+json", nil)
}

func (c *client) listLeases(ctx context.Context, selector string) ([]lease, error) {
	var out leaseList
	if err := c.do(ctx, http.MethodGet, c.leasesPath(), url.Values{"labelSelector": {selector}}, nil, "", &out); err != nil {
		return nil, err
	}
	return out.Items, nil
}

func (c *client) deleteLease(ctx context.Context, name string) error {
	err := c.do(ctx, http.MethodDelete, c.leasesPath()+"/"+url.PathEscape(name), nil, nil, "", nil)
	if isNotFound(err) {
		return nil
	}
	return err
}

// parseQuantity reads a Kubernetes resource quantity ("500m", "1",
// "512Mi", "1e3", "0.5") as thousandths of its unit. The API server
// rewrites the quantities it stores into a canonical form, so the driver
// compares values, never strings.
func parseQuantity(s string) (int64, error) {
	num, suffix := s, ""
	if i := strings.IndexFunc(s, func(r rune) bool { return (r < '0' || r > '9') && r != '.' && r != '+' && r != '-' }); i >= 0 {
		num, suffix = s[:i], s[i:]
	}
	factor := new(big.Rat).SetInt64(1)
	switch suffix {
	case "":
	case "m":
		factor.SetFrac64(1, 1000)
	case "k":
		factor.SetInt64(1000)
	case "M":
		factor.SetInt64(1000 * 1000)
	case "G":
		factor.SetInt64(1000 * 1000 * 1000)
	case "T":
		factor.SetInt64(1000 * 1000 * 1000 * 1000)
	case "Ki":
		factor.SetInt64(1 << 10)
	case "Mi":
		factor.SetInt64(1 << 20)
	case "Gi":
		factor.SetInt64(1 << 30)
	case "Ti":
		factor.SetInt64(1 << 40)
	default:
		if (suffix[0] == 'e' || suffix[0] == 'E') && len(suffix) > 1 {
			num = s // big.Rat reads a decimal exponent itself
			break
		}
		return 0, fmt.Errorf("quantity %q: unknown suffix", s)
	}
	v, ok := new(big.Rat).SetString(num)
	if !ok || v.Sign() < 0 {
		return 0, fmt.Errorf("quantity %q", s)
	}
	v.Mul(v, factor)
	v.Mul(v, big.NewRat(1000, 1))
	if !v.IsInt() || !v.Num().IsInt64() {
		return 0, fmt.Errorf("quantity %q: out of range", s)
	}
	return v.Num().Int64(), nil
}
