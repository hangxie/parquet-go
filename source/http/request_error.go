package http

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

func displayURL(u *url.URL) string {
	display := url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path, RawPath: u.RawPath}
	return display.String()
}

func responseURL(resp *http.Response, req *http.Request) *url.URL {
	if resp.Request != nil && resp.Request.URL != nil {
		return resp.Request.URL
	}
	return req.URL
}

// redactRequestError keeps the original cause available while protecting URL-bearing diagnostics.
func redactRequestError(resp *http.Response, err error) error {
	var original *url.Error
	if !errors.As(err, &original) {
		return err
	}

	target, parseErr := url.Parse(original.URL)
	endpoint := "<redacted>"
	if parseErr == nil {
		// On a rejected redirect, net/http puts the raw Location in the error.
		if !target.IsAbs() && resp != nil && resp.Request != nil && resp.Request.URL != nil {
			target = resp.Request.URL.ResolveReference(target)
		}
		endpoint = displayURL(target)
	}

	cause := original.Err
	var nested *url.Error
	var message string
	switch {
	case original.Op == "parse":
		message = "invalid request URL"
	case resp != nil:
		// CheckRedirect errors can quote the URL; the default redirect limit has fixed text.
		message = "redirect rejected"
		if cause.Error() == "stopped after 10 redirects" {
			message = "stopped after 10 redirects"
		}
	case errors.As(cause, &nested):
		message = "HTTP request failed"
	case strings.HasPrefix(cause.Error(), "failed to parse Location header"):
		message = "invalid redirect URL"
	case target != nil && target.RawQuery != "" && strings.Contains(cause.Error(), "?"+target.RawQuery):
		// Client.Timeout can copy a nested URL error into plain text.
		message = "HTTP request failed"
	}
	if message != "" {
		cause = &requestCause{original: original, message: message}
	}
	return &url.Error{Op: original.Op, URL: endpoint, Err: cause}
}

type requestCause struct {
	original *url.Error
	message  string
}

func (e *requestCause) Error() string   { return e.message }
func (e *requestCause) Unwrap() error   { return e.original.Err }
func (e *requestCause) Timeout() bool   { return e.original.Timeout() }
func (e *requestCause) Temporary() bool { return e.original.Temporary() }
