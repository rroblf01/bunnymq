package auth

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// HTTPBackend is rabbitmq_auth_backend_http: a web service decides logins
// and accesses. Each check is a GET (query string) or POST (form) request
// to its path; the service answers "allow" (with tags, for a login) or
// "deny" with status 200 or 201.
type HTTPBackend struct {
	Post                                         bool
	UserPath, VHostPath, ResourcePath, TopicPath string
	Client                                       *http.Client
}

// NewHTTPBackend makes an HTTP backend with RabbitMQ's timeouts (15 s by
// default).
func NewHTTPBackend(post bool, user, vhost, resource, topic string, requestTimeout, connectTimeout time.Duration) *HTTPBackend {
	if requestTimeout <= 0 {
		requestTimeout = 15 * time.Second
	}
	return &HTTPBackend{
		Post: post, UserPath: user, VHostPath: vhost, ResourcePath: resource, TopicPath: topic,
		Client: &http.Client{Timeout: requestTimeout},
	}
}

func (h *HTTPBackend) Name() string { return "rabbit_auth_backend_http" }

// HTTPError is a response that is neither 200 nor 201, or a failed request.
type HTTPError struct {
	Code int
	Body string
	Err  error
}

func (e *HTTPError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("{%d,%q}", e.Code, e.Body)
}

// ErlangTerm prints the error as RabbitMQ's {Code, Body} term, which ~tp
// breaks after the code because the refusal message is wider than 80
// columns, indenting the rest under the term.
func (e *HTTPError) ErlangTerm(column int) string {
	if e.Err != nil {
		return "{error," + e.Err.Error() + "}"
	}
	return fmt.Sprintf("{%d,\n%s<<%q>>}", e.Code, strings.Repeat(" ", column+1), e.Body)
}

// BadResponseError is a 200 answer that is neither allow nor deny.
type BadResponseError struct{ Body string }

func (e *BadResponseError) Error() string { return "bad_response: " + e.Body }

func (e *BadResponseError) ErlangTerm(int) string { return fmt.Sprintf("{bad_response,%q}", e.Body) }

// request sends params, in order, and returns the parsed body: stripped of
// spaces and lowercased, as RabbitMQ does.
func (h *HTTPBackend) request(path string, params [][2]string) (string, error) {
	parts := make([]string, len(params))
	for i, p := range params {
		parts[i] = p[0] + "=" + url.QueryEscape(p[1])
	}
	query := strings.Join(parts, "&")
	var resp *http.Response
	var err error
	if h.Post {
		resp, err = h.Client.Post(path, "application/x-www-form-urlencoded", strings.NewReader(query))
	} else {
		sep := "?"
		if strings.Contains(path, "?") {
			sep = "&"
		}
		resp, err = h.Client.Get(path + sep + query)
	}
	if err != nil {
		return "", &HTTPError{Err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", &HTTPError{Err: err}
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", &HTTPError{Code: resp.StatusCode, Body: string(body)}
	}
	return strings.ToLower(strings.Trim(string(body), " ")), nil
}

func (h *HTTPBackend) Login(req LoginRequest) (string, []string, any, error) {
	params := [][2]string{{"username", req.Username}}
	if slices.ContainsFunc(req.Extra, func(e [2]string) bool { return e[0] == "password" }) {
		// The protocol placed the password among its credentials.
		for _, e := range req.Extra {
			if e[0] == "password" {
				e[1] = req.Password
			}
			params = append(params, e)
		}
	} else {
		params = append(append(params, [2]string{"password", req.Password}), req.Extra...)
	}
	body, err := h.request(h.UserPath, params)
	if err != nil {
		return "", nil, nil, err
	}
	switch {
	case body == "deny":
		return "", nil, nil, ErrRefused
	case strings.HasPrefix(body, "allow"):
		return req.Username, ParseTags(strings.TrimPrefix(body, "allow")), nil, nil
	}
	return "", nil, nil, &BadResponseError{Body: body}
}

func (h *HTTPBackend) allow(path string, params [][2]string) (bool, error) {
	body, err := h.request(path, params)
	if err != nil {
		return false, err
	}
	switch {
	case body == "deny":
		return false, nil
	case strings.HasPrefix(body, "allow"):
		return true, nil
	}
	return false, &BadResponseError{Body: body}
}

func (h *HTTPBackend) VHost(id *Identity, vhost, ip string, ctx [][2]string) (bool, error) {
	return h.allow(h.VHostPath, append([][2]string{
		{"username", id.Name}, {"vhost", vhost}, {"ip", ip}, {"tags", strings.Join(id.Tags, " ")},
	}, ctx...))
}

func (h *HTTPBackend) Resource(id *Identity, vhost, kind, name, perm string) (bool, error) {
	return h.allow(h.ResourcePath, [][2]string{
		{"username", id.Name}, {"vhost", vhost}, {"resource", kind}, {"name", name},
		{"permission", perm}, {"tags", strings.Join(id.Tags, " ")},
	})
}

func (h *HTTPBackend) Topic(id *Identity, vhost, exchange, perm, routingKey string, vars map[string]string) (bool, error) {
	params := [][2]string{
		{"username", id.Name}, {"vhost", vhost}, {"resource", "topic"}, {"name", exchange},
		{"permission", perm}, {"tags", strings.Join(id.Tags, " ")}, {"routing_key", routingKey},
	}
	keys := make([]string, 0, len(vars))
	for k := range vars {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		params = append(params, [2]string{"variable_map." + k, vars[k]})
	}
	return h.allow(h.TopicPath, params)
}
