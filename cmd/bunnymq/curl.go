package main

import (
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// runCurl is a minimal curl for healthchecks written for RabbitMQ images,
// such as `curl -f -u guest:guest http://localhost:15672/api/health/checks/alarms`.
// It supports -f, -s, -S, -k, -L, -I, -u, -o, -X, -H, -d, -m and
// --connect-timeout; curl's exit codes 0, 6/7 (cannot connect), 22 (HTTP
// error with -f) and 28 (timeout) are used.
func runCurl(argv []string) {
	var (
		fail, silent, showErr, insecure, follow, head bool
		user, output, method, data                    string
		headers                                       []string
		timeout                                       = 0 * time.Second
		urls                                          []string
	)
	needValue := func(i int) string {
		if i+1 >= len(argv) {
			fmt.Fprintf(os.Stderr, "curl: option %s: requires parameter\n", argv[i])
			os.Exit(2)
		}
		return argv[i+1]
	}
	for i := 0; i < len(argv); i++ {
		a := argv[i]
		if !strings.HasPrefix(a, "-") || a == "-" {
			urls = append(urls, a)
			continue
		}
		if !strings.HasPrefix(a, "--") && len(a) > 2 {
			// Combined short flags such as -fsS.
			expanded := []string{}
			for _, c := range a[1:] {
				expanded = append(expanded, "-"+string(c))
			}
			argv = append(argv[:i], append(expanded, argv[i+1:]...)...)
			a = argv[i]
		}
		switch a {
		case "-f", "--fail", "--fail-with-body":
			fail = true
		case "-s", "--silent":
			silent = true
		case "-S", "--show-error":
			showErr = true
		case "-k", "--insecure":
			insecure = true
		case "-L", "--location":
			follow = true
		case "-I", "--head":
			head, method = true, http.MethodHead
		case "-u", "--user":
			user = needValue(i)
			i++
		case "-o", "--output":
			output = needValue(i)
			i++
		case "-X", "--request":
			method = needValue(i)
			i++
		case "-H", "--header":
			headers = append(headers, needValue(i))
			i++
		case "-d", "--data", "--data-raw", "--data-binary":
			data = needValue(i)
			i++
		case "-m", "--max-time", "--connect-timeout":
			var secs float64
			_, _ = fmt.Sscan(needValue(i), &secs)
			timeout = time.Duration(secs * float64(time.Second))
			i++
		case "-v", "--verbose", "-i", "--include", "--retry", "-w", "--write-out":
			if a == "--retry" || a == "-w" || a == "--write-out" {
				i++
			}
		default:
			// Unknown options are ignored so healthchecks keep working.
		}
	}
	if len(urls) == 0 {
		fmt.Fprintln(os.Stderr, "curl: no URL specified")
		os.Exit(2)
	}
	report := func(code int, format string, args ...any) {
		if !silent || showErr {
			fmt.Fprintf(os.Stderr, "curl: (%d) "+format+"\n", append([]any{code}, args...)...)
		}
		os.Exit(code)
	}
	client := &http.Client{Timeout: timeout, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: insecure}, //nolint:gosec // only with -k, as curl
	}}
	if !follow {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	var out io.Writer = os.Stdout
	if output != "" && output != "-" {
		f, err := os.Create(output)
		if err != nil {
			report(23, "%v", err)
		}
		defer f.Close()
		out = f
	}
	for _, raw := range urls {
		if !strings.Contains(raw, "://") {
			raw = "http://" + raw
		}
		m := method
		var body io.Reader
		if data != "" {
			body = strings.NewReader(data)
			if m == "" {
				m = http.MethodPost
			}
		}
		if m == "" {
			m = http.MethodGet
		}
		req, err := http.NewRequest(m, raw, body)
		if err != nil {
			report(3, "URL using bad/illegal format or missing URL")
		}
		if user != "" {
			name, pass, _ := strings.Cut(user, ":")
			req.SetBasicAuth(name, pass)
		}
		if data != "" {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		for _, h := range headers {
			if k, v, ok := strings.Cut(h, ":"); ok {
				req.Header.Set(strings.TrimSpace(k), strings.TrimSpace(v))
			}
		}
		res, err := client.Do(req)
		if err != nil {
			if strings.Contains(err.Error(), "Timeout") || strings.Contains(err.Error(), "deadline") {
				report(28, "Operation timed out")
			}
			if strings.Contains(err.Error(), "no such host") {
				report(6, "Could not resolve host: %s", req.URL.Hostname())
			}
			report(7, "Failed to connect to %s port %s: Connection refused", req.URL.Hostname(), req.URL.Port())
		}
		if fail && res.StatusCode >= 400 {
			res.Body.Close()
			report(22, "The requested URL returned error: %d", res.StatusCode)
		}
		if head {
			fmt.Fprintf(out, "%s %s\r\n", res.Proto, res.Status)
			_ = res.Header.Write(out)
			fmt.Fprint(out, "\r\n")
		} else {
			_, _ = io.Copy(out, res.Body)
		}
		res.Body.Close()
	}
}
