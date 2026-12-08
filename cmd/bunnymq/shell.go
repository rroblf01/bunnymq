package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// The BunnyMQ image is built FROM scratch, so it has no shell. Docker still
// runs string-form healthchecks (CMD-SHELL), `docker exec ... sh -c` and
// Dockerfile RUN lines through /bin/sh, so this is a small POSIX-like shell:
// words with single and double quotes and backslashes, $VAR, ${VAR} and
// ${VAR:-default}, $?, VAR=value assignments, the &&, || and ; operators,
// redirections (<, >, >>, 2>, 2>&1, &>) and the builtins exit, true, false,
// :, echo, cd, export, set, unset, exec and test/[. It runs the image's
// tools and any program found on PATH. Pipes, subshells and command
// substitution are not supported and are reported as errors.

type segKind int

const (
	segPlain segKind = iota
	segSingle
	segDouble
)

type segment struct {
	kind segKind
	text string
}

type word []segment

type token struct {
	op   string // "", "&&", "||", ";", "|", "<", ">", ">>", "2>", "2>&1", "&>", "2>>"
	word word
}

func lexShell(src string) ([]token, error) {
	var toks []token
	var cur word
	var buf strings.Builder
	inWord := false
	flushSeg := func(kind segKind) {
		if buf.Len() > 0 || kind != segPlain {
			cur = append(cur, segment{kind: kind, text: buf.String()})
		}
		buf.Reset()
	}
	endWord := func() {
		flushSeg(segPlain)
		if inWord {
			toks = append(toks, token{word: cur})
		}
		cur, inWord = nil, false
	}
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch {
		case c == '#' && !inWord:
			for i < len(src) && src[i] != '\n' {
				i++
			}
			i--
		case c == '\\':
			if i+1 < len(src) {
				i++
				switch src[i] {
				case '\n':
				case '$':
					buf.WriteString("\x00") // literal dollar, not expanded
					inWord = true
				default:
					buf.WriteByte(src[i])
					inWord = true
				}
			}
		case c == '\'':
			flushSeg(segPlain)
			j := strings.IndexByte(src[i+1:], '\'')
			if j < 0 {
				return nil, errors.New("unterminated single quote")
			}
			cur = append(cur, segment{kind: segSingle, text: src[i+1 : i+1+j]})
			inWord = true
			i += j + 1
		case c == '"':
			flushSeg(segPlain)
			i++
			for ; i < len(src) && src[i] != '"'; i++ {
				if src[i] == '\\' && i+1 < len(src) && strings.IndexByte("\"\\$`\n", src[i+1]) >= 0 {
					i++
					if src[i] == '$' {
						// Keep an escaped dollar literal through expansion.
						buf.WriteString("\x00")
						continue
					}
					if src[i] == '\n' {
						continue
					}
				}
				buf.WriteByte(src[i])
			}
			if i >= len(src) {
				return nil, errors.New("unterminated double quote")
			}
			cur = append(cur, segment{kind: segDouble, text: buf.String()})
			buf.Reset()
			inWord = true
		case c == ' ' || c == '\t':
			endWord()
		case c == '\n' || c == ';':
			endWord()
			toks = append(toks, token{op: ";"})
		case c == '&' || c == '|':
			endWord()
			if i+1 < len(src) && src[i+1] == c {
				toks = append(toks, token{op: string([]byte{c, c})})
				i++
			} else if c == '&' && i+1 < len(src) && src[i+1] == '>' {
				toks = append(toks, token{op: "&>"})
				i++
			} else if c == '|' {
				toks = append(toks, token{op: "|"})
			} else {
				return nil, errors.New("background jobs (&) are not supported")
			}
		case c == '>' || c == '<':
			// "2>" and "2>&1" when the current word is exactly "2".
			if c == '>' && inWord && len(cur) == 0 && buf.String() == "2" {
				buf.Reset()
				cur, inWord = nil, false
				switch {
				case strings.HasPrefix(src[i:], ">&1"):
					toks = append(toks, token{op: "2>&1"})
					i += 2
				case strings.HasPrefix(src[i:], ">>"):
					toks = append(toks, token{op: "2>>"})
					i++
				default:
					toks = append(toks, token{op: "2>"})
				}
				continue
			}
			endWord()
			switch {
			case c == '>' && strings.HasPrefix(src[i:], ">>"):
				toks = append(toks, token{op: ">>"})
				i++
			case c == '>' && strings.HasPrefix(src[i:], ">&2"):
				toks = append(toks, token{op: ">&2"})
				i += 2
			default:
				toks = append(toks, token{op: string(c)})
			}
		case c == '(' || c == ')' || c == '`':
			return nil, errors.New("subshells and command substitution are not supported")
		case c == '$' && i+1 < len(src) && src[i+1] == '(':
			return nil, errors.New("command substitution is not supported")
		default:
			buf.WriteByte(c)
			inWord = true
		}
	}
	endWord()
	return toks, nil
}

type shell struct {
	vars    map[string]string
	status  int
	exiting bool
	args    []string // $0, $1, ...
	stdin   io.Reader
	stdout  io.Writer
	stderr  io.Writer
}

func newShell(args []string) *shell {
	return &shell{vars: map[string]string{}, args: args, stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr}
}

func (sh *shell) lookup(name string) string {
	switch name {
	case "?":
		return strconv.Itoa(sh.status)
	case "$":
		return strconv.Itoa(os.Getpid())
	case "#":
		return strconv.Itoa(max(len(sh.args)-1, 0))
	}
	if n, err := strconv.Atoi(name); err == nil {
		if n < len(sh.args) {
			return sh.args[n]
		}
		return ""
	}
	if v, ok := sh.vars[name]; ok {
		return v
	}
	return os.Getenv(name)
}

func isNameByte(c byte, first bool) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (!first && c >= '0' && c <= '9')
}

// expandVars expands $NAME, ${NAME} and ${NAME:-default} in s.
func (sh *shell) expandVars(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '$' || i+1 >= len(s) {
			b.WriteByte(s[i])
			continue
		}
		rest := s[i+1:]
		switch {
		case rest[0] == '{':
			end := strings.IndexByte(rest, '}')
			if end < 0 {
				b.WriteByte('$')
				continue
			}
			expr := rest[1:end]
			name, def, hasDef := strings.Cut(expr, ":-")
			v := sh.lookup(name)
			if hasDef && v == "" {
				v = sh.expandVars(def)
			}
			b.WriteString(v)
			i += end + 1
		case strings.IndexByte("?$#0123456789", rest[0]) >= 0:
			b.WriteString(sh.lookup(rest[:1]))
			i++
		case isNameByte(rest[0], true):
			j := 1
			for j < len(rest) && isNameByte(rest[j], false) {
				j++
			}
			b.WriteString(sh.lookup(rest[:j]))
			i += j
		default:
			b.WriteByte('$')
		}
	}
	return b.String()
}

// expand turns a word into fields. Unquoted expansions are split on
// whitespace; a word that expands to nothing unquoted produces no field.
func (sh *shell) expand(w word) []string {
	var fields []string
	var cur strings.Builder
	have := false
	for _, seg := range w {
		switch seg.kind {
		case segSingle:
			cur.WriteString(seg.text)
			have = true
		case segDouble:
			cur.WriteString(strings.ReplaceAll(sh.expandVars(seg.text), "\x00", "$"))
			have = true
		default:
			v := strings.ReplaceAll(sh.expandVars(seg.text), "\x00", "$")
			if !strings.Contains(seg.text, "$") {
				cur.WriteString(v)
				have = have || v != ""
				continue
			}
			parts := strings.Fields(v)
			for i, p := range parts {
				if i > 0 {
					fields = append(fields, cur.String())
					cur.Reset()
				}
				cur.WriteString(p)
				have = true
			}
		}
	}
	if have {
		fields = append(fields, cur.String())
	}
	return fields
}

// run executes a script and returns its exit status.
func (sh *shell) run(src string) int {
	toks, err := lexShell(src)
	if err != nil {
		fmt.Fprintln(sh.stderr, "sh:", err)
		return 2
	}
	var cmd []token
	skip := false // set when && / || short-circuits the next command
	for i := 0; i <= len(toks); i++ {
		if i < len(toks) && (toks[i].op == "" || isRedirect(toks[i].op)) {
			cmd = append(cmd, toks[i])
			continue
		}
		op := ";"
		if i < len(toks) {
			op = toks[i].op
		}
		if op == "|" {
			fmt.Fprintln(sh.stderr, "sh: pipes are not supported")
			return 2
		}
		if len(cmd) > 0 && !skip {
			sh.status = sh.exec(cmd)
		}
		cmd = nil
		switch op {
		case "&&":
			skip = sh.status != 0
		case "||":
			skip = sh.status == 0
		default:
			skip = false
		}
		if sh.exiting {
			break
		}
	}
	return sh.status
}

func isRedirect(op string) bool {
	switch op {
	case "<", ">", ">>", "2>", "2>>", "2>&1", "&>", ">&2":
		return true
	}
	return false
}

// exitNow stops the script after the current command, for the exit builtin.
func (sh *shell) exitNow(code int) int {
	sh.exiting = true
	return code
}

func (sh *shell) exec(toks []token) int {
	var argv []string
	env := map[string]string{}
	stdin, stdout, stderr := sh.stdin, sh.stdout, sh.stderr
	var files []*os.File
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	open := func(name string, flag int) (*os.File, error) {
		f, err := os.OpenFile(name, flag, 0o644)
		if err == nil {
			files = append(files, f)
		}
		return f, err
	}
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		if t.op == "" {
			fields := sh.expand(t.word)
			// Leading NAME=value words are assignments.
			if len(argv) == 0 && len(t.word) > 0 && t.word[0].kind == segPlain {
				if name, value, ok := strings.Cut(t.word[0].text, "="); ok && name != "" && validName(name) {
					rest := word{{kind: segPlain, text: value}}
					rest = append(rest, t.word[1:]...)
					env[name] = strings.Join(sh.expand(rest), " ")
					continue
				}
			}
			argv = append(argv, fields...)
			continue
		}
		switch t.op {
		case "2>&1":
			stderr = stdout
			continue
		case ">&2":
			stdout = stderr
			continue
		}
		if i+1 >= len(toks) || toks[i+1].op != "" {
			fmt.Fprintf(sh.stderr, "sh: syntax error near %s\n", t.op)
			return 2
		}
		i++
		target := strings.Join(sh.expand(toks[i].word), " ")
		var f *os.File
		var err error
		switch t.op {
		case "<":
			f, err = open(target, os.O_RDONLY)
			stdin = f
		case ">", "&>":
			f, err = open(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
			stdout = f
			if t.op == "&>" {
				stderr = f
			}
		case ">>":
			f, err = open(target, os.O_WRONLY|os.O_CREATE|os.O_APPEND)
			stdout = f
		case "2>":
			f, err = open(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
			stderr = f
		case "2>>":
			f, err = open(target, os.O_WRONLY|os.O_CREATE|os.O_APPEND)
			stderr = f
		}
		if err != nil {
			fmt.Fprintf(sh.stderr, "sh: %v\n", err)
			return 1
		}
	}
	if len(argv) == 0 {
		for k, v := range env {
			sh.vars[k] = v
		}
		return 0
	}
	if code, ok := sh.builtin(argv, stdout, stderr); ok {
		return code
	}
	return sh.spawn(argv, env, stdin, stdout, stderr, false)
}

func validName(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isNameByte(s[i], i == 0) {
			return false
		}
	}
	return true
}

func (sh *shell) builtin(argv []string, stdout, stderr io.Writer) (int, bool) {
	switch argv[0] {
	case "exit":
		code := sh.status
		if len(argv) > 1 {
			code, _ = strconv.Atoi(argv[1])
		}
		return sh.exitNow(code), true
	case "true", ":":
		return 0, true
	case "false":
		return 1, true
	case "echo":
		args := argv[1:]
		newline := true
		if len(args) > 0 && args[0] == "-n" {
			newline, args = false, args[1:]
		}
		fmt.Fprint(stdout, strings.Join(args, " "))
		if newline {
			fmt.Fprintln(stdout)
		}
		return 0, true
	case "cd":
		dir := os.Getenv("HOME")
		if len(argv) > 1 {
			dir = argv[1]
		}
		if err := os.Chdir(dir); err != nil {
			fmt.Fprintf(stderr, "sh: cd: %v\n", err)
			return 1, true
		}
		return 0, true
	case "export":
		for _, a := range argv[1:] {
			name, value, ok := strings.Cut(a, "=")
			if !ok {
				value = sh.lookup(name)
			}
			_ = os.Setenv(name, value)
			delete(sh.vars, name)
		}
		return 0, true
	case "unset":
		for _, a := range argv[1:] {
			delete(sh.vars, a)
			_ = os.Unsetenv(a)
		}
		return 0, true
	case "set":
		return 0, true // options such as -e, -u and -x are accepted and ignored
	case "exec":
		if len(argv) == 1 {
			return 0, true
		}
		return sh.spawn(argv[1:], nil, sh.stdin, stdout, stderr, true), true
	case "test", "[":
		args := argv[1:]
		if argv[0] == "[" {
			if len(args) == 0 || args[len(args)-1] != "]" {
				fmt.Fprintln(stderr, "sh: [: missing ]")
				return 2, true
			}
			args = args[:len(args)-1]
		}
		if evalTest(args) {
			return 0, true
		}
		return 1, true
	}
	return 0, false
}

func evalTest(args []string) bool {
	if len(args) > 0 && args[0] == "!" {
		return !evalTest(args[1:])
	}
	switch len(args) {
	case 0:
		return false
	case 1:
		return args[0] != ""
	case 2:
		st, err := os.Stat(args[1])
		switch args[0] {
		case "-z":
			return args[1] == ""
		case "-n":
			return args[1] != ""
		case "-e":
			return err == nil
		case "-f":
			return err == nil && st.Mode().IsRegular()
		case "-d":
			return err == nil && st.IsDir()
		case "-s":
			return err == nil && st.Size() > 0
		case "-S":
			return err == nil && st.Mode()&os.ModeSocket != 0
		}
	case 3:
		a, b := args[0], args[2]
		ai, aerr := strconv.Atoi(a)
		bi, berr := strconv.Atoi(b)
		nums := aerr == nil && berr == nil
		switch args[1] {
		case "=", "==":
			return a == b
		case "!=":
			return a != b
		case "-eq":
			return nums && ai == bi
		case "-ne":
			return nums && ai != bi
		case "-lt":
			return nums && ai < bi
		case "-le":
			return nums && ai <= bi
		case "-gt":
			return nums && ai > bi
		case "-ge":
			return nums && ai >= bi
		}
	}
	return false
}

// spawn runs a program: one of the image's tools (run from this same
// binary), or an executable found on PATH. With replace, the shell process
// is replaced, like exec.
func (sh *shell) spawn(argv []string, env map[string]string, stdin io.Reader, stdout, stderr io.Writer, replace bool) int {
	path, args := argv[0], argv
	if !strings.Contains(path, "/") {
		if _, ok := applets[path]; ok {
			self, err := os.Executable()
			if err != nil {
				self = "/proc/self/exe"
			}
			path = self
		} else if p, err := exec.LookPath(path); err == nil {
			path = p
		} else {
			fmt.Fprintf(sh.stderr, "sh: %s: not found\n", argv[0])
			return 127
		}
	}
	environ := os.Environ()
	for k, v := range env {
		environ = append(environ, k+"="+v)
	}
	if replace {
		if err := syscall.Exec(path, args, environ); err != nil {
			fmt.Fprintf(sh.stderr, "sh: exec %s: %v\n", argv[0], err)
			return 126
		}
	}
	c := &exec.Cmd{Path: path, Args: args, Env: environ, Stdin: stdin, Stdout: stdout, Stderr: stderr}
	if err := c.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				return 128 + int(ws.Signal())
			}
			return ee.ExitCode()
		}
		fmt.Fprintf(sh.stderr, "sh: %s: %v\n", argv[0], err)
		return 126
	}
	return 0
}

// runShell implements `sh -c 'script' [name [args...]]`, `sh script [args]`
// and `sh` reading the script from standard input.
func runShell(argv []string) {
	var script string
	args := []string{"sh"}
	i := 0
	for ; i < len(argv); i++ {
		a := argv[i]
		if a == "-c" {
			if i+1 >= len(argv) {
				fmt.Fprintln(os.Stderr, "sh: -c requires an argument")
				os.Exit(2)
			}
			script = argv[i+1]
			args = argv[i+2:]
			if len(args) == 0 {
				args = []string{"sh"}
			}
			os.Exit(newShell(args).run(script))
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			continue // -e, -x, ... accepted and ignored
		}
		break
	}
	if i < len(argv) && argv[i] != "-" {
		data, err := os.ReadFile(argv[i])
		if err != nil {
			fmt.Fprintf(os.Stderr, "sh: %v\n", err)
			os.Exit(127)
		}
		args = append([]string{filepath.Base(argv[i])}, argv[i+1:]...)
		os.Exit(newShell(args).run(string(data)))
	}
	var b strings.Builder
	r := bufio.NewReader(os.Stdin)
	_, _ = io.Copy(&b, r)
	os.Exit(newShell(args).run(b.String()))
}
