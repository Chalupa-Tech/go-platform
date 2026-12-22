package natsconn

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/nats-io/nats.go"
)

// CredentialsDirEnv names the environment variable that holds the directory
// Connect reads its login from: two files, username and password, as a mounted
// Kubernetes Secret gives them.
const CredentialsDirEnv = "NATS_CREDENTIALS_DIR"

// inboxPrefix starts every login's reply prefix. Each login has its own,
// because one that may subscribe to the default _INBOX.> receives every reply
// in the account, pulled stream messages included.
const inboxPrefix = "_INBOX_"

// login is the username and password a connection sends, read again from its
// directory at each attempt to connect, so a new password needs no restart.
type login struct {
	dir      string
	logger   *slog.Logger
	username string // fixed: the reply prefix and the server's limits follow it

	mu       sync.Mutex
	password string
}

// loginFromEnv returns the login CredentialsDirEnv points to, or nil when the
// variable is unset. A variable that is set and does not lead to a login is an
// error, never a connection without one.
func loginFromEnv(logger *slog.Logger) (*login, error) {
	dir, ok := os.LookupEnv(CredentialsDirEnv)
	if !ok {
		return nil, nil
	}
	if dir == "" {
		return nil, fmt.Errorf("%s is set but empty", CredentialsDirEnv)
	}
	username, password, err := readLogin(dir)
	if err != nil {
		return nil, fmt.Errorf("reading the login %s names: %w", CredentialsDirEnv, err)
	}
	return &login{dir: dir, logger: logger, username: username, password: password}, nil
}

// readLogin reads both files. Its errors name a file and never quote one.
// A mounted Secret changes both at once, but not between two reads: the
// username is read again last, so a password never goes with another's name.
func readLogin(dir string) (username, password string, err error) {
	if username, err = readValue(filepath.Join(dir, "username")); err != nil {
		return "", "", err
	}
	if password, err = readValue(filepath.Join(dir, "password")); err != nil {
		return "", "", err
	}
	if again, err := readValue(filepath.Join(dir, "username")); err != nil {
		return "", "", err
	} else if again != username {
		return "", "", errors.New("the username changed while the login was read")
	}
	// The username becomes one word of a subject.
	if strings.ContainsAny(username, ".*> \t\r\n") {
		return "", "", errors.New("the username holds a character that a reply subject cannot (a dot, a wildcard or a space)")
	}
	return username, password, nil
}

func readValue(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	v := strings.TrimRight(string(b), "\r\n")
	if strings.TrimSpace(v) == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return v, nil
}

// userInfo is the nats.UserInfoCB: nats.go calls it for each CONNECT. When the
// files cannot be read, or name another user, it sends the last login read, so
// a bad write to the Secret does not take down a login that still works.
func (l *login) userInfo() (string, string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	username, password, err := readLogin(l.dir)
	switch {
	case err != nil:
		l.logger.Warn("nats login could not be read again, sending the last one", "error", err)
	case username != l.username:
		// Neither name is logged: a Secret with its keys swapped would put the
		// password here.
		l.logger.Error("nats username changed, sending the last login until this process restarts")
	default:
		l.password = password
	}
	return l.username, l.password
}

// hideIn takes the login's own reply prefix out of text for the log: it carries
// the username, which with a Secret's keys swapped is the password. l may be nil.
func (l *login) hideIn(text string) string {
	if l == nil {
		return text
	}
	return strings.ReplaceAll(text, inboxPrefix+l.username, inboxPrefix+"<login>")
}

// hide is hideIn for an error, which may be nil.
func (l *login) hide(err error) error {
	if l == nil || err == nil {
		return err
	}
	if text := l.hideIn(err.Error()); text != err.Error() {
		return errors.New(text)
	}
	return err
}

// apply is a nats.Option. Connect applies it after the caller's options, so it
// sees every other login: nats.go would send one from the URL and leave this
// one out without a word.
func (l *login) apply(o *nats.Options) error {
	if hasLogin(o) {
		return fmt.Errorf("%s is set and the URL or an option gives a login too; use one", CredentialsDirEnv)
	}
	if o.InboxPrefix != "" {
		return fmt.Errorf("%s is set and an option sets a reply prefix; the login's own is used", CredentialsDirEnv)
	}
	o.UserInfo = l.userInfo
	o.InboxPrefix = inboxPrefix + l.username
	return nil
}

// hasLogin reports whether o sends any login. checkURLs has passed, so every
// server parses.
func hasLogin(o *nats.Options) bool {
	if o.User != "" || o.Password != "" || o.UserInfo != nil ||
		o.Token != "" || o.TokenHandler != nil || o.Nkey != "" || o.UserJWT != nil {
		return true
	}
	for _, s := range serverList(o) {
		if !strings.Contains(s, "://") {
			s = "nats://" + s
		}
		if u, err := url.Parse(s); err == nil && u.User != nil {
			return true
		}
	}
	return false
}
