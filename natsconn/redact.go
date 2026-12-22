package natsconn

import (
	"errors"
	"net/url"
	"strings"

	"github.com/nats-io/nats.go"
)

// errInvalidURL replaces every error about a server URL. The URL may hold a
// token or a password, and the parser's own text quotes pieces of it, so none
// of that text is kept.
var errInvalidURL = errors.New("invalid server URL (detail withheld: it can hold credentials); percent-encode special characters, including @ in a path, and give each server in a list its scheme")

// serverAddress reduces a server URL to scheme://host[:port], the only part
// that is safe to log. ConnectedUrlRedacted is not enough: it masks a password
// but keeps a username on its own, which nats.go sends as a token.
func serverAddress(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "<invalid-url>"
	}
	return u.Scheme + "://" + u.Host
}

// serverList is every server o names, in the order nats.go tries them.
func serverList(o *nats.Options) []string {
	if o.Url == "" {
		return o.Servers
	}
	return append([]string{o.Url}, o.Servers...)
}

// checkURLs is a nats.Option that rejects a server list nats.go could not use
// without exposing a credential. Connect applies it after the caller's
// options, so it sees the list they leave.
func checkURLs(o *nats.Options) error {
	userBefore := true
	for i, s := range serverList(o) {
		hasScheme := strings.Contains(s, "://")
		if !hasScheme {
			s = "nats://" + s
		}
		u, err := url.Parse(s)
		if err != nil || misplacedAt(u) {
			return errInvalidURL
		}
		// nats.go splits a list at every comma, so a comma in a password or
		// token leaves its first half as a server of its own, followed by the
		// rest with the "@" and no scheme.
		if i > 0 && !hasScheme && u.User != nil && !userBefore {
			return errInvalidURL
		}
		userBefore = u.User != nil
	}
	return nil
}

// misplacedAt reports an "@" that should have ended the userinfo but is further
// on. A password with an unencoded "/", "?" or "#" ends the authority early:
// the URL parses, with the user name as the host and the rest of the password
// as the port, and nats.go would put both into its lookup and dial errors.
// A websocket URL has a real path, so one with its userinfo in place is left
// alone; without userinfo, write an "@" in its path or query as %40.
func misplacedAt(u *url.URL) bool {
	if u.User != nil && (u.Scheme == "ws" || u.Scheme == "wss") {
		return false
	}
	return strings.Contains(u.EscapedPath()+u.RawQuery+u.EscapedFragment(), "@")
}

// safeConnectError returns err, or errInvalidURL in its place when it is a URL
// parse error. The original is not wrapped, so no caller can reach its text.
func safeConnectError(err error) error {
	var parseErr *url.Error
	if errors.As(err, &parseErr) {
		return errInvalidURL
	}
	return err
}
