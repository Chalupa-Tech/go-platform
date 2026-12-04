package natsconn

import (
	"errors"
	"net/url"
	"strings"
)

// errInvalidURL replaces every error about a server URL. The URL may hold a
// token or a password, and the parser's own text quotes pieces of it, so none
// of that text is kept.
var errInvalidURL = errors.New("invalid server URL (detail withheld: it can hold credentials)")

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

// checkURLs rejects a server list nats.go could not use safely, reading each
// entry as nats.go does.
//
// A password with an unencoded "/", "?" or "#" ends the authority early: the
// URL parses, with the user name as the host and the rest of the password as the
// port, and nats.go would then put both into its lookup and dial errors. The
// "@" left behind gives it away.
func checkURLs(list string) error {
	for _, s := range strings.Split(list, ",") {
		s = strings.TrimSuffix(strings.TrimSpace(s), "/")
		if s == "" {
			continue
		}
		if !strings.Contains(s, "://") {
			s = "nats://" + s
		}
		u, err := url.Parse(s)
		if err != nil || strings.Contains(u.Path+u.RawQuery+u.Fragment, "@") {
			return errInvalidURL
		}
	}
	return nil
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
