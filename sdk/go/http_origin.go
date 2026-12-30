package elcapitan

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// Require the canonical form, so that a mistake is reported here and not as a
// rejected endpoint. The value may hold a credential, so the error omits it.
func validateInsecureHTTPOrigin(origin string) error {
	parsed, err := url.Parse(origin)
	if err != nil || canonicalHTTPOrigin(parsed) != origin {
		return errors.New("InsecureHTTPOrigin must be an HTTP origin such as http://engine:8080")
	}
	return nil
}

// canonicalHTTPOrigin returns the plaintext origin of a URL in the form that a
// browser reports, without the default port. It is empty for any other scheme
// and for a host that is neither an IP address nor a DNS name.
func canonicalHTTPOrigin(parsed *url.URL) string {
	host := canonicalHost(parsed.Hostname())
	if parsed.Scheme != "http" || host == "" {
		return ""
	}
	if parsed.Port() == "" {
		return "http://" + host
	}
	port, err := strconv.ParseUint(parsed.Port(), 10, 16)
	if err != nil {
		return ""
	}
	if port == 80 {
		return "http://" + host
	}
	return "http://" + host + ":" + strconv.FormatUint(port, 10)
}

func canonicalHost(host string) string {
	if address, err := netip.ParseAddr(host); err == nil {
		if address.Zone() != "" || address.Is4In6() {
			return ""
		}
		if address.Is6() {
			return "[" + address.String() + "]"
		}
		return address.String()
	}
	name := strings.ToLower(host)
	if !isDNSName(name) {
		return ""
	}
	return name
}

// isDNSName rejects a numeric last label, which resolvers can read as a
// shortened IPv4 address.
func isDNSName(name string) bool {
	if name == "" || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789-_.") != "" {
		return false
	}
	labels := strings.Split(strings.TrimSuffix(name, "."), ".")
	last := labels[len(labels)-1]
	_, err := strconv.ParseUint(last, 0, 64)
	return last != "" && err != nil && strings.Trim(last, "0123456789") != ""
}

func isLoopbackHost(host string) bool {
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}
