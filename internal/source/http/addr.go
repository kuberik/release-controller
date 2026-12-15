package http

import (
	"fmt"
	"net/netip"
	"syscall"
)

func prefixes(cidrs ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(cidrs))
	for i, c := range cidrs {
		out[i] = netip.MustParsePrefix(c)
	}
	return out
}

// refusedByDefault are the ranges a feed may not live in: anyone who can create
// an HTTPReleaseSource could otherwise make the controller read the cloud
// metadata endpoint or an in-cluster service and copy the answer into a
// ReleaseSlice they can read.
var refusedByDefault = prefixes(
	"0.0.0.0/8",          // "this network"
	"10.0.0.0/8",         // RFC 1918
	"100.64.0.0/10",      // CGNAT (also Alibaba Cloud metadata 100.100.100.200)
	"127.0.0.0/8",        // loopback
	"169.254.0.0/16",     // link-local (AWS/GCP/Azure metadata)
	"172.16.0.0/12",      // RFC 1918
	"192.168.0.0/16",     // RFC 1918
	"224.0.0.0/4",        // multicast
	"255.255.255.255/32", // broadcast
	"::/128",             // unspecified
	"::1/128",            // loopback
	"fc00::/7",           // ULA (also AWS IPv6 metadata fd00:ec2::254)
	"fe80::/10",          // link-local
	"ff00::/8",           // multicast
	"64:ff9b::/96",       // NAT64: embeds any IPv4 address
)

// neverAllowed cannot be opened by --http-allowed-cidrs.
var neverAllowed = prefixes(
	"127.0.0.0/8", "::1/128",
	"169.254.0.0/16", "fe80::/10",
	"fd00:ec2::254/128", "100.100.100.200/32",
)

func containsAny(ps []netip.Prefix, a netip.Addr) bool {
	for _, p := range ps {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// addrCheck is checkAddr; tests replace it to reach a loopback test server.
var addrCheck = checkAddr

// checkAddr reports an error if the controller may not connect to a. The
// address is normalised first: an IPv4-mapped IPv6 address (::ffff:10.0.0.1)
// is the IPv4 address, or the rules would be bypassed with it.
func checkAddr(a netip.Addr, allowed []netip.Prefix) error {
	a = a.WithZone("").Unmap()
	if containsAny(neverAllowed, a) {
		return fmt.Errorf("address %s is refused (loopback, link-local or cloud metadata)", a)
	}
	if containsAny(refusedByDefault, a) && !containsAny(allowed, a) {
		return fmt.Errorf("address %s is in a private or reserved range and is refused; the operator can open a range with --http-allowed-cidrs", a)
	}
	return nil
}

// dialControl is net.Dialer.Control. It runs for every connection after DNS
// resolution, so a name that resolves to a private address, a rebinding name
// and every redirect target are checked on the address actually dialled.
func dialControl(allowed []netip.Prefix) func(network, address string, _ syscall.RawConn) error {
	check := addrCheck
	return func(_, address string, _ syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("refusing to dial %q: %w", address, err)
		}
		return check(ap.Addr(), allowed)
	}
}
