package httpapi

import (
	"bytes"
	"net"
	"sort"
	"strings"
	"time"
)

// interfaceAddrLister returns the host's interface addresses. It is injectable
// so URL resolution can be tested deterministically.
type interfaceAddrLister func() ([]net.Addr, error)

type namedInterfaceAddr struct {
	Name string
	Addr net.Addr
}

type namedInterfaceAddrLister func() ([]namedInterfaceAddr, error)

// InterfaceURLInfo describes one non-loopback IPv4 interface address that may
// be reachable on the local network.
type InterfaceURLInfo struct {
	Name      string
	URL       string
	IsVirtual bool
}

// AdvertisedAddresses describes the URLs reachable for a bound listen address.
type AdvertisedAddresses struct {
	// BindAddr is the actual bound socket address.
	BindAddr string
	// LocalURL is the best URL for same-host requests (loopback when bound to
	// a wildcard address).
	LocalURL string
	// LoopbackURL is the loopback URL when the listener accepts loopback
	// connections; empty when bound exclusively to a non-loopback IP.
	LoopbackURL string
	// LANURLs are reachable non-loopback IPv4 URLs (only for wildcard binds).
	LANURLs []string
	// PrimaryURL is the URL advertised to phones (first LAN URL, otherwise
	// LocalURL).
	PrimaryURL string
	// InterfaceURLs lists every non-loopback IPv4 interface URL (including
	// virtual interfaces such as docker0/br-*) with its interface name, sorted
	// with physical interfaces first and PrimaryURL leading its group.
	InterfaceURLs []InterfaceURLInfo
	// LoopbackOnly reports that the listener is bound exclusively to a
	// loopback address, so phones on the LAN cannot reach it.
	LoopbackOnly bool
}

// ResolveAdvertisedAddresses resolves reachable URLs for a listen address such
// as "0.0.0.0:18800", "[::]:18800", "127.0.0.1:18800" or "192.168.1.5:18800".
// Ties into the CLI `pair` command and the startup card.
func ResolveAdvertisedAddresses(bindAddr string) AdvertisedAddresses {
	return resolveAdvertisedAddressesWithSources(bindAddr, defaultInterfaceAddrs, defaultAllInterfaceAddrs, defaultPrimaryRouteIP)
}

func resolveAdvertisedAddresses(bindAddr string, list interfaceAddrLister) AdvertisedAddresses {
	return resolveAdvertisedAddressesWithRoute(bindAddr, list, nil)
}

func resolveAdvertisedAddressesWithRoute(bindAddr string, list interfaceAddrLister, routeIP func() net.IP) AdvertisedAddresses {
	return resolveAdvertisedAddressesWithSources(bindAddr, list, nil, routeIP)
}

func resolveAdvertisedAddressesWithSources(bindAddr string, list interfaceAddrLister, named namedInterfaceAddrLister, routeIP func() net.IP) AdvertisedAddresses {
	out := AdvertisedAddresses{BindAddr: bindAddr}
	host, port, err := net.SplitHostPort(strings.TrimSpace(bindAddr))
	if err != nil {
		out.LocalURL = "http://" + strings.TrimSpace(bindAddr)
		out.PrimaryURL = out.LocalURL
		return out
	}
	loopbackURL := "http://" + net.JoinHostPort("127.0.0.1", port)
	out.LoopbackURL = loopbackURL

	if isWildcardHost(host) {
		out.LocalURL = loopbackURL
		if list != nil {
			addrs, lerr := list()
			if lerr == nil {
				out.LANURLs = lanURLsFromAddrs(port, addrs)
			}
		}
		if routeIP != nil {
			if rip := routeIP().To4(); rip != nil && isLANIP(rip) {
				primary := "http://" + net.JoinHostPort(rip.String(), port)
				rest := make([]string, 0, len(out.LANURLs))
				for _, u := range out.LANURLs {
					if u != primary {
						rest = append(rest, u)
					}
				}
				out.LANURLs = append([]string{primary}, rest...)
			}
		}
		out.PrimaryURL = loopbackURL
		if len(out.LANURLs) > 0 {
			out.PrimaryURL = out.LANURLs[0]
		}
		if named != nil {
			if namedAddrs, nerr := named(); nerr == nil {
				out.InterfaceURLs = interfaceURLsFromNamed(port, namedAddrs)
			}
		} else {
			for _, u := range out.LANURLs {
				out.InterfaceURLs = append(out.InterfaceURLs, InterfaceURLInfo{URL: u})
			}
		}
		orderInterfaceURLs(out.InterfaceURLs, out.PrimaryURL)
		return out
	}

	ip := net.ParseIP(host)
	if strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback()) {
		out.LoopbackOnly = true
		if strings.EqualFold(host, "localhost") {
			out.LoopbackURL = loopbackURL
		} else {
			out.LoopbackURL = "http://" + net.JoinHostPort(host, port)
		}
		out.LocalURL = out.LoopbackURL
		out.PrimaryURL = out.LoopbackURL
		if named != nil {
			if namedAddrs, nerr := named(); nerr == nil {
				out.InterfaceURLs = interfaceURLsFromNamed(port, namedAddrs)
				orderInterfaceURLs(out.InterfaceURLs, "")
			}
		}
		return out
	}

	boundURL := "http://" + net.JoinHostPort(host, port)
	out.LocalURL = boundURL
	out.PrimaryURL = boundURL
	out.LoopbackURL = ""
	if ip != nil && ip.To4() != nil && isLANIP(ip.To4()) {
		out.LANURLs = []string{boundURL}
	}
	return out
}

func isWildcardHost(host string) bool {
	if host == "" || host == "0.0.0.0" || host == "::" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

func defaultInterfaceAddrs() ([]net.Addr, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var out []net.Addr
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if isVirtualInterfaceName(iface.Name) {
			continue
		}
		addrs, aerr := iface.Addrs()
		if aerr != nil {
			continue
		}
		out = append(out, addrs...)
	}
	return out, nil
}

// defaultAllInterfaceAddrs lists every non-loopback address of every up
// interface, including virtual bridges (docker0, virbr0, ...). The startup card
// shows all of them so the user can tell physical and virtual NICs apart.
func defaultAllInterfaceAddrs() ([]namedInterfaceAddr, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var out []namedInterfaceAddr
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, aerr := iface.Addrs()
		if aerr != nil {
			continue
		}
		for _, addr := range addrs {
			out = append(out, namedInterfaceAddr{Name: iface.Name, Addr: addr})
		}
	}
	return out, nil
}

func interfaceURLsFromNamed(port string, addrs []namedInterfaceAddr) []InterfaceURLInfo {
	seen := make(map[string]int)
	out := make([]InterfaceURLInfo, 0, len(addrs))
	for _, na := range addrs {
		ip := extractIPv4(na.Addr)
		if ip == nil || !isLANIP(ip) {
			continue
		}
		key := ip.String()
		virtual := isVirtualInterfaceName(na.Name)
		u := "http://" + net.JoinHostPort(key, port)
		if idx, dup := seen[key]; dup {
			if out[idx].IsVirtual && !virtual {
				out[idx] = InterfaceURLInfo{Name: na.Name, URL: u, IsVirtual: false}
			}
			continue
		}
		seen[key] = len(out)
		out = append(out, InterfaceURLInfo{Name: na.Name, URL: u, IsVirtual: virtual})
	}
	return out
}

// orderInterfaceURLs puts physical interfaces before virtual ones and moves the
// primary (route-chosen) address to the front of its group. It never truncates.
func orderInterfaceURLs(list []InterfaceURLInfo, primaryURL string) {
	sort.SliceStable(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if a.IsVirtual != b.IsVirtual {
			return !a.IsVirtual
		}
		if primaryURL != "" {
			aPrimary := a.URL == primaryURL
			bPrimary := b.URL == primaryURL
			if aPrimary != bPrimary {
				return aPrimary
			}
		}
		return false
	})
}

func isVirtualInterfaceName(name string) bool {
	n := strings.ToLower(name)
	for _, prefix := range []string{
		"docker", "br-", "cni", "virbr", "veth", "tap", "tun", "utun",
		"wg", "tailscale", "ts", "meta", "mihomo", "clash", "singbox", "sing-box", "zt",
	} {
		if strings.HasPrefix(n, prefix) {
			return true
		}
	}
	return false
}

// defaultPrimaryRouteIP asks the OS routing table which local IPv4 address is
// used for outbound traffic. UDP Dial performs no network I/O, so this works
// offline and never sends packets.
func defaultPrimaryRouteIP() net.IP {
	conn, err := net.DialTimeout("udp", "223.5.5.5:80", 300*time.Millisecond)
	if err != nil {
		return nil
	}
	defer conn.Close()
	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok || addr.IP == nil {
		return nil
	}
	return addr.IP.To4()
}

func lanURLsFromAddrs(port string, addrs []net.Addr) []string {
	seen := make(map[string]struct{})
	var ips []net.IP
	for _, addr := range addrs {
		ip := extractIPv4(addr)
		if ip == nil || !isLANIP(ip) {
			continue
		}
		key := ip.String()
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		ips = append(ips, ip)
	}
	sort.Slice(ips, func(i, j int) bool {
		a, b := ips[i].To4(), ips[j].To4()
		aHome := isPrivate192(a)
		bHome := isPrivate192(b)
		if aHome != bHome {
			return aHome
		}
		return bytes.Compare(a, b) < 0
	})
	urls := make([]string, 0, len(ips))
	for _, ip := range ips {
		urls = append(urls, "http://"+net.JoinHostPort(ip.String(), port))
	}
	return urls
}

func extractIPv4(addr net.Addr) net.IP {
	var ip net.IP
	switch v := addr.(type) {
	case *net.IPNet:
		ip = v.IP
	case *net.IPAddr:
		ip = v.IP
	default:
		if addr == nil {
			return nil
		}
		host := addr.String()
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if i := strings.IndexByte(host, '/'); i >= 0 {
			host = host[:i]
		}
		ip = net.ParseIP(host)
	}
	if ip == nil {
		return nil
	}
	return ip.To4()
}

func isLANIP(ip4 net.IP) bool {
	if len(ip4) != net.IPv4len {
		return false
	}
	if ip4.IsLoopback() || ip4.IsLinkLocalUnicast() || ip4.IsUnspecified() || ip4.IsMulticast() {
		return false
	}
	// Exclude fake-ip ranges used by transparent proxies (198.18.0.0/15).
	if ip4[0] == 198 && (ip4[1] == 18 || ip4[1] == 19) {
		return false
	}
	return true
}

func isPrivate192(ip4 net.IP) bool {
	return len(ip4) == net.IPv4len && ip4[0] == 192 && ip4[1] == 168
}
