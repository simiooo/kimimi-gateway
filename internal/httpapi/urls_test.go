package httpapi

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestResolveAdvertisedAddressesWildcardOrderingAndFiltering(t *testing.T) {
	addrs := []net.Addr{
		&net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)},
		&net.IPNet{IP: net.ParseIP("169.254.10.20"), Mask: net.CIDRMask(16, 32)},
		&net.IPNet{IP: net.ParseIP("198.18.0.1"), Mask: net.CIDRMask(15, 32)},
		&net.IPNet{IP: net.ParseIP("198.19.5.5"), Mask: net.CIDRMask(15, 32)},
		&net.IPNet{IP: net.ParseIP("172.17.0.1"), Mask: net.CIDRMask(16, 32)},
		&net.IPNet{IP: net.ParseIP("10.0.0.8"), Mask: net.CIDRMask(8, 32)},
		&net.IPNet{IP: net.ParseIP("192.168.31.47"), Mask: net.CIDRMask(24, 32)},
		&net.IPNet{IP: net.ParseIP("192.168.31.47"), Mask: net.CIDRMask(24, 32)},
		&net.IPNet{IP: net.ParseIP("fe80::1"), Mask: net.CIDRMask(64, 128)},
	}
	lister := func() ([]net.Addr, error) { return addrs, nil }

	for _, bind := range []string{"0.0.0.0:18800", "[::]:18800", ":18800"} {
		got := resolveAdvertisedAddresses(bind, lister)
		if got.LoopbackURL != "http://127.0.0.1:18800" || got.LocalURL != "http://127.0.0.1:18800" {
			t.Fatalf("%s: loopback/local = %q/%q", bind, got.LoopbackURL, got.LocalURL)
		}
		wantLAN := []string{
			"http://192.168.31.47:18800",
			"http://10.0.0.8:18800",
			"http://172.17.0.1:18800",
		}
		if strings.Join(got.LANURLs, ",") != strings.Join(wantLAN, ",") {
			t.Fatalf("%s: LANURLs = %v, want %v", bind, got.LANURLs, wantLAN)
		}
		if got.PrimaryURL != wantLAN[0] {
			t.Fatalf("%s: primary = %q, want %q", bind, got.PrimaryURL, wantLAN[0])
		}
	}
}

func TestResolveAdvertisedAddressesNoLANFallsBackToLoopback(t *testing.T) {
	empty := func() ([]net.Addr, error) {
		return []net.Addr{&net.IPNet{IP: net.ParseIP("169.254.1.2"), Mask: net.CIDRMask(16, 32)}}, nil
	}
	got := resolveAdvertisedAddresses("0.0.0.0:18800", empty)
	if len(got.LANURLs) != 0 {
		t.Fatalf("expected no LAN URLs, got %v", got.LANURLs)
	}
	if got.PrimaryURL != "http://127.0.0.1:18800" || got.LocalURL != "http://127.0.0.1:18800" {
		t.Fatalf("unexpected fallback: %+v", got)
	}
}

func TestResolveAdvertisedAddressesSpecificAndLoopback(t *testing.T) {
	unused := func() ([]net.Addr, error) {
		t.Fatal("interface lister must not be called for specific binds")
		return nil, nil
	}
	specific := resolveAdvertisedAddresses("192.168.1.5:18800", unused)
	if specific.PrimaryURL != "http://192.168.1.5:18800" || specific.LocalURL != "http://192.168.1.5:18800" {
		t.Fatalf("specific primary/local = %q/%q", specific.PrimaryURL, specific.LocalURL)
	}
	if specific.LoopbackURL != "" {
		t.Fatalf("expected empty loopback for non-loopback bind, got %q", specific.LoopbackURL)
	}
	if len(specific.LANURLs) != 1 || specific.LANURLs[0] != "http://192.168.1.5:18800" {
		t.Fatalf("specific LANURLs = %v", specific.LANURLs)
	}

	loop := resolveAdvertisedAddresses("127.0.0.1:18800", unused)
	if loop.PrimaryURL != "http://127.0.0.1:18800" || loop.LocalURL != "http://127.0.0.1:18800" || len(loop.LANURLs) != 0 {
		t.Fatalf("loopback resolution: %+v", loop)
	}
	v6 := resolveAdvertisedAddresses("[::1]:18800", unused)
	if v6.PrimaryURL != "http://[::1]:18800" {
		t.Fatalf("ipv6 loopback primary = %q", v6.PrimaryURL)
	}
}

func TestAppOnListeningStartupSummary(t *testing.T) {
	fake := fakeUpstreamServer(t)
	cfg := newTestConfig(t, fake.URL)
	cfg.Server.ListenAddr = "127.0.0.1:0"

	gotCh := make(chan StartupSummary, 1)
	app, err := NewApp(context.Background(), cfg, WithOnListening(func(s StartupSummary) {
		gotCh <- s
	}))
	if err != nil {
		t.Fatalf("NewApp: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.ListenAndServe(runCtx) }()

	var summary StartupSummary
	select {
	case summary = <-gotCh:
	case err := <-done:
		t.Fatalf("ListenAndServe exited early: %v", err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("startup summary callback not invoked")
	}
	if !summary.NeedsBootstrap {
		t.Fatal("expected NeedsBootstrap=true for a fresh data dir")
	}
	if !strings.HasPrefix(summary.Version, "") || summary.Version == "" {
		t.Fatal("startup summary missing version")
	}
	raw, err := os.ReadFile(filepath.Join(cfg.Server.DataDir, "bootstrap_token"))
	if err != nil {
		t.Fatalf("read bootstrap token: %v", err)
	}
	if summary.BootstrapCode == "" || summary.BootstrapCode != strings.TrimSpace(string(raw)) {
		t.Fatal("startup summary bootstrap code does not match token file")
	}
	if summary.PrimaryURL != app.BaseURL() || summary.LoopbackURL != app.BaseURL() {
		t.Fatalf("summary urls = %q/%q base=%q", summary.PrimaryURL, summary.LoopbackURL, app.BaseURL())
	}
	if app.PrimaryAdvertisedURL() != app.BaseURL() {
		t.Fatalf("PrimaryAdvertisedURL = %q want %q", app.PrimaryAdvertisedURL(), app.BaseURL())
	}
	if summary.BindAddr != strings.TrimPrefix(app.BaseURL(), "http://") {
		t.Fatalf("BindAddr = %q base = %q", summary.BindAddr, app.BaseURL())
	}
	endpoint, err := os.ReadFile(filepath.Join(cfg.Server.DataDir, gatewayEndpointFilename))
	if err != nil || strings.TrimSpace(string(endpoint)) != app.PrimaryAdvertisedURL() {
		t.Fatalf("gateway_endpoint = %q err=%v", string(endpoint), err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServe: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("ListenAndServe did not stop")
	}
}

func TestResolveAdvertisedAddressesRouteIPPreferredAndCapDisplay(t *testing.T) {
	lister := func() ([]net.Addr, error) {
		return []net.Addr{
			&net.IPNet{IP: net.ParseIP("192.168.0.1"), Mask: net.CIDRMask(24, 32)},
			&net.IPNet{IP: net.ParseIP("192.168.31.47"), Mask: net.CIDRMask(24, 32)},
			&net.IPNet{IP: net.ParseIP("172.17.0.1"), Mask: net.CIDRMask(16, 32)},
		}, nil
	}
	got := resolveAdvertisedAddressesWithRoute("0.0.0.0:18800", lister, func() net.IP {
		return net.ParseIP("192.168.31.47").To4()
	})
	if got.PrimaryURL != "http://192.168.31.47:18800" || got.LANURLs[0] != "http://192.168.31.47:18800" {
		t.Fatalf("route primary = %q LANURLs=%v", got.PrimaryURL, got.LANURLs)
	}
	gotNoRoute := resolveAdvertisedAddressesWithRoute("0.0.0.0:18800", lister, func() net.IP { return nil })
	if len(gotNoRoute.LANURLs) != 3 {
		t.Fatalf("fallback LANURLs = %v", gotNoRoute.LANURLs)
	}
}

func TestIsVirtualInterfaceName(t *testing.T) {
	for _, name := range []string{"docker0", "br-abc123", "cni0", "virbr0", "veth12", "tun0", "utun4", "Meta"} {
		if !isVirtualInterfaceName(name) {
			t.Fatalf("expected %s filtered", name)
		}
	}
	for _, name := range []string{"eth0", "enp3s0", "eno1", "wlan0", "en0"} {
		if isVirtualInterfaceName(name) {
			t.Fatalf("expected physical %s kept", name)
		}
	}
}

func TestResolveAdvertisedAddressesAllInterfacesSortedAndUncapped(t *testing.T) {
	ipnet := func(ip string) net.Addr {
		return &net.IPNet{IP: net.ParseIP(ip), Mask: net.CIDRMask(24, 32)}
	}
	named := func() ([]namedInterfaceAddr, error) {
		return []namedInterfaceAddr{
			{Name: "docker0", Addr: ipnet("172.17.0.1")},
			{Name: "eth0", Addr: ipnet("10.0.0.8")},
			{Name: "br-abc123", Addr: ipnet("172.18.0.1")},
			{Name: "wlan0", Addr: ipnet("192.168.31.47")},
			{Name: "eth1", Addr: ipnet("192.168.0.5")},
			{Name: "virbr0", Addr: ipnet("192.168.122.1")},
			{Name: "lo", Addr: ipnet("127.0.0.1")},
			{Name: "eth2", Addr: ipnet("169.254.1.2")},
			{Name: "meta", Addr: ipnet("198.18.0.1")},
		}, nil
	}
	list := func() ([]net.Addr, error) {
		return []net.Addr{ipnet("10.0.0.8"), ipnet("192.168.31.47"), ipnet("192.168.0.5")}, nil
	}
	got := resolveAdvertisedAddressesWithSources("0.0.0.0:18800", list, named, func() net.IP {
		return net.ParseIP("192.168.31.47").To4()
	})
	if got.PrimaryURL != "http://192.168.31.47:18800" {
		t.Fatalf("primary = %q", got.PrimaryURL)
	}
	if len(got.InterfaceURLs) != 6 {
		t.Fatalf("interface URLs = %+v, want 6 uncapped entries", got.InterfaceURLs)
	}
	if got.InterfaceURLs[0].Name != "wlan0" || got.InterfaceURLs[0].URL != got.PrimaryURL || got.InterfaceURLs[0].IsVirtual {
		t.Fatalf("first interface = %+v, want primary wlan0", got.InterfaceURLs[0])
	}
	seenVirtual := false
	names := map[string]bool{}
	for _, info := range got.InterfaceURLs {
		names[info.Name] = true
		if info.URL == "" || strings.HasPrefix(info.URL, "http://127.") || strings.Contains(info.URL, "169.254") || strings.Contains(info.URL, "198.18") {
			t.Fatalf("unexpected filtered entry: %+v", info)
		}
		if info.IsVirtual {
			seenVirtual = true
		} else if seenVirtual {
			t.Fatalf("physical interface %+v sorted after virtual entries", info)
		}
	}
	for _, want := range []string{"wlan0", "eth0", "eth1", "docker0", "br-abc123", "virbr0"} {
		if !names[want] {
			t.Fatalf("missing interface %q in %+v", want, got.InterfaceURLs)
		}
	}
	if !got.InterfaceURLs[3].IsVirtual || !got.InterfaceURLs[5].IsVirtual {
		t.Fatalf("expected virtual entries after physical ones: %+v", got.InterfaceURLs)
	}
	if len(got.LANURLs) != 3 {
		t.Fatalf("LANURLs = %v, want 3 physical entries preserved", got.LANURLs)
	}
}

func TestResolveAdvertisedAddressesLoopbackOnlyListsAllInterfaces(t *testing.T) {
	unused := func() ([]net.Addr, error) {
		t.Fatal("legacy lister must not be called for loopback binds")
		return nil, nil
	}
	named := func() ([]namedInterfaceAddr, error) {
		return []namedInterfaceAddr{
			{Name: "docker0", Addr: &net.IPNet{IP: net.ParseIP("172.17.0.1"), Mask: net.CIDRMask(16, 32)}},
			{Name: "eth0", Addr: &net.IPNet{IP: net.ParseIP("192.168.31.47"), Mask: net.CIDRMask(24, 32)}},
			{Name: "lo", Addr: &net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)}},
		}, nil
	}
	got := resolveAdvertisedAddressesWithSources("127.0.0.1:18800", unused, named, nil)
	if !got.LoopbackOnly {
		t.Fatal("expected LoopbackOnly=true")
	}
	if got.PrimaryURL != "http://127.0.0.1:18800" {
		t.Fatalf("primary = %q", got.PrimaryURL)
	}
	if len(got.InterfaceURLs) != 2 {
		t.Fatalf("interface URLs = %+v, want 2 non-loopback entries", got.InterfaceURLs)
	}
	if got.InterfaceURLs[0].Name != "eth0" || got.InterfaceURLs[1].Name != "docker0" {
		t.Fatalf("interface order = %+v", got.InterfaceURLs)
	}

	plain := resolveAdvertisedAddresses("0.0.0.0:18800", func() ([]net.Addr, error) { return nil, nil })
	if plain.LoopbackOnly {
		t.Fatal("wildcard bind must not be flagged LoopbackOnly")
	}
}
