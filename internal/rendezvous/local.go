package rendezvous

import (
	"net"
	"net/netip"
)

const maxLocalAddrs = 6

// localAddrs lists the private addresses where this socket can be reached from
// the same LAN. Interface errors only mean that there is nothing to offer.
func localAddrs(conn net.PacketConn) []string {
	local, ok := addrPort(conn.LocalAddr())
	if !ok {
		return nil
	}
	ips := []netip.Addr{local.Addr()}
	if local.Addr().IsUnspecified() {
		ips = nil
		interfaces, err := net.InterfaceAddrs()
		if err != nil {
			return nil
		}
		for _, addr := range interfaces {
			if prefix, err := netip.ParsePrefix(addr.String()); err == nil {
				ips = append(ips, prefix.Addr())
			}
		}
	}
	var result []string
	for _, ip := range ips {
		if ip.IsPrivate() && len(result) < maxLocalAddrs {
			result = append(result, netip.AddrPortFrom(ip, local.Port()).String())
		}
	}
	return result
}

// parseLocalAddrs keeps only private addresses, so that nobody can make a peer
// send probes to a third party on the internet.
func parseLocalAddrs(addrs []string) []netip.AddrPort {
	var result []netip.AddrPort
	for _, s := range addrs {
		addr, err := netip.ParseAddrPort(s)
		if err != nil || addr.Port() == 0 || len(result) == maxLocalAddrs {
			continue
		}
		if addr = unmap(addr); addr.Addr().IsPrivate() {
			result = append(result, addr)
		}
	}
	return result
}
