package rendezvous

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"time"

	"p2p-drop/internal/rudp"
)

const (
	punchInterval = 150 * time.Millisecond
	punchTimeout  = 10 * time.Second
	maxPunchAddrs = 8 // Bounds how many addresses one room code can make us probe.
)

// ErrNoDirectPath means that no probe got through in both directions.
var ErrNoDirectPath = errors.New("no direct path to the peer")

// PeerConn shares one UDP socket between signaling and RUDP. ReadFrom returns
// only RUDP packets from addresses that proved they know the room code, and
// answers PUNCH itself, because the peer may still be punching when this side
// has already finished. One goroutine must own reads.
type PeerConn struct {
	net.PacketConn
	roomCode string
	session  string // Marks our own signaling packets.
	verified map[netip.AddrPort]bool
}

// Punch opens a direct path to the peer through NAT. Both clients call it at
// about the same time, using the sockets they used for room signaling.
//
// Every punchInterval it sends PUNCH to each known address. The first one opens
// our NAT for the peer. PUNCH_ACK proves that packets pass in both directions,
// and Punch returns its source. A PUNCH from an unknown address adds that
// address: a NAT may give the peer a port the server has not seen.
//
// Candidates may include a private address that this machine has too, such as
// a container bridge, so packets that come back to their sender are ignored.
func Punch(conn net.PacketConn, candidates []netip.AddrPort, roomCode string) (*PeerConn, netip.AddrPort, error) {
	pc := newPeerConn(conn, roomCode)
	targets := slices.Clone(candidates[:min(len(candidates), maxPunchAddrs)])
	buf := make([]byte, maxMessageSize+1)
	defer conn.SetReadDeadline(time.Time{})

	var sendErr error
	for end := time.Now().Add(punchTimeout); time.Now().Before(end); {
		for _, target := range targets {
			// A candidate may be unreachable while others still work.
			if err := pc.send(punch, target); err != nil {
				sendErr = err
			}
		}
		if err := conn.SetReadDeadline(time.Now().Add(punchInterval)); err != nil {
			return nil, netip.AddrPort{}, fmt.Errorf("set punch deadline: %w", err)
		}
		for {
			n, from, err := conn.ReadFrom(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break
			}
			if err != nil {
				return nil, netip.AddrPort{}, fmt.Errorf("read punch reply: %w", err)
			}
			source, ok := addrPort(from)
			if !ok {
				continue
			}
			// The peer sends RUDP only after its own punching succeeded. Our
			// PUNCH_ACK was lost, but START will be repeated.
			if rudp.IsPacket(buf[:n]) && pc.verified[source] {
				return pc, source, nil
			}
			switch pc.handleSignal(buf[:n], source) {
			case punchAck:
				return pc, source, nil
			case punch:
				if len(targets) < maxPunchAddrs && !slices.Contains(targets, source) {
					targets = append(targets, source)
					if err := pc.send(punch, source); err != nil {
						sendErr = err
					}
				}
			}
		}
	}
	return nil, netip.AddrPort{}, errors.Join(ErrNoDirectPath, sendErr)
}

func newPeerConn(conn net.PacketConn, roomCode string) *PeerConn {
	return &PeerConn{
		PacketConn: conn,
		roomCode:   roomCode,
		session:    rand.Text(),
		verified:   make(map[netip.AddrPort]bool),
	}
}

// ReadFrom hides signaling from RUDP.
func (c *PeerConn) ReadFrom(buf []byte) (int, net.Addr, error) {
	for {
		n, from, err := c.PacketConn.ReadFrom(buf)
		if err != nil {
			return n, from, err
		}
		source, ok := addrPort(from)
		if !ok {
			continue
		}
		if rudp.IsPacket(buf[:n]) {
			if c.verified[source] {
				return n, from, nil
			}
			continue
		}
		c.handleSignal(buf[:n], source)
	}
}

// handleSignal answers PUNCH and returns the type of a valid peer message.
func (c *PeerConn) handleSignal(buf []byte, source netip.AddrPort) messageType {
	var m message
	if len(buf) > maxMessageSize || json.Unmarshal(buf, &m) != nil || m.RoomCode != c.roomCode || m.Session == c.session {
		return ""
	}
	if m.Type != punch && m.Type != punchAck {
		return ""
	}
	if !c.verified[source] && len(c.verified) >= maxPunchAddrs {
		return ""
	}
	c.verified[source] = true
	if m.Type == punch {
		// A lost reply is recovered by the peer's next PUNCH.
		_ = c.send(punchAck, source)
	}
	return m.Type
}

func (c *PeerConn) send(t messageType, to netip.AddrPort) error {
	wire, err := json.Marshal(message{Type: t, RoomCode: c.roomCode, Session: c.session})
	if err != nil {
		return fmt.Errorf("encode %s: %w", t, err)
	}
	if _, err := c.WriteTo(wire, net.UDPAddrFromAddrPort(to)); err != nil {
		return fmt.Errorf("send %s to %v: %w", t, to, err)
	}
	return nil
}

func addrPort(addr net.Addr) (netip.AddrPort, bool) {
	udp, ok := addr.(*net.UDPAddr)
	if !ok || udp == nil {
		return netip.AddrPort{}, false
	}
	return unmap(udp.AddrPort()), true
}

// unmap makes an IPv4 address compare equal to its IPv4-mapped IPv6 form.
func unmap(addr netip.AddrPort) netip.AddrPort {
	return netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())
}
