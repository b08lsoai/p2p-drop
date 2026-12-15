package rendezvous

import (
	"crypto/hmac"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"time"

	"p2p-drop/internal/secure"
)

const (
	punchInterval = 150 * time.Millisecond
	punchTimeout  = 10 * time.Second
	relayDelay    = 3 * time.Second // Head start for a direct path over the relay.
	maxPunchAddrs = 8               // Bounds how many addresses one peer can make us probe.
)

var (
	// ErrNoPath means that no probe got through, directly or over the relay.
	ErrNoPath = errors.New("no path to the peer")
	// ErrRelayLimit means that the server refuses to relay more data.
	ErrRelayLimit = errors.New("the relay limit for this room is used up")
	// ErrWrongSecret means that the peer answers but has another secret.
	ErrWrongSecret = errors.New("the peer has a different secret: check the code")
)

// PeerConn is an encrypted connection to the peer on the socket that is also
// used for signaling. WriteTo seals packets. ReadFrom returns only packets that
// the peer sealed, and answers PUNCH itself, because the peer may still be
// punching when this side has already finished. One goroutine must own reads.
type PeerConn struct {
	net.PacketConn
	invite      Invite
	role        secure.Role
	id          string // Random ID of this run.
	peerID      string // Set by the first authentic message.
	session     *secure.Session
	wrongSecret bool // Saw a message for this room with a bad MAC.
	raw         []byte
	server      netip.AddrPort // Relay; invalid until it is used.
}

// Punch opens a path to the peer through NAT. Both clients call it at
// about the same time, using the sockets they used for room signaling.
//
// Every punchInterval it sends PUNCH to each known address. The first one opens
// our NAT for the peer. PUNCH_ACK proves that packets pass in both directions,
// and Punch returns its source. A PUNCH from an unknown address adds that
// address: a NAT may give the peer a port the server has not seen.
//
// After relayDelay without success it also sends PUNCH through the server, so
// that clients behind symmetric NATs still connect. The returned address is then
// the address of the server.
//
// PUNCH and PUNCH_ACK also exchange the random IDs that session keys depend on.
// Their MAC proves that the author knows the secret from the invitation.
func Punch(conn net.PacketConn, peer Peer, invite Invite, role secure.Role) (*PeerConn, netip.AddrPort, error) {
	pc := newPeerConn(conn, invite, role)
	targets := slices.Clone(peer.Candidates[:min(len(peer.Candidates), maxPunchAddrs)])
	began := time.Now()
	defer conn.SetReadDeadline(time.Time{})

	var sendErr error
	for time.Since(began) < punchTimeout {
		if peer.server.IsValid() && time.Since(began) >= relayDelay {
			pc.server = peer.server
			for _, err := range []error{pc.requestRelay(peer.relayToken), pc.signal(punch, peer.server)} {
				if err != nil {
					sendErr = err
				}
			}
		}
		for _, target := range targets {
			// A candidate may be unreachable while others still work.
			if err := pc.signal(punch, target); err != nil {
				sendErr = err
			}
		}
		if err := conn.SetReadDeadline(time.Now().Add(punchInterval)); err != nil {
			return nil, netip.AddrPort{}, fmt.Errorf("set punch deadline: %w", err)
		}
		for {
			event, _, from, err := pc.next()
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break
			}
			if err != nil {
				return nil, netip.AddrPort{}, fmt.Errorf("read punch reply: %w", err)
			}
			source, _ := addrPort(from)
			switch event {
			case punchAck, sealedData:
				// The peer sends data only after its own punching succeeded, so
				// our PUNCH_ACK was lost. It will repeat this packet.
				return pc, source, nil
			case punch:
				if source != peer.server && len(targets) < maxPunchAddrs && !slices.Contains(targets, source) {
					targets = append(targets, source)
					if err := pc.signal(punch, source); err != nil {
						sendErr = err
					}
				}
			}
		}
	}
	if pc.wrongSecret {
		return nil, netip.AddrPort{}, ErrWrongSecret
	}
	return nil, netip.AddrPort{}, errors.Join(ErrNoPath, sendErr)
}

func newPeerConn(conn net.PacketConn, invite Invite, role secure.Role) *PeerConn {
	return &PeerConn{
		PacketConn: conn,
		invite:     invite,
		role:       role,
		id:         rand.Text(),
		raw:        make([]byte, maxMessageSize+1),
	}
}

// ReadFrom hides signaling and encryption from RUDP.
func (c *PeerConn) ReadFrom(buf []byte) (int, net.Addr, error) {
	for {
		event, packet, from, err := c.next()
		if err != nil {
			return 0, from, err
		}
		if event == sealedData {
			return copy(buf, packet), from, nil
		}
	}
}

func (c *PeerConn) WriteTo(packet []byte, to net.Addr) (int, error) {
	if c.session == nil {
		return 0, errors.New("peer is not connected")
	}
	if _, err := c.PacketConn.WriteTo(c.session.Seal(packet), to); err != nil {
		return 0, err
	}
	return len(packet), nil
}

// sealedData is the event for an authentic encrypted packet.
const sealedData messageType = "DATA"

// next returns the next authentic datagram from the peer: PUNCH, which it has
// already answered, PUNCH_ACK, or a decrypted packet.
func (c *PeerConn) next() (messageType, []byte, net.Addr, error) {
	for {
		n, from, err := c.PacketConn.ReadFrom(c.raw)
		if err != nil {
			return "", nil, from, err
		}
		source, ok := addrPort(from)
		if !ok || n > maxMessageSize {
			continue
		}
		datagram := c.raw[:n]
		if secure.IsSealed(datagram) {
			if c.session == nil {
				continue
			}
			if packet, err := c.session.Open(datagram); err == nil {
				return sealedData, packet, from, nil
			}
			continue
		}

		var m message
		if json.Unmarshal(datagram, &m) != nil {
			continue
		}
		if m.Type == failed && m.Reason == relayLimit && source == c.server && m.RoomCode == c.invite.RoomCode {
			return "", nil, from, ErrRelayLimit
		}
		if !c.accept(m) {
			continue
		}
		if m.Type == punch {
			// A lost reply is recovered by the peer's next PUNCH.
			_ = c.signal(punchAck, source)
		}
		return m.Type, nil, from, nil
	}
}

// accept checks a signaling message and starts the session with its author.
func (c *PeerConn) accept(m message) bool {
	if (m.Type != punch && m.Type != punchAck) || m.RoomCode != c.invite.RoomCode {
		return false
	}
	// Candidates may include a private address that this machine has too, such
	// as a container bridge. Then our own packets come back to us.
	if m.Session == c.id {
		return false
	}
	want, err := c.mac(m, c.role.Peer())
	if err != nil {
		return false
	}
	if !hmac.Equal(m.MAC, want) {
		c.wrongSecret = true
		return false
	}
	// PUNCH_ACK must answer this run, not a recorded one.
	if m.Type == punchAck && m.ReplyTo != c.id {
		return false
	}
	if c.session == nil {
		session, err := secure.NewSession(c.invite.Secret, c.role, c.id, m.Session)
		if err != nil {
			return false
		}
		c.session, c.peerID = session, m.Session
	}
	return m.Session == c.peerID
}

func (c *PeerConn) requestRelay(token string) error {
	return c.send(message{Type: relay, RoomCode: c.invite.RoomCode, RelayToken: token}, c.server)
}

func (c *PeerConn) signal(t messageType, to netip.AddrPort) error {
	m := message{Type: t, RoomCode: c.invite.RoomCode, Session: c.id}
	if t == punchAck {
		m.ReplyTo = c.peerID
	}
	var err error
	if m.MAC, err = c.mac(m, c.role); err != nil {
		return err
	}
	return c.send(m, to)
}

func (c *PeerConn) send(m message, to netip.AddrPort) error {
	wire, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("encode %s: %w", m.Type, err)
	}
	if _, err := c.PacketConn.WriteTo(wire, net.UDPAddrFromAddrPort(to)); err != nil {
		return fmt.Errorf("send %s to %v: %w", m.Type, to, err)
	}
	return nil
}

func (c *PeerConn) mac(m message, from secure.Role) ([]byte, error) {
	return secure.MAC(c.invite.Secret, string(m.Type), string(from), m.RoomCode, m.Session, m.ReplyTo)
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
