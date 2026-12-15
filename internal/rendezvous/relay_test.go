package rendezvous

import (
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"p2p-drop/internal/secure"
)

// pairWithoutDirectPath creates a room whose clients can reach only the server.
func pairWithoutDirectPath(t *testing.T, limit int64) (receiver, sender net.PacketConn, peers [2]Peer, invite Invite) {
	t.Helper()
	serverConn, serverAddr := listen(t)
	go Serve(serverConn, limit)
	rawReceiver, _ := listen(t)
	rawSender, _ := listen(t)
	receiver = &serverOnlyConn{rawReceiver, serverAddr}
	sender = &serverOnlyConn{rawSender, serverAddr}
	room, err := CreateRoom(receiver, serverAddr)
	if err != nil {
		t.Fatal(err)
	}
	if peers[1], err = JoinRoom(sender, serverAddr, room.Code); err != nil {
		t.Fatal(err)
	}
	if peers[0], err = WaitPeer(receiver, serverAddr, room); err != nil {
		t.Fatal(err)
	}
	return receiver, sender, peers, Invite{RoomCode: room.Code, Secret: secure.Secret{1}}
}

// serverOnlyConn loses everything that is not addressed to the server.
type serverOnlyConn struct {
	net.PacketConn
	server netip.AddrPort
}

func (c *serverOnlyConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	if to, _ := addrPort(addr); to != c.server {
		return len(buf), nil
	}
	return c.PacketConn.WriteTo(buf, addr)
}

func TestPunchFallsBackToRelay(t *testing.T) {
	const limit = 20000
	receiver, sender, peers, invite := pairWithoutDirectPath(t, limit)
	type result struct {
		conn *PeerConn
		addr netip.AddrPort
		err  error
	}
	fromReceiver := make(chan result, 1)
	go func() {
		conn, addr, err := Punch(receiver, peers[0], invite, secure.Receiver)
		fromReceiver <- result{conn, addr, err}
	}()
	s, addr, err := Punch(sender, peers[1], invite, secure.Sender)
	if err != nil || addr != peers[1].server {
		t.Fatalf("sender connected to %v, error %v, want the server", addr, err)
	}
	// The receiver's PUNCH_ACK may still be on its way, so data must also work.
	to := net.UDPAddrFromAddrPort(addr)
	if _, err := s.WriteTo([]byte("probe"), to); err != nil {
		t.Fatal(err)
	}
	r := <-fromReceiver
	if r.err != nil || r.addr != peers[0].server {
		t.Fatalf("receiver connected to %v, error %v, want the server", r.addr, r.err)
	}

	// Data passes until the room uses up its limit, then both sides learn why.
	buf := make([]byte, 1200)
	r.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	received := 0
	for range 2 * limit / 1000 {
		if _, err := s.WriteTo(make([]byte, 1000), to); err != nil {
			t.Fatal(err)
		}
	}
	for {
		n, _, err := r.conn.ReadFrom(buf)
		if errors.Is(err, ErrRelayLimit) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		received += n
	}
	if received < limit/2 || received > limit {
		t.Fatalf("relayed %d bytes with a limit of %d", received, limit)
	}
	s.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, _, err := s.ReadFrom(buf); !errors.Is(err, ErrRelayLimit) {
		t.Fatalf("sender error = %v, want ErrRelayLimit", err)
	}
}

// The server must not send relayed traffic to an address that did not return
// its token, and must ignore packets from outsiders.
func TestRelayRequiresTokens(t *testing.T) {
	receiver := netip.MustParseAddrPort("198.51.100.1:8002")
	sender := netip.MustParseAddrPort("198.51.100.2:8001")
	outsider := netip.MustParseAddrPort("198.51.100.3:8001")
	s := server{relayLimit: 1000}
	created, err := s.handleCreate(receiver, "A", nil)
	if err != nil {
		t.Fatal(err)
	}
	code := created.RoomCode
	s.handleJoin(code, sender, nil)
	r := s.rooms[code]
	blocked := func(step string) {
		t.Helper()
		if to, _, ok := s.forward(sender, 100); ok {
			t.Fatalf("%s: forwarded to %v", step, to)
		}
	}

	blocked("no tokens")
	s.handleRelay(code, r.senderToken, sender)
	blocked("only the sender is ready")
	s.handleRelay(code, "", receiver)
	s.handleRelay(code, r.senderToken, receiver)
	s.handleRelay(code, r.receiverToken, outsider)
	blocked("wrong token or address")
	s.handleRelay(code, r.receiverToken, receiver)
	if to, _, ok := s.forward(sender, 100); !ok || to != receiver {
		t.Fatalf("forward from the sender = %v, %v", to, ok)
	}
	if to, _, ok := s.forward(receiver, 100); !ok || to != sender {
		t.Fatalf("forward from the receiver = %v, %v", to, ok)
	}
	if to, _, ok := s.forward(outsider, 100); ok {
		t.Fatalf("forwarded an outsider's packet to %v", to)
	}

	if _, notices, ok := s.forward(sender, 900); ok || len(notices) != 2 {
		t.Fatalf("over the limit: ok = %v, notices = %+v", ok, notices)
	}
	if _, notices, ok := s.forward(sender, 900); ok || len(notices) != 0 {
		t.Fatalf("limit reported twice: %+v", notices)
	}
	s.removeRoom(code)
	if len(s.codesBySender) != 0 || len(s.codesByReceiver) != 0 {
		t.Fatal("removed room left its addresses behind")
	}
}
