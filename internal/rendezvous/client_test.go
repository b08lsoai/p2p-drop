package rendezvous

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"testing"
	"time"
)

func TestCreateRoomRetriesAndChecksServer(t *testing.T) {
	serverAddr := netip.MustParseAddrPort("127.0.0.1:9000")
	from := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("[::ffff:127.0.0.1]:9000"))
	other := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:9001"))
	conn := &roomTestConn{repliesAfterRetry: []testDatagram{
		{other, `{"type":"CREATED","room_code":"WRONGADR"}`},
		{from, `{"type":"PEER","room_code":"BADREPLY"}`},
		{from, `{"type":"CREATED"}`},
		{from, `{"type":"CREATED","room_code":"ROOMCODE"}`},
	}}

	code, err := CreateRoom(conn, serverAddr)
	if err != nil || code != "ROOMCODE" {
		t.Fatalf("CreateRoom returned code %q, error %v", code, err)
	}
	if len(conn.outgoing) != 2 {
		t.Fatalf("sent %d requests, want 2", len(conn.outgoing))
	}
	for _, datagram := range conn.outgoing {
		if datagram.body != `{"type":"CREATE"}` || datagram.addr.String() != serverAddr.String() {
			t.Fatalf("unexpected request %q to %v", datagram.body, datagram.addr)
		}
	}
	if len(conn.deadlines) != 3 || !conn.deadlines[2].IsZero() {
		t.Fatalf("expected two reply deadlines and a reset, got %v", conn.deadlines)
	}
}

func TestCreateRoomTimesOut(t *testing.T) {
	conn := &roomTestConn{}
	serverAddr := netip.MustParseAddrPort("127.0.0.1:9000")
	code, err := CreateRoom(conn, serverAddr)
	if code != "" || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected a timeout, got code %q and error %v", code, err)
	}
	if len(conn.outgoing) != signalingAttempts {
		t.Fatalf("sent %d requests, want %d", len(conn.outgoing), signalingAttempts)
	}
}

func TestJoinRoomRetriesAndChecksPeerReply(t *testing.T) {
	serverAddr := netip.MustParseAddrPort("127.0.0.1:9000")
	from := net.UDPAddrFromAddrPort(serverAddr)
	conn := &roomTestConn{repliesAfterRetry: []testDatagram{
		{from, `{"type":"PEER","room_code":"OTHER","peer_addr":"127.0.0.1:8002"}`},
		{from, `{"type":"PEER","room_code":"ROOMCODE","peer_addr":"127.0.0.1"}`},
		{from, `{"type":"PEER","room_code":"ROOMCODE","peer_addr":"127.0.0.1:0"}`},
		{from, `{"type":"PEER","room_code":"ROOMCODE","peer_addr":"[::1]:8002"}`},
	}}

	addr, err := JoinRoom(conn, serverAddr, "ROOMCODE")
	want := netip.MustParseAddrPort("[::1]:8002")
	if err != nil || addr != want {
		t.Fatalf("JoinRoom returned address %v, want %v, error %v", addr, want, err)
	}
	if len(conn.outgoing) != 2 {
		t.Fatalf("sent %d requests, want 2", len(conn.outgoing))
	}
	for _, datagram := range conn.outgoing {
		if datagram.body != `{"type":"JOIN","room_code":"ROOMCODE"}` || datagram.addr.String() != serverAddr.String() {
			t.Fatalf("unexpected request %q to %v", datagram.body, datagram.addr)
		}
	}
}

func TestJoinRoomRejectsEmptyCode(t *testing.T) {
	conn := &roomTestConn{}
	serverAddr := netip.MustParseAddrPort("127.0.0.1:9000")
	if addr, err := JoinRoom(conn, serverAddr, ""); err == nil || addr.IsValid() || len(conn.outgoing) != 0 {
		t.Fatalf("empty code returned address %v, error %v, sent %d requests", addr, err, len(conn.outgoing))
	}
}

type roomTestConn struct {
	testPacketConn
	repliesAfterRetry []testDatagram
	deadlines         []time.Time
}

func (c *roomTestConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	n, err := c.testPacketConn.WriteTo(buf, addr)
	if len(c.outgoing) == 2 {
		c.incoming = append(c.incoming, c.repliesAfterRetry...)
	}
	return n, err
}

func (c *roomTestConn) ReadFrom(buf []byte) (int, net.Addr, error) {
	if len(c.incoming) == 0 {
		return 0, nil, os.ErrDeadlineExceeded
	}
	return c.testPacketConn.ReadFrom(buf)
}

func (c *roomTestConn) SetReadDeadline(deadline time.Time) error {
	c.deadlines = append(c.deadlines, deadline)
	return nil
}
