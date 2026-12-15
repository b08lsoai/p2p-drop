package rendezvous

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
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

	room, err := CreateRoom(conn, serverAddr)
	if err != nil || room.Code != "ROOMCODE" || room.session == "" {
		t.Fatalf("CreateRoom returned %+v, error %v", room, err)
	}
	if len(conn.outgoing) != 2 {
		t.Fatalf("sent %d requests, want 2", len(conn.outgoing))
	}
	for _, datagram := range conn.outgoing {
		if datagram.body != `{"type":"CREATE","session":"`+room.session+`"}` || datagram.addr.String() != serverAddr.String() {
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
	room, err := CreateRoom(conn, serverAddr)
	if room.Code != "" || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected a timeout, got code %q and error %v", room.Code, err)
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
		{from, `{"type":"PEER","room_code":"ROOMCODE","peer_addr":"[::1]:8002","relay_token":"T","local_addrs":["192.168.1.2:8002","8.8.8.8:53"]}`},
	}}

	got, err := JoinRoom(conn, serverAddr, "ROOMCODE")
	want := []netip.AddrPort{netip.MustParseAddrPort("[::1]:8002"), netip.MustParseAddrPort("192.168.1.2:8002")}
	if err != nil || !slices.Equal(got.Candidates, want) || got.server != serverAddr || got.relayToken != "T" {
		t.Fatalf("JoinRoom returned address %v, want %v, error %v", got, want, err)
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
	if addr, err := JoinRoom(conn, serverAddr, ""); err == nil || addr.Candidates != nil || len(conn.outgoing) != 0 {
		t.Fatalf("empty code returned address %v, error %v, sent %d requests", addr, err, len(conn.outgoing))
	}
}

func TestServerErrorsEndWaiting(t *testing.T) {
	serverAddr := netip.MustParseAddrPort("127.0.0.1:9000")
	from := net.UDPAddrFromAddrPort(serverAddr)
	join := func(conn net.PacketConn) error {
		_, err := JoinRoom(conn, serverAddr, "ROOMCODE")
		return err
	}
	wait := func(conn net.PacketConn) error {
		_, err := WaitPeer(conn, serverAddr, Room{Code: "ROOMCODE", session: "A"})
		return err
	}
	tests := []struct {
		name  string
		run   func(net.PacketConn) error
		reply string
		want  error
	}{
		{"unknown room", join, `{"type":"ERROR","room_code":"ROOMCODE","reason":"ROOM_NOT_FOUND"}`, ErrRoomNotFound},
		{"busy room", join, `{"type":"ERROR","room_code":"ROOMCODE","reason":"ROOM_BUSY"}`, ErrRoomBusy},
		{"server restarted", wait, `{"type":"CREATED","room_code":"OTHER"}`, ErrRoomLost},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := &roomTestConn{repliesAfterRetry: []testDatagram{{from, tt.reply}}}
			if err := tt.run(conn); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
		})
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

func (c *roomTestConn) LocalAddr() net.Addr { return nil }
