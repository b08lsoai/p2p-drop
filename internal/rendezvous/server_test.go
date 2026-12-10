package rendezvous

import (
	"encoding/json"
	"net"
	"net/netip"
	"strings"
	"testing"
)

func TestHandleCreate(t *testing.T) {
	var s server
	receiver := netip.MustParseAddrPort("127.0.0.1:8002")
	reply, err := s.handleCreate(receiver)
	if err != nil || reply.Type != created || len(reply.RoomCode) != 8 {
		t.Fatalf("CREATE reply = %+v, error = %v", reply, err)
	}
	if got := s.rooms[reply.RoomCode].receiverAddr; got != receiver {
		t.Fatalf("stored receiver = %v, want %v", got, receiver)
	}

	retry, err := s.handleCreate(receiver)
	if err != nil || retry != reply || len(s.rooms) != 1 {
		t.Fatalf("retry reply = %+v, want %+v, rooms = %d, error = %v", retry, reply, len(s.rooms), err)
	}

	other := netip.MustParseAddrPort("127.0.0.1:8003")
	second, err := s.handleCreate(other)
	if err != nil || second.RoomCode == reply.RoomCode || s.rooms[second.RoomCode].receiverAddr != other {
		t.Fatalf("CREATE for %v reply = %+v, error = %v", other, second, err)
	}
}

func TestHandleCreateRejectsMissingPort(t *testing.T) {
	var s server
	from := netip.MustParseAddrPort("127.0.0.1:0")
	if _, err := s.handleCreate(from); err == nil || len(s.rooms) != 0 {
		t.Fatalf("CREATE accepted an invalid source address, error = %v", err)
	}
}

func TestServeCreate(t *testing.T) {
	addr := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:8002"))
	const request = `{"type":"CREATE"}`
	conn := &testPacketConn{incoming: []testDatagram{
		{addr, `{"type":`},
		{addr, request + strings.Repeat(" ", maxMessageSize)},
		{addr, `{"type":"JOIN","room_code":"SAMPLE"}`},
		{addr, `{"type":"CREATE","peer_addr":"127.0.0.1:8003"}`},
		{addr, request},
		{addr, request},
	}}
	if err := Serve(conn); err != nil {
		t.Fatal(err)
	}
	if len(conn.outgoing) != 2 {
		t.Fatalf("got %d replies, want 2", len(conn.outgoing))
	}
	for _, datagram := range conn.outgoing {
		var reply message
		if err := json.Unmarshal([]byte(datagram.body), &reply); err != nil {
			t.Fatal(err)
		}
		if datagram.addr != addr || reply.Type != created || len(reply.RoomCode) != 8 {
			t.Fatalf("unexpected reply %+v to %v", reply, datagram.addr)
		}
	}
	if conn.outgoing[0].body != conn.outgoing[1].body {
		t.Fatal("duplicate CREATE changed the reply")
	}
}

type testDatagram struct {
	addr net.Addr
	body string
}

type testPacketConn struct {
	net.PacketConn
	incoming []testDatagram
	outgoing []testDatagram
}

func (c *testPacketConn) ReadFrom(buf []byte) (int, net.Addr, error) {
	if len(c.incoming) == 0 {
		return 0, nil, net.ErrClosed
	}
	datagram := c.incoming[0]
	c.incoming = c.incoming[1:]
	return copy(buf, datagram.body), datagram.addr, nil
}

func (c *testPacketConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	c.outgoing = append(c.outgoing, testDatagram{addr, string(buf)})
	return len(buf), nil
}
