package rendezvous

import (
	"encoding/json"
	"errors"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestHandleCreate(t *testing.T) {
	var s server
	receiver := netip.MustParseAddrPort("127.0.0.1:8002")
	reply, err := s.handleCreate(receiver, "A", nil)
	if err != nil || reply.Type != created || len(reply.RoomCode) != 8 {
		t.Fatalf("CREATE reply = %+v, error = %v", reply, err)
	}
	if got := s.rooms[reply.RoomCode].receiverAddr; got != receiver {
		t.Fatalf("stored receiver = %v, want %v", got, receiver)
	}

	retry, err := s.handleCreate(receiver, "A", nil)
	if err != nil || !reflect.DeepEqual(retry, reply) || len(s.rooms) != 1 {
		t.Fatalf("retry reply = %+v, want %+v, rooms = %d, error = %v", retry, reply, len(s.rooms), err)
	}

	other := netip.MustParseAddrPort("127.0.0.1:8003")
	second, err := s.handleCreate(other, "A", nil)
	if err != nil || second.RoomCode == reply.RoomCode || s.rooms[second.RoomCode].receiverAddr != other {
		t.Fatalf("CREATE for %v reply = %+v, error = %v", other, second, err)
	}
}

func TestHandleCreateRejectsMissingPort(t *testing.T) {
	var s server
	from := netip.MustParseAddrPort("127.0.0.1:0")
	if _, err := s.handleCreate(from, "A", nil); err == nil || len(s.rooms) != 0 {
		t.Fatalf("CREATE accepted an invalid source address, error = %v", err)
	}
}

func TestHandleJoin(t *testing.T) {
	var s server
	receiver := netip.MustParseAddrPort("127.0.0.1:8002")
	sender := netip.MustParseAddrPort("127.0.0.1:8001")
	other := netip.MustParseAddrPort("127.0.0.1:8003")
	created, err := s.handleCreate(receiver, "A", nil)
	if err != nil {
		t.Fatal(err)
	}
	code := created.RoomCode

	notFound := []response{{to: sender, message: message{Type: failed, RoomCode: "NONE", Reason: roomNotFound}}}
	if got := s.handleJoin("NONE", sender, nil); !reflect.DeepEqual(got, notFound) {
		t.Fatalf("replies for an unknown room = %+v, want %+v", got, notFound)
	}
	if got := s.handleJoin(code, receiver, nil); len(got) != 0 {
		t.Fatalf("unexpected replies when the receiver joins their own room: %+v", got)
	}

	r := s.rooms[code]
	if r.receiverToken == "" || r.senderToken == "" || r.receiverToken == r.senderToken {
		t.Fatalf("bad relay tokens %q and %q", r.receiverToken, r.senderToken)
	}
	want := []response{
		{to: receiver, message: message{Type: peer, RoomCode: code, PeerAddr: sender.String(), RelayToken: r.receiverToken}},
		{to: sender, message: message{Type: peer, RoomCode: code, PeerAddr: receiver.String(), RelayToken: r.senderToken}},
	}
	if got := s.handleJoin(code, sender, nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("JOIN replies = %+v, want %+v", got, want)
	}
	if got := s.handleJoin(code, sender, nil); !reflect.DeepEqual(got, want) {
		t.Fatalf("repeat JOIN replies = %+v, want %+v", got, want)
	}
	busy := []response{{to: other, message: message{Type: failed, RoomCode: code, Reason: roomBusy}}}
	if got := s.handleJoin(code, other, nil); !reflect.DeepEqual(got, busy) || s.rooms[code].senderAddr != sender {
		t.Fatalf("third client changed the room: replies = %+v, room = %+v", got, s.rooms[code])
	}
}

func TestServeCreate(t *testing.T) {
	addr := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:8002"))
	const request = `{"type":"CREATE"}`
	conn := &testPacketConn{incoming: []testDatagram{
		{addr, `{"type":`},
		{addr, request + strings.Repeat(" ", maxMessageSize)},
		{addr, `{"type":"CREATE","peer_addr":"127.0.0.1:8003"}`},
		{addr, request},
		{addr, request},
	}}
	if err := Serve(conn, 0); err != nil {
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
		if datagram.addr.String() != addr.String() || reply.Type != created || len(reply.RoomCode) != 8 {
			t.Fatalf("unexpected reply %+v to %v", reply, datagram.addr)
		}
	}
	if conn.outgoing[0].body != conn.outgoing[1].body {
		t.Fatal("duplicate CREATE changed the reply")
	}
}

func TestServeJoin(t *testing.T) {
	receiver := netip.MustParseAddrPort("127.0.0.1:8002")
	sender := netip.MustParseAddrPort("127.0.0.1:8001")
	other := netip.MustParseAddrPort("127.0.0.1:8003")
	mappedReceiver := netip.MustParseAddrPort("[::ffff:127.0.0.1]:8002")
	conn := &testPacketConn{incoming: []testDatagram{
		{net.UDPAddrFromAddrPort(mappedReceiver), `{"type":"CREATE"}`},
	}}
	var code string
	conn.onReply = func(datagram testDatagram) {
		var reply message
		if err := json.Unmarshal([]byte(datagram.body), &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Type != created {
			return
		}
		code = reply.RoomCode
		joinWire, err := json.Marshal(message{Type: join, RoomCode: code})
		if err != nil {
			t.Fatal(err)
		}
		conn.incoming = append(conn.incoming,
			testDatagram{net.UDPAddrFromAddrPort(sender), string(joinWire)},
			testDatagram{net.UDPAddrFromAddrPort(other), string(joinWire)},
			testDatagram{net.UDPAddrFromAddrPort(sender), string(joinWire)},
		)
	}

	if err := Serve(conn, 0); err != nil {
		t.Fatal(err)
	}
	if len(conn.outgoing) != 6 {
		t.Fatalf("got %d replies, want CREATED, four PEER, and one ERROR", len(conn.outgoing))
	}
	if rejected := conn.outgoing[3]; rejected.addr.String() != other.String() || !strings.Contains(rejected.body, roomBusy) {
		t.Fatalf("third client got %q at %v", rejected.body, rejected.addr)
	}
	conn.outgoing = slices.Delete(conn.outgoing, 3, 4)
	want := []response{
		{to: receiver, message: message{Type: peer, RoomCode: code, PeerAddr: sender.String()}},
		{to: sender, message: message{Type: peer, RoomCode: code, PeerAddr: receiver.String()}},
	}
	for i, datagram := range conn.outgoing[1:] {
		var reply message
		expected := want[i%len(want)]
		if err := json.Unmarshal([]byte(datagram.body), &reply); err != nil {
			t.Fatal(err)
		}
		reply.RelayToken = "" // Random.
		if datagram.addr.String() != expected.to.String() || !reflect.DeepEqual(reply, expected.message) {
			t.Fatalf("reply = %+v to %v, want %+v", reply, datagram.addr, expected)
		}
	}
}

// A restarted receiver must not meet the sender from its previous run.
func TestNewSessionReplacesRoom(t *testing.T) {
	var s server
	receiver := netip.MustParseAddrPort("127.0.0.1:8002")
	first, err := s.handleCreate(receiver, "A", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.handleJoin(first.RoomCode, netip.MustParseAddrPort("127.0.0.1:8001"), nil)

	second, err := s.handleCreate(receiver, "B", nil)
	if err != nil || second.RoomCode == first.RoomCode || len(s.rooms) != 1 {
		t.Fatalf("second room = %+v, first = %+v, rooms = %d, error = %v", second, first, len(s.rooms), err)
	}
	if s.rooms[second.RoomCode].senderAddr.IsValid() {
		t.Fatal("the new room kept the old sender")
	}
}

func TestSilentRoomsExpire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s server
		waiting := netip.MustParseAddrPort("127.0.0.1:8002")
		gone := netip.MustParseAddrPort("127.0.0.1:8003")
		kept, _ := s.handleCreate(waiting, "A", nil)
		lost, _ := s.handleCreate(gone, "A", nil)
		for range 60 {
			time.Sleep(time.Second)
			s.handleCreate(waiting, "A", nil)
			s.sweep(time.Now())
		}
		if _, exists := s.rooms[kept.RoomCode]; !exists {
			t.Fatal("removed a room whose receiver keeps polling")
		}
		if _, exists := s.rooms[lost.RoomCode]; exists || len(s.codesByReceiver) != 1 {
			t.Fatal("kept a silent room")
		}
	})
}

// One client that cannot be reached must not stop the server.
func TestServeSurvivesSendError(t *testing.T) {
	bad := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:8002"))
	good := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:8003"))
	conn := &unreachableConn{bad: bad.String(), testPacketConn: testPacketConn{incoming: []testDatagram{
		{bad, `{"type":"CREATE"}`},
		{good, `{"type":"CREATE"}`},
	}}}
	if err := Serve(conn, 0); err != nil {
		t.Fatal(err)
	}
	if len(conn.outgoing) != 1 || conn.outgoing[0].addr.String() != good.String() {
		t.Fatalf("replies = %+v, want one to %v", conn.outgoing, good)
	}
}

type unreachableConn struct {
	testPacketConn
	bad string
}

func (c *unreachableConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	if addr.String() == c.bad {
		return 0, errors.New("network is unreachable")
	}
	return c.testPacketConn.WriteTo(buf, addr)
}

// Private addresses go only to a peer behind the same external IP.
func TestLocalAddrsStayInsideSharedNetwork(t *testing.T) {
	receiver := netip.MustParseAddrPort("198.51.100.1:8002")
	receiverLocal := []netip.AddrPort{netip.MustParseAddrPort("192.168.1.2:8002")}
	senderLocal := []netip.AddrPort{netip.MustParseAddrPort("192.168.1.3:8001")}
	for _, tt := range []struct {
		sender string
		shared bool
	}{
		{"198.51.100.1:8001", true},
		{"198.51.100.2:8001", false},
	} {
		var s server
		room, err := s.handleCreate(receiver, "A", receiverLocal)
		if err != nil {
			t.Fatal(err)
		}
		got := s.handleJoin(room.RoomCode, netip.MustParseAddrPort(tt.sender), senderLocal)
		var toReceiver, toSender []string
		if tt.shared {
			toReceiver, toSender = []string{"192.168.1.3:8001"}, []string{"192.168.1.2:8002"}
		}
		if len(got) != 2 || !slices.Equal(got[0].message.LocalAddrs, toReceiver) || !slices.Equal(got[1].message.LocalAddrs, toSender) {
			t.Fatalf("sender %s: replies = %+v", tt.sender, got)
		}
	}
}

func TestParseLocalAddrsRejectsOthers(t *testing.T) {
	got := parseLocalAddrs([]string{"8.8.8.8:53", "127.0.0.1:1", "224.0.0.1:1", "10.0.0.1:0", "bad", "[::ffff:10.0.0.2]:7", "[fd00::1]:7"})
	want := []netip.AddrPort{netip.MustParseAddrPort("10.0.0.2:7"), netip.MustParseAddrPort("[fd00::1]:7")}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestRateLimiter(t *testing.T) {
	var l rateLimiter
	now := time.Unix(0, 0)
	count := func(addr string, requests int) (allowed int) {
		for range requests {
			if l.allow(netip.MustParseAddr(addr), now) {
				allowed++
			}
		}
		return allowed
	}
	if got := count("198.51.100.1", 100); got != requestBurst {
		t.Fatalf("allowed %d requests at once, want %d", got, requestBurst)
	}
	if got := count("198.51.100.2", 1); got != 1 {
		t.Fatal("one client exhausted the limit of another")
	}
	count("2001:db8::1", 100)
	if got := count("2001:db8::2", 1); got != 0 {
		t.Fatal("addresses in one /64 have separate limits")
	}
	now = now.Add(time.Second)
	if got := count("198.51.100.1", 100); got != requestRate {
		t.Fatalf("allowed %d requests after a second, want %d", got, requestRate)
	}
	now = now.Add(time.Minute)
	if l.sweep(now); len(l.buckets) != 0 {
		t.Fatalf("kept %d idle buckets", len(l.buckets))
	}
}

func TestServeDropsFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		addr := net.UDPAddrFromAddrPort(netip.MustParseAddrPort("198.51.100.1:8002"))
		conn := &testPacketConn{}
		for range 10 * requestBurst {
			conn.incoming = append(conn.incoming, testDatagram{addr, `{"type":"CREATE"}`})
		}
		if err := Serve(conn, 0); err != nil {
			t.Fatal(err)
		}
		if len(conn.outgoing) != requestBurst {
			t.Fatalf("answered %d requests, want %d", len(conn.outgoing), requestBurst)
		}
	})
}

type testDatagram struct {
	addr net.Addr
	body string
}

type testPacketConn struct {
	net.PacketConn
	incoming []testDatagram
	outgoing []testDatagram
	onReply  func(testDatagram)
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
	datagram := testDatagram{addr, string(buf)}
	c.outgoing = append(c.outgoing, datagram)
	if c.onReply != nil {
		c.onReply(datagram)
	}
	return len(buf), nil
}
