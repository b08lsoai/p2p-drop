package rendezvous

import (
	"bytes"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"p2p-drop/internal/rudp"
)

type punchResult struct {
	conn *PeerConn
	peer netip.AddrPort
	err  error
}

func startPunch(conn net.PacketConn, peer netip.AddrPort, code string) <-chan punchResult {
	result := make(chan punchResult, 1)
	go func() {
		pc, addr, err := Punch(conn, []netip.AddrPort{peer}, code)
		result <- punchResult{pc, addr, err}
	}()
	return result
}

func listen(t *testing.T) (net.PacketConn, netip.AddrPort) {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	addr, _ := addrPort(conn.LocalAddr())
	return conn, addr
}

// The whole path: room, punching with losses on both sides, and a file.
func TestRoomTransfer(t *testing.T) {
	serverConn, serverAddr := listen(t)
	go Serve(serverConn)
	rawReceiver, receiverAddr := listen(t)
	rawSender, senderAddr := listen(t)
	receiverConn := &lossyPunchConn{PacketConn: rawReceiver, server: serverAddr, drop: 3}
	senderConn := &lossyPunchConn{PacketConn: rawSender, server: serverAddr, drop: 2}

	room, err := CreateRoom(receiverConn, serverAddr)
	if err != nil {
		t.Fatal(err)
	}
	peerOfSender, err := JoinRoom(senderConn, serverAddr, room.Code)
	if err != nil || len(peerOfSender) != 1 || peerOfSender[0] != receiverAddr {
		t.Fatalf("JoinRoom = %v, %v, want %v", peerOfSender, err, receiverAddr)
	}
	peerOfReceiver, err := WaitPeer(receiverConn, serverAddr, room)
	if err != nil || len(peerOfReceiver) != 1 || peerOfReceiver[0] != senderAddr {
		t.Fatalf("WaitPeer = %v, %v, want %v", peerOfReceiver, err, senderAddr)
	}

	want := bytes.Repeat([]byte("p2p-drop"), 5000)
	dir := t.TempDir()
	inPath := filepath.Join(dir, "in")
	if err := os.WriteFile(inPath, want, 0o600); err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(inPath)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(filepath.Join(dir, "out"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()

	received := make(chan error, 1)
	go func() {
		pc, _, err := Punch(receiverConn, peerOfReceiver, room.Code)
		if err == nil {
			err = rudp.Receive(pc, out)
		}
		received <- err
	}()
	pc, peer, err := Punch(senderConn, peerOfSender, room.Code)
	if err != nil {
		t.Fatal(err)
	}
	if err := rudp.Send(pc, net.UDPAddrFromAddrPort(peer), in); err != nil {
		t.Fatal(err)
	}
	if err := <-received; err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(out.Name()); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("received file differs, error = %v", err)
	}
}

// A NAT may give the peer another port than the one the server saw.
func TestPunchLearnsNewAddress(t *testing.T) {
	a, aAddr := listen(t)
	b, bAddr := listen(t)
	_, stale := listen(t) // The address the server reported for b: nobody answers.
	first := startPunch(a, stale, "ROOMCODE")
	second := startPunch(b, aAddr, "ROOMCODE")

	for range 2 {
		select {
		case r := <-first:
			if r.err != nil || r.peer != bAddr {
				t.Fatalf("a connected to %v, error %v, want %v", r.peer, r.err, bAddr)
			}
			go r.conn.ReadFrom(make([]byte, maxMessageSize+1)) // Like Send or Receive would.
		case r := <-second:
			if r.err != nil || r.peer != aAddr {
				t.Fatalf("b connected to %v, error %v, want %v", r.peer, r.err, aAddr)
			}
			go r.conn.ReadFrom(make([]byte, maxMessageSize+1))
		}
	}
}

// Both machines can have the same private address. Probes to it return to their
// sender and must not look like a working path.
func TestPunchIgnoresItself(t *testing.T) {
	a, aAddr := listen(t)
	b, bAddr := listen(t)
	go func() {
		time.Sleep(3 * punchInterval)
		if pc, _, err := Punch(b, []netip.AddrPort{bAddr, aAddr}, "ROOMCODE"); err == nil {
			pc.ReadFrom(make([]byte, maxMessageSize+1))
		}
	}()
	_, peer, err := Punch(a, []netip.AddrPort{aAddr, bAddr}, "ROOMCODE")
	if err != nil || peer != bAddr {
		t.Fatalf("connected to %v, error %v, want %v", peer, err, bAddr)
	}
}

// After Punch returns, PeerConn must answer PUNCH and hide it from RUDP, and
// must drop RUDP packets from addresses that did not prove the room code.
func TestPeerConnSeparatesTraffic(t *testing.T) {
	a, aAddr := listen(t)
	b, _ := listen(t)
	stranger, _ := listen(t)
	pc := newPeerConn(a, "ROOMCODE")
	to := net.UDPAddrFromAddrPort(aAddr)
	for _, d := range []struct {
		conn net.PacketConn
		body string
	}{
		{stranger, `{"type":"PUNCH","room_code":"WRONG"}`},
		{stranger, "PD from a stranger"},
		{b, "PD too early"},
		{b, `{"type":"PUNCH","room_code":"ROOMCODE"}`},
		{b, "garbage"},
		{b, "PD expected"},
	} {
		if _, err := d.conn.WriteTo([]byte(d.body), to); err != nil {
			t.Fatal(err)
		}
	}

	buf := make([]byte, maxMessageSize+1)
	pc.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, _, err := pc.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "PD expected" {
		t.Fatalf("ReadFrom returned %q, %v", buf[:n], err)
	}
	b.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, _, err = b.ReadFrom(buf)
	if err != nil || string(buf[:n]) != `{"type":"PUNCH_ACK","session":"`+pc.session+`","room_code":"ROOMCODE"}` {
		t.Fatalf("b got %q, %v", buf[:n], err)
	}
}

func TestPunchTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &silentConn{}
		began := time.Now()
		_, _, err := Punch(conn, []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:8002")}, "ROOMCODE")
		if !errors.Is(err, ErrNoDirectPath) {
			t.Fatalf("error = %v, want ErrNoDirectPath", err)
		}
		if elapsed := time.Since(began); elapsed < punchTimeout || elapsed > punchTimeout+punchInterval {
			t.Fatalf("gave up after %v, want %v", elapsed, punchTimeout)
		}
	})
}

// silentConn never receives anything.
type silentConn struct {
	testPacketConn
	deadline time.Time
}

func (c *silentConn) SetReadDeadline(deadline time.Time) error {
	c.deadline = deadline
	return nil
}

func (c *silentConn) ReadFrom([]byte) (int, net.Addr, error) {
	time.Sleep(time.Until(c.deadline))
	return 0, nil, os.ErrDeadlineExceeded
}

// lossyPunchConn loses the first datagrams sent to the peer, not to the server.
type lossyPunchConn struct {
	net.PacketConn
	server netip.AddrPort
	drop   int
}

func (c *lossyPunchConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	if to, _ := addrPort(addr); to != c.server && c.drop > 0 {
		c.drop--
		return len(buf), nil
	}
	return c.PacketConn.WriteTo(buf, addr)
}
