package rendezvous

import (
	"bytes"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"p2p-drop/internal/rudp"
	"p2p-drop/internal/secure"
)

type punchResult struct {
	conn *PeerConn
	peer netip.AddrPort
	err  error
}

var testInvite = Invite{RoomCode: "ROOMCODE", Secret: secure.Secret{1, 2, 3}}

func startPunch(conn net.PacketConn, peer netip.AddrPort, role secure.Role) <-chan punchResult {
	result := make(chan punchResult, 1)
	go func() {
		pc, addr, err := Punch(conn, Peer{Candidates: []netip.AddrPort{peer}}, testInvite, role)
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
	go Serve(serverConn, 0)
	rawReceiver, receiverAddr := listen(t)
	rawSender, senderAddr := listen(t)
	var tap wiretap
	receiverConn := &lossyPunchConn{PacketConn: rawReceiver, server: serverAddr, drop: 3, tap: &tap}
	senderConn := &lossyPunchConn{PacketConn: rawSender, server: serverAddr, drop: 2, tap: &tap}

	room, err := CreateRoom(receiverConn, serverAddr)
	if err != nil {
		t.Fatal(err)
	}
	peerOfSender, err := JoinRoom(senderConn, serverAddr, room.Code)
	if err != nil || len(peerOfSender.Candidates) != 1 || peerOfSender.Candidates[0] != receiverAddr {
		t.Fatalf("JoinRoom = %v, %v, want %v", peerOfSender, err, receiverAddr)
	}
	peerOfReceiver, err := WaitPeer(receiverConn, serverAddr, room)
	if err != nil || len(peerOfReceiver.Candidates) != 1 || peerOfReceiver.Candidates[0] != senderAddr {
		t.Fatalf("WaitPeer = %v, %v, want %v", peerOfReceiver, err, senderAddr)
	}

	invite := Invite{RoomCode: room.Code, Secret: secure.Secret{1, 2, 3}}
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
		pc, _, err := Punch(receiverConn, peerOfReceiver, invite, secure.Receiver)
		if err == nil {
			err = rudp.Receive(pc, out)
		}
		received <- err
	}()
	pc, peer, err := Punch(senderConn, peerOfSender, invite, secure.Sender)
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
	// Neither the file nor the secret may appear on the wire.
	secret := strings.SplitN(invite.String(), "-", 2)[1]
	for _, leak := range [][]byte{want[:16], invite.Secret[:], []byte(secret)} {
		if bytes.Contains(tap.data, leak) {
			t.Fatalf("found %q in the traffic", leak)
		}
	}
	if tap.largest > 1200 {
		t.Fatalf("sent a datagram of %d bytes", tap.largest)
	}
}

// wiretap records everything both clients send.
type wiretap struct {
	mu      sync.Mutex
	data    []byte
	largest int
}

func (w *wiretap) record(datagram []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.data = append(w.data, datagram...)
	w.largest = max(w.largest, len(datagram))
}

// A NAT may give the peer another port than the one the server saw.
func TestPunchLearnsNewAddress(t *testing.T) {
	a, aAddr := listen(t)
	b, bAddr := listen(t)
	_, stale := listen(t) // The address the server reported for b: nobody answers.
	first := startPunch(a, stale, secure.Receiver)
	second := startPunch(b, aAddr, secure.Sender)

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
		if pc, _, err := Punch(b, Peer{Candidates: []netip.AddrPort{bAddr, aAddr}}, testInvite, secure.Sender); err == nil {
			pc.ReadFrom(make([]byte, maxMessageSize+1))
		}
	}()
	_, peer, err := Punch(a, Peer{Candidates: []netip.AddrPort{aAddr, bAddr}}, testInvite, secure.Receiver)
	if err != nil || peer != bAddr {
		t.Fatalf("connected to %v, error %v, want %v", peer, err, bAddr)
	}
}

// After Punch returns, PeerConn must answer PUNCH, hide it from RUDP, and drop
// everything that the peer did not authenticate.
func TestPeerConnSeparatesTraffic(t *testing.T) {
	a, aAddr := listen(t)
	b, _ := listen(t)
	receiver := newPeerConn(a, testInvite, secure.Receiver)
	sender := newPeerConn(b, testInvite, secure.Sender)
	stranger := newPeerConn(b, Invite{RoomCode: testInvite.RoomCode}, secure.Sender)
	to := net.UDPAddrFromAddrPort(aAddr)
	raw := func(datagram []byte) {
		t.Helper()
		if _, err := b.WriteTo(datagram, to); err != nil {
			t.Fatal(err)
		}
	}
	session, err := secure.NewSession(testInvite.Secret, secure.Sender, sender.id, receiver.id)
	if err != nil {
		t.Fatal(err)
	}

	if err := stranger.signal(punch, aAddr); err != nil { // Knows only the room code.
		t.Fatal(err)
	}
	raw(session.Seal([]byte("too early"))) // The receiver has no keys yet.
	if err := sender.signal(punch, aAddr); err != nil {
		t.Fatal(err)
	}
	raw([]byte("garbage"))
	raw([]byte("PD plaintext"))
	raw(session.Seal([]byte("expected")))

	buf := make([]byte, maxMessageSize+1)
	receiver.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, _, err := receiver.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "expected" {
		t.Fatalf("ReadFrom returned %q, %v", buf[:n], err)
	}
	sender.SetReadDeadline(time.Now().Add(5 * time.Second))
	if event, _, _, err := sender.next(); err != nil || event != punchAck {
		t.Fatalf("sender got %q, %v, want PUNCH_ACK", event, err)
	}
	if !receiver.wrongSecret {
		t.Fatal("the wrong secret was not noticed")
	}
}

func TestInvite(t *testing.T) {
	code := testInvite.String()
	if len(code) != 8+1+26 {
		t.Fatalf("code %q has %d characters", code, len(code))
	}
	if got, err := ParseInvite(" " + strings.ToLower(code) + "\n"); err != nil || got != testInvite {
		t.Fatalf("ParseInvite = %+v, %v", got, err)
	}
	for _, bad := range []string{"", "ROOMCODE", "ROOMCODE-", code[:len(code)-1], code + "A", "ROOM CODE-" + code[9:], code[8:]} {
		if _, err := ParseInvite(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestPunchTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &silentConn{}
		began := time.Now()
		_, _, err := Punch(conn, Peer{Candidates: []netip.AddrPort{netip.MustParseAddrPort("127.0.0.1:8002")}}, testInvite, secure.Sender)
		if !errors.Is(err, ErrNoPath) {
			t.Fatalf("error = %v, want ErrNoPath", err)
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
	tap    *wiretap
}

func (c *lossyPunchConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	c.tap.record(buf)
	if to, _ := addrPort(addr); to != c.server && c.drop > 0 {
		c.drop--
		return len(buf), nil
	}
	return c.PacketConn.WriteTo(buf, addr)
}
