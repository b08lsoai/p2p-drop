package rudp

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestTransferOverFaultyNetwork(t *testing.T) {
	const ms = time.Millisecond
	tests := []struct {
		name string
		size int
		link link
	}{
		{"empty file", 0, link{delay: 10 * ms}},
		{"one byte", 1, link{delay: 10 * ms}},
		{"exact chunks", 3 * chunkSize, link{delay: 10 * ms}},
		{"clean", 1 << 20, link{delay: 10 * ms}},
		{"loss 1%", 1 << 20, link{loss: 0.01, delay: 10 * ms}},
		{"loss 5%", 1 << 20, link{loss: 0.05, delay: 10 * ms}},
		{"loss 20%", 256 << 10, link{loss: 0.20, delay: 10 * ms}},
		{"duplicates", 256 << 10, link{duplicate: 0.3, delay: 10 * ms}},
		{"reordering", 256 << 10, link{delay: 10 * ms, jitter: 40 * ms}},
		{"everything", 256 << 10, link{loss: 0.1, duplicate: 0.1, delay: 10 * ms, jitter: 40 * ms}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for seed := range uint64(5) {
				synctest.Test(t, func(t *testing.T) {
					in, out, want := testFiles(t, tt.size)
					a, b := newLossyPair(tt.link, tt.link, seed)
					received := make(chan error, 1)
					go func() { received <- Receive(b, out) }()

					began := time.Now()
					if err := Send(a, b.addr, in); err != nil {
						t.Fatalf("seed %d: Send: %v", seed, err)
					}
					elapsed := time.Since(began)
					if err := <-received; err != nil {
						t.Fatalf("seed %d: Receive: %v", seed, err)
					}
					got, err := os.ReadFile(out.Name())
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("seed %d: received file differs, error = %v", seed, err)
					}
					t.Logf("seed %d: %v of virtual time, %d datagrams sent", seed, elapsed, a.sent)
				})
			}
		})
	}
}

// When the path dies mid-transfer, both sides must give up on their own.
func TestTransferStopsWhenPathDies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, out, _ := testFiles(t, 1<<20)
		a, b := newLossyPair(link{cutAfter: 100}, link{}, 1)
		began := time.Now()
		received := make(chan error, 1)
		go func() { received <- Receive(b, out) }()

		if err := Send(a, b.addr, in); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Send error = %v, want a timeout", err)
		}
		if err := <-received; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Receive error = %v, want a timeout", err)
		}
		if elapsed := time.Since(began); elapsed < idleTimeout || elapsed > idleTimeout+time.Second {
			t.Fatalf("gave up after %v, want about %v", elapsed, idleTimeout)
		}
		if !a.deadline.IsZero() || !b.deadline.IsZero() {
			t.Fatal("read deadline was not cleared")
		}
	})
}

// An outage shorter than idleTimeout must not break the transfer.
func TestTransferSurvivesOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, out, want := testFiles(t, 256<<10)
		// START and the first chunks pass, then the sender's path goes down.
		a, b := newLossyPair(link{delay: 10 * time.Millisecond}, link{delay: 10 * time.Millisecond}, 1)
		path := &outageConn{lossyConn: a, from: time.Now().Add(50 * time.Millisecond)}
		path.until = path.from.Add(idleTimeout - 2*time.Second)
		received := make(chan error, 1)
		go func() { received <- Receive(b, out) }()

		if err := Send(path, b.addr, in); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if err := <-received; err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if time.Now().Before(path.until) {
			t.Fatal("transfer finished before the outage ended")
		}
		if got, err := os.ReadFile(out.Name()); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("received file differs, error = %v", err)
		}
	})
}

// The idle timeout starts only after START: the sender may come much later.
func TestReceiverWaitsForSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, out, _ := testFiles(t, 10)
		a, b := newLossyPair(link{}, link{}, 1)
		received := make(chan error, 1)
		go func() { received <- Receive(b, out) }()

		time.Sleep(time.Hour)
		if err := Send(a, b.addr, in); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if err := <-received; err != nil {
			t.Fatalf("Receive: %v", err)
		}
	})
}

// outageConn drops everything written during a time interval.
type outageConn struct {
	*lossyConn
	from, until time.Time
}

func (c *outageConn) WriteTo(buf []byte, addr net.Addr) (int, error) {
	if now := time.Now(); !now.Before(c.from) && now.Before(c.until) {
		return len(buf), nil
	}
	return c.lossyConn.WriteTo(buf, addr)
}

func testFiles(t *testing.T, size int) (in, out *os.File, content []byte) {
	t.Helper()
	content = make([]byte, size)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range content {
		content[i] = byte(rng.Uint32())
	}
	dir := t.TempDir()
	inPath := filepath.Join(dir, "in")
	if err := os.WriteFile(inPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(inPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { in.Close() })
	out, err = os.Create(filepath.Join(dir, "out"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { out.Close() })
	return in, out, content
}
