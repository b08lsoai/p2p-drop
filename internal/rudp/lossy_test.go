package rudp

import (
	"math/rand/v2"
	"net"
	"os"
	"time"
)

// packetGap separates datagrams sent at the same instant, as a real link would.
// Without it their delivery timers fire together, in random order.
const packetGap = time.Microsecond

// link describes one direction of a simulated network path.
type link struct {
	loss      float64       // Probability of dropping a datagram.
	duplicate float64       // Probability of delivering a datagram twice.
	delay     time.Duration // One-way delay.
	jitter    time.Duration // Extra random delay, which also reorders datagrams.
	cutAfter  int           // Drop everything after this many sends; 0 disables it.
}

type datagram struct {
	from net.Addr
	body []byte
}

// lossyConn is one end of an in-memory UDP path with configurable faults.
// It uses only channels and timers, so inside a synctest bubble transfers run
// on virtual time. One goroutine must own reads and deadlines, as in this package.
type lossyConn struct {
	net.PacketConn // Panics on methods the protocol does not use.

	addr     *net.UDPAddr
	peer     *lossyConn
	link     link // Faults applied to datagrams sent from this end.
	rng      *rand.Rand
	sent     int
	lastSlot time.Time // When the link finished sending the latest datagram.
	incoming chan datagram
	deadline time.Time
}

func newLossyPair(aToB, bToA link, seed uint64) (a, b *lossyConn) {
	newEnd := func(port int, l link) *lossyConn {
		return &lossyConn{
			addr:     &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port},
			link:     l,
			rng:      rand.New(rand.NewPCG(seed, uint64(port))),
			incoming: make(chan datagram, 1024),
		}
	}
	a, b = newEnd(8001, aToB), newEnd(8002, bToA)
	a.peer, b.peer = b, a
	return a, b
}

func (c *lossyConn) WriteTo(buf []byte, _ net.Addr) (int, error) {
	c.sent++
	if c.link.cutAfter > 0 && c.sent > c.link.cutAfter || c.rng.Float64() < c.link.loss {
		return len(buf), nil // UDP does not report lost datagrams.
	}
	copies := 1
	if c.rng.Float64() < c.link.duplicate {
		copies = 2
	}
	d := datagram{from: c.addr, body: append([]byte(nil), buf...)}
	for range copies {
		slot := time.Now()
		if next := c.lastSlot.Add(packetGap); next.After(slot) {
			slot = next
		}
		c.lastSlot = slot
		delay := time.Until(slot) + c.link.delay
		if c.link.jitter > 0 {
			delay += time.Duration(c.rng.Int64N(int64(c.link.jitter)))
		}
		if delay == 0 {
			c.peer.deliver(d)
		} else {
			time.AfterFunc(delay, func() { c.peer.deliver(d) })
		}
	}
	return len(buf), nil
}

// deliver drops the datagram when the queue is full, like a socket buffer.
func (c *lossyConn) deliver(d datagram) {
	select {
	case c.incoming <- d:
	default:
	}
}

func (c *lossyConn) ReadFrom(buf []byte) (int, net.Addr, error) {
	var expired <-chan time.Time
	if !c.deadline.IsZero() {
		wait := time.Until(c.deadline)
		if wait <= 0 {
			return 0, nil, os.ErrDeadlineExceeded
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}
	select {
	case d := <-c.incoming:
		return copy(buf, d.body), d.from, nil
	case <-expired:
		return 0, nil, os.ErrDeadlineExceeded
	}
}

func (c *lossyConn) SetReadDeadline(deadline time.Time) error {
	c.deadline = deadline
	return nil
}
