package rendezvous

import (
	"net/netip"
	"time"
)

const (
	requestRate  = 20  // Sustained requests per second from one client network.
	requestBurst = 40  // A waiting receiver needs one per second.
	maxBuckets   = 1e5 // Bounds memory if source addresses are spoofed.
)

// rateLimiter keeps a token bucket per client network. Many clients can share
// one address behind a carrier NAT, so the limit is far above a single client.
type rateLimiter struct {
	buckets map[netip.Addr]bucket
}

type bucket struct {
	tokens  float64
	updated time.Time
}

func (b bucket) refilled(now time.Time) float64 {
	return min(requestBurst, b.tokens+now.Sub(b.updated).Seconds()*requestRate)
}

func (l *rateLimiter) allow(addr netip.Addr, now time.Time) bool {
	key := limitKey(addr)
	b, exists := l.buckets[key]
	if !exists {
		if len(l.buckets) >= maxBuckets {
			return false
		}
		if l.buckets == nil {
			l.buckets = make(map[netip.Addr]bucket)
		}
		b = bucket{tokens: requestBurst, updated: now}
	}
	b.tokens, b.updated = b.refilled(now), now
	allowed := b.tokens >= 1
	if allowed {
		b.tokens--
	}
	l.buckets[key] = b
	return allowed
}

// sweep forgets full buckets, because a new one would start the same way.
func (l *rateLimiter) sweep(now time.Time) {
	for key, b := range l.buckets {
		if b.refilled(now) >= requestBurst {
			delete(l.buckets, key)
		}
	}
}

// limitKey groups IPv6 clients by /64, since one host can use all of it.
func limitKey(addr netip.Addr) netip.Addr {
	if addr.Is4() {
		return addr
	}
	prefix, err := addr.Prefix(64)
	if err != nil {
		return addr
	}
	return prefix.Addr()
}
