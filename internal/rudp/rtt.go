package rudp

import "time"

const (
	initialRTO = time.Second // RFC 6298 value used before the first sample.
	minRTO     = 200 * time.Millisecond
	maxRTO     = 2 * time.Second // Leaves several probes within idleTimeout.
)

// rttEstimator computes the retransmission timeout as described in RFC 6298.
type rttEstimator struct {
	srtt   time.Duration // Smoothed RTT; zero until the first sample.
	rttvar time.Duration // Smoothed deviation from srtt.
	rto    time.Duration
}

func newRTTEstimator() rttEstimator {
	return rttEstimator{rto: initialRTO}
}

// observe adds an RTT sample and cancels any backoff. By Karn's algorithm the
// caller must not pass samples of retransmitted packets, because their ACK may
// belong to either copy.
func (e *rttEstimator) observe(rtt time.Duration) {
	if e.srtt == 0 {
		e.srtt = max(rtt, 1) // Zero would look like a missing sample.
		e.rttvar = rtt / 2
	} else {
		e.rttvar = (3*e.rttvar + (e.srtt - rtt).Abs()) / 4
		e.srtt = max((7*e.srtt+rtt)/8, 1)
	}
	e.rto = min(max(e.srtt+4*e.rttvar, minRTO), maxRTO)
}

// backOff doubles the timeout. It stays doubled until the next valid sample.
func (e *rttEstimator) backOff() {
	e.rto = min(2*e.rto, maxRTO)
}
