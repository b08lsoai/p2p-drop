package rudp

import (
	"testing"
	"time"
)

func TestRTTEstimator(t *testing.T) {
	const ms = time.Millisecond
	e := newRTTEstimator()
	if e.rto != initialRTO {
		t.Fatalf("initial RTO = %v, want %v", e.rto, initialRTO)
	}

	e.observe(100 * ms)
	if e.srtt != 100*ms || e.rttvar != 50*ms || e.rto != 300*ms {
		t.Fatalf("after the first sample: %+v", e)
	}
	e.observe(180 * ms) // rttvar = (3*50+80)/4, srtt = (7*100+180)/8.
	if e.srtt != 110*ms || e.rttvar != 57500*time.Microsecond || e.rto != 340*ms {
		t.Fatalf("after the second sample: %+v", e)
	}

	e.backOff()
	if e.rto != 680*ms {
		t.Fatalf("RTO after backoff = %v, want 680ms", e.rto)
	}
	for range 10 {
		e.backOff()
	}
	if e.rto != maxRTO {
		t.Fatalf("RTO = %v, want the %v limit", e.rto, maxRTO)
	}
	e.observe(110 * ms)
	if e.rto >= 340*ms {
		t.Fatalf("a new sample did not cancel the backoff: %v", e.rto)
	}
	for range 50 {
		e.observe(ms)
	}
	if e.rto != minRTO {
		t.Fatalf("RTO = %v, want the %v floor", e.rto, minRTO)
	}
}
