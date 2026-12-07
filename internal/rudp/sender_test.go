package rudp

import "testing"

func TestCongestionWindowGrowsWithNewConfirmations(t *testing.T) {
	window := congestionWindow{size: initialWindowSize}
	window.onAck(0, 3)
	window.onAck(3, 0) // A duplicate ACK confirms zero new chunks.
	if window.size != 4 {
		t.Fatalf("window size = %d, want 4 before the fourth confirmation", window.size)
	}

	window.onAck(3, 1)
	if window.size != 5 || window.confirmed != 0 {
		t.Fatalf("window = %+v after four confirmations, want size 5 and no credit", window)
	}

	window.size = maxWindowSize - 1
	window.onAck(4, maxWindowSize)
	if window.size != maxWindowSize {
		t.Fatalf("window size = %d, want limit %d", window.size, maxWindowSize)
	}
}

func TestCongestionWindowReducesOncePerLossEpisode(t *testing.T) {
	window := congestionWindow{size: 8, confirmed: 7}
	window.onTimeout(3, 11)
	if window.size != 4 || window.confirmed != 0 {
		t.Fatalf("window = %+v after timeout, want size 4 and no credit", window)
	}

	window.onTimeout(4, 11)
	window.onAck(4, 4)
	if window.size != 4 || window.confirmed != 0 {
		t.Fatalf("window changed during recovery: %+v", window)
	}

	window.onAck(11, 4)
	if window.size != 5 {
		t.Fatalf("window size = %d, want 5 after recovery", window.size)
	}

	window.onTimeout(11, 16)
	window.onTimeout(16, 18)
	if window.size != minWindowSize {
		t.Fatalf("window size = %d, want minimum %d", window.size, minWindowSize)
	}
}
