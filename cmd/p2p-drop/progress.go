package main

import (
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"p2p-drop/internal/rudp"
)

type progressBar struct {
	started, lastDraw time.Time
	interactive       bool
	rows              int
}

func (bar *progressBar) update(p rudp.Progress) {
	now := time.Now()
	if bar.started.IsZero() {
		bar.started = now
		info, err := os.Stdout.Stat()
		bar.interactive = err == nil && info.Mode()&os.ModeCharDevice != 0 && os.Getenv("TERM") != "dumb"
	}

	// Throttle terminal writes on fast links. Logs only need the final snapshot.
	if p.Bytes < p.Total && (!bar.interactive || now.Sub(bar.lastDraw) < 100*time.Millisecond) {
		return
	}
	bar.lastDraw = now
	lines := progressLines(p, now.Sub(bar.started), bar.interactive && os.Getenv("NO_COLOR") == "")
	if !bar.interactive {
		fmt.Println(strings.Join(lines, "\n"))
		return
	}

	// Redraw the same rows, clearing the tail of each previous line.
	var frame strings.Builder
	if bar.rows > 0 {
		fmt.Fprintf(&frame, "\033[%dF", bar.rows)
	}
	for _, line := range lines {
		frame.WriteString(line + "\033[K\n")
	}
	fmt.Print(frame.String())
	bar.rows = len(lines)
}

func progressLines(p rudp.Progress, elapsed time.Duration, color bool) []string {
	const width = 28
	// Truncate to tenths so a missing last byte cannot show as 100%.
	tenths := 1000
	if p.Total > 0 {
		tenths = int(p.Bytes * 1000 / p.Total)
	}
	filled := tenths * width / 1000
	bar := strings.Repeat("█", filled)
	if color {
		bar = "\033[36m" + bar + "\033[0m"
	}
	bar += strings.Repeat("░", width-filled)

	speed, eta := "—", "—"
	if p.Bytes > 0 && elapsed > 0 {
		rate := float64(p.Bytes) / elapsed.Seconds()
		speed = formatBytes(rate) + "/s"
		remaining := math.Ceil(float64(p.Total-p.Bytes) / rate)
		eta = (time.Duration(remaining) * time.Second).String()
	}
	lines := []string{
		fmt.Sprintf("%s  %5.1f%%", bar, float64(tenths)/10),
		fmt.Sprintf("%s / %s", formatBytes(float64(p.Bytes)), formatBytes(float64(p.Total))),
		fmt.Sprintf("Avg %s   ETA %s", speed, eta),
	}
	if p.Window > 0 {
		rtt := "—"
		if p.RTT > 0 {
			rtt = p.RTT.Round(time.Microsecond).String()
		}
		lines = append(lines, fmt.Sprintf("RTT %s  Window %d  Retransmits %d", rtt, p.Window, p.Retransmits))
	}
	return lines
}

func formatBytes(n float64) string {
	if n < 1024 {
		return fmt.Sprintf("%.0f B", n)
	}
	units := [...]string{"KiB", "MiB", "GiB", "TiB"}
	n /= 1024
	i := 0
	for n >= 1024 && i < len(units)-1 {
		n /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", n, units[i])
}
