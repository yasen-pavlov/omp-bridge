package main

import (
	"errors"
	"time"
)

const heartbeatInterval = 10 * time.Second
const heartbeatExpiry = 35 * time.Second

// Both endpoints use local monotonic time; clocks need not agree. Any valid
// peer frame proves liveness. A silent half-open SSH stream must not retain
// routable proxies or the daemon lock indefinitely.
type heartbeat struct {
	received time.Time
	sent     time.Time
}

func (h *heartbeat) tick(now time.Time) (bool, error) {
	if now.Sub(h.received) >= heartbeatExpiry {
		return false, errors.New("link heartbeat expired; pending deliveries unconfirmed")
	}
	if now.Sub(h.sent) >= heartbeatInterval {
		h.sent = now
		return true, nil
	}
	return false, nil
}
