package main

import (
	"context"
	"log/slog"
	"strings"
	"time"
)

func (p *proxyServer) skipWake(path string) bool {
	for prefix := range strings.SplitSeq(p.noWake, ",") {
		prefix = strings.TrimSpace(prefix)
		if prefix != "" && strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

func (p *proxyServer) sendWake() {
	if err := p.sendPacket(*flagMac); err != nil {
		slog.Warn("failed to send magic WoL packet", "error", err)
	}
}

// All waiters receive the ready signal, but only one receives each ticker
// event. No background sender needs to outlive the requests.
type wakeCycle struct {
	ready   chan struct{}
	ticker  *time.Ticker
	waiters int
}

func (p *proxyServer) waitForWake(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(*flagTimeout)*time.Second)
	defer cancel()

	p.statusMutex.Lock()
	if p.status == ready {
		p.statusMutex.Unlock()
		return nil
	}
	first := p.wake == nil
	if first {
		p.wake = &wakeCycle{ready: make(chan struct{})}
		if p.wakeInterval > 0 {
			p.wake.ticker = time.NewTicker(p.wakeInterval)
		}
	}
	cycle := p.wake
	cycle.waiters++
	p.statusMutex.Unlock()
	defer p.leaveWake(cycle)

	var retry <-chan time.Time
	if cycle.ticker != nil {
		retry = cycle.ticker.C
	}
	if first {
		p.beginWake()
		slog.Info("upstream not ready, sending magic packet")
	}
	send := first
	for {
		if send {
			p.statusMutex.RLock()
			active := p.wake == cycle
			p.statusMutex.RUnlock()
			if active && ctx.Err() == nil {
				p.sendWake()
			}
		}
		select {
		case <-cycle.ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-retry:
			send = true
		}
	}
}

func (p *proxyServer) leaveWake(cycle *wakeCycle) {
	p.statusMutex.Lock()
	defer p.statusMutex.Unlock()
	cycle.waiters--
	if cycle.waiters == 0 {
		if cycle.ticker != nil {
			cycle.ticker.Stop()
		}
		if p.wake == cycle {
			p.wake = nil
		}
	}
}
