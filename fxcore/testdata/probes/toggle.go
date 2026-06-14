package probes

import (
	"context"
	"sync"

	"github.com/ankorstore/yokai/healthcheck"
)

type ToggleProbe struct {
	mu      sync.Mutex
	success bool
	message string
}

func NewToggleProbe() *ToggleProbe {
	return &ToggleProbe{
		success: true,
		message: "ready",
	}
}

func (p *ToggleProbe) Name() string {
	return "toggleProbe"
}

func (p *ToggleProbe) Check(ctx context.Context) *healthcheck.CheckerProbeResult {
	p.mu.Lock()
	defer p.mu.Unlock()

	return healthcheck.NewCheckerProbeResult(p.success, p.message)
}

func (p *ToggleProbe) SetSuccess(success bool, message string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.success = success
	p.message = message
}
