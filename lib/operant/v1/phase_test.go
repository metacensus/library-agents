package operant

import (
	"maps"
	"sync"

	"go.temporal.io/sdk/client"
)

// phaseGauge is a metrics handler that records what the phase gauge reports
// and leaves every other metric to the no-op handler.
type phaseGauge struct {
	client.MetricsHandler
	tags map[string]string
	rec  *phaseRecord
}

type phaseRecord struct {
	mu sync.Mutex
	// in is each phase the gauge was set to 1 for, and last the value each phase holds.
	in   []string
	last map[string]float64
}

func newPhaseGauge() *phaseGauge {
	return &phaseGauge{MetricsHandler: client.MetricsNopHandler, rec: &phaseRecord{last: map[string]float64{}}}
}

func (g *phaseGauge) WithTags(tags map[string]string) client.MetricsHandler {
	merged := maps.Clone(g.tags)
	if merged == nil {
		merged = map[string]string{}
	}
	maps.Copy(merged, tags)
	return &phaseGauge{MetricsHandler: g.MetricsHandler, tags: merged, rec: g.rec}
}

func (g *phaseGauge) Gauge(name string) client.MetricsGauge {
	if name != PhaseMetric {
		return g.MetricsHandler.Gauge(name)
	}
	return phaseSetter{g}
}

type phaseSetter struct{ g *phaseGauge }

func (s phaseSetter) Update(v float64) {
	s.g.rec.mu.Lock()
	defer s.g.rec.mu.Unlock()
	phase := s.g.tags[PhaseTag]
	s.g.rec.last[phase] = v
	if v == 1 {
		s.g.rec.in = append(s.g.rec.in, phase)
	}
}

// ended is whether every phase the gauge reported holds 0.
func (g *phaseGauge) ended() bool {
	g.rec.mu.Lock()
	defer g.rec.mu.Unlock()
	for _, v := range g.rec.last {
		if v != 0 {
			return false
		}
	}
	return true
}
