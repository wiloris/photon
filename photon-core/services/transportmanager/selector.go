package transportmanager

import "time"

type path struct {
	transport Transport
	family    Family
}

type selector struct {
	stats      map[path]Quality
	preferred  path
	challenger path
	streak     int
	lostAt     time.Time
}

func (s *selector) record(key path, elapsed, recovery time.Duration, phases [phaseCount]time.Duration, success, timeout bool) {
	q, seen := s.stats[key]
	q.Samples++
	for i, value := range phases {
		if value != 0 {
			q.PhaseLatency[i] = blend(q.PhaseLatency[i], value)
		}
	}
	if success {
		q.Success += (1 - q.Success) / 5
		q.Latency = blend(q.Latency, elapsed)
		if recovery > 0 {
			q.Recovery = blend(q.Recovery, recovery)
		}
	} else {
		q.Success *= .8
	}
	if timeout {
		q.Timeout += (1 - q.Timeout) / 5
	} else {
		q.Timeout *= .8
	}
	if !seen && success {
		q.Success = 1
	}
	s.stats[key] = q
	if s.preferred == (path{}) && success {
		s.preferred = key
	}
	if key == s.preferred {
		return
	}
	base := s.stats[s.preferred]
	if !success || q.Samples < 3 || cost(q) >= cost(base)*.8 {
		if s.challenger == key {
			s.streak = 0
		}
		return
	}
	if s.challenger != key {
		s.challenger, s.streak = key, 0
	}
	s.streak++
	if s.streak >= 3 {
		s.preferred, s.streak = key, 0
	}
}

func cost(q Quality) float64 {
	return float64(q.Latency+q.Recovery/4) + float64(time.Second)*(1-q.Success+q.Timeout)
}

func blend(old, next time.Duration) time.Duration {
	if old == 0 {
		return next
	}
	// Cap the effect of one latency outlier.
	next = min(next, 3*old)
	return old + (next-old)/5
}
