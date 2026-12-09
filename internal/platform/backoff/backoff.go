package backoff

import "time"

// Delay applies whole-millisecond full jitter to the capped exponential
// delay. The supplied sampler draws a uniform integer in [0, upperExclusive).
func Delay(baseMS, capMS int64, failureCount int, sample func(upperExclusive int64) int64) time.Duration {
	nominalMS := baseMS
	for failureCount > 1 && nominalMS < capMS {
		if nominalMS > capMS/2 {
			nominalMS = capMS
			break
		}
		nominalMS *= 2
		failureCount--
	}
	return time.Duration(sample(nominalMS+1)) * time.Millisecond
}
