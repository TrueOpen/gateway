package config

import "testing"

func TestAttestedWindow(t *testing.T) {
	base := defaultDispatch()
	base.OfferInputMaxBytes = 64 << 20
	for name, c := range map[string]struct {
		edit           func(*DispatchConfig)
		rtt, size      uint64
		unmeasured     bool
		answer, accept uint64
	}{
		"default margin":           {rtt: 40, size: 1, answer: 740, accept: 940},
		"no measured RTT":          {unmeasured: true, size: 1, answer: 1000, accept: 1200},
		"never below the ordinary": {rtt: 40, size: 1, edit: func(c *DispatchConfig) { c.AcceptTimeoutMarginMs = 8000 }, answer: 8040, accept: 8240},
		"8 MiB":                    {rtt: 40, size: 8 << 20, answer: 740, accept: 940},
		"above 8 MiB, rate off":    {rtt: 40, size: 8<<20 + 1},
		"above 8 MiB":              {rtt: 40, size: 16 << 20, edit: func(c *DispatchConfig) { c.AttestedLargeInputBytesPerSecond = 16 << 20 }, answer: 1741, accept: 1941},
		"too long":                 {rtt: 40, size: 16 << 20, edit: func(c *DispatchConfig) { c.AttestedLargeInputBytesPerSecond = 1 }},
		"above the read":           {rtt: 40, size: 64<<20 + 1, edit: func(c *DispatchConfig) { c.AttestedLargeInputBytesPerSecond = 1 << 30 }},
		"no margin":                {rtt: 40, size: 1, edit: func(c *DispatchConfig) { c.AttestedAnswerMarginMs = 0 }},
		"no tail":                  {rtt: 40, size: 1, edit: func(c *DispatchConfig) { c.AttestedAcceptTailMs = 0 }},
		"empty input":              {rtt: 40},
	} {
		cfg := base
		if c.edit != nil {
			c.edit(&cfg)
		}
		answer, accept, ok := cfg.AttestedWindowMs(c.rtt, !c.unmeasured, c.size)
		if ok != (c.accept != 0) || ok && (answer != c.answer || accept != c.accept) {
			t.Errorf("%s: %d, %d, %v, want %d, %d", name, answer, accept, ok, c.answer, c.accept)
		}
	}
	for _, edit := range []func(*DispatchConfig){
		func(c *DispatchConfig) { c.AttestedAnswerMarginMs = maxAcceptTimeoutMsByRTTTier + 1 },
		func(c *DispatchConfig) { c.AttestedAcceptTailMs = maxAcceptTimeoutMsByRTTTier + 1 },
	} {
		cfg := defaultDispatch()
		edit(&cfg)
		if cfg.Validate() == nil {
			t.Error("an unusable window was accepted")
		}
	}
}
