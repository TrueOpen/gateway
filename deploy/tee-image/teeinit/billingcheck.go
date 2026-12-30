package main

import "strconv"

// The optional attribute trueopen-billing-check turns the billing check of nexus on or off: "on" or
// "off". For a speech order nexus then measures the length of the delivered audio itself; without
// it, the chain has every speech order audited. It is read once, when the machine starts. Without
// the attribute, or with any other value, the check is off: a wrong value never stops the start.
const (
	billingCheckAttribute = "trueopen-billing-check"
	billingCheckMark      = "@BILLING_CHECK@"
)

// readBillingCheck does not log a refused value, only that there is one.
func readBillingCheck(logf func(format string, args ...any)) bool {
	value, found, err := metadataValue(billingCheckAttribute, 64)
	on := err == nil && value == "on"
	switch {
	case err != nil:
		logf("attribute %s not read, the billing check stays off: %v", billingCheckAttribute, err)
	case found && value != "on" && value != "off":
		logf("attribute %s is neither on nor off, the billing check stays off", billingCheckAttribute)
	}
	if on {
		logf("billing check: on")
	} else {
		logf("billing check: off")
	}
	return on
}

func billingCheckSetting(on bool) string { return strconv.FormatBool(on) }
