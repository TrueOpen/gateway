package handraise

import (
	"errors"
	"testing"
)

// Every refusal of the batch names its kind; an error that is not a verdict on the handraise names
// none.
func TestRefusalsNameTheirKind(t *testing.T) {
	want := map[string]string{
		"nil":                         "MALFORMED",
		"schema version":              "MALFORMED",
		"wrong chain":                 "MALFORMED",
		"other builder":               "MALFORMED",
		"other operator":              "MALFORMED",
		"expiry before issue":         "MALFORMED",
		"no authorization nonce":      "MALFORMED",
		"slots without profiles":      "MALFORMED",
		"unsorted profiles":           "MALFORMED",
		"short signature":             "MALFORMED",
		"bad model id":                "MALFORMED",
		"expired":                     "EXPIRED",
		"ahead, held":                 "AHEAD_OF_CHAIN",
		"ahead, too far to hold":      "AHEAD_OF_CHAIN",
		"replayed order":              "NOT_NEWER",
		"re-signed too fast":          "RESIGN_TOO_FAST",
		"no service key":              "KEY_UNUSABLE",
		"old authorization nonce":     "KEY_NOT_CURRENT",
		"forged signature":            "BAD_SIGNATURE",
		"not in the pool":             "NOT_POOL_MEMBER",
		"bad pool row":                "BAD_POOL_ROW",
		"locked to the Verifier role": "VERIFIER_LOCKED",
		"no fresh support":            "NO_FRESH_SUPPORT",
	}
	verdicts(t, func(name string, err error) {
		reason := ""
		var kind interface{ ReasonCode() string }
		if errors.As(err, &kind) {
			reason = kind.ReasonCode()
		}
		if reason != want[name] {
			t.Errorf("%s: reason %q, want %q (error: %v)", name, reason, want[name], err)
		}
		delete(want, name)
	})
	if len(want) != 0 {
		t.Errorf("not in the batch: %v", want)
	}
}
