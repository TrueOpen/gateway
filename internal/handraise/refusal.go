package handraise

// refusal is one kind of refused handraise. It reads as the stream error code it belongs to and
// matches that code with errors.Is, so callers judge a refusal exactly as they judge the code; the
// reason only names the kind for the log. A reason is a fixed word: it never holds a value from the
// message or the chain, because it is printed where error texts are withheld.
type refusal struct {
	text   string
	reason string
	code   error // the stream error code this kind belongs to; nil for a code of its own
}

func refusalOf(code error, reason string) error {
	return &refusal{text: code.Error(), reason: reason, code: code}
}

func (e *refusal) Error() string { return e.text }

func (e *refusal) Unwrap() error { return e.code }

// ReasonCode names the kind of refusal.
func (e *refusal) ReasonCode() string { return e.reason }

// The kinds of ErrInvalid and ErrNotEligible.
var (
	errMalformed     = refusalOf(ErrInvalid, "MALFORMED")
	errExpired       = refusalOf(ErrInvalid, "EXPIRED")
	errNotNewer      = refusalOf(ErrInvalid, "NOT_NEWER")
	errResignTooFast = refusalOf(ErrInvalid, "RESIGN_TOO_FAST")
	errKeyUnusable   = refusalOf(ErrInvalid, "KEY_UNUSABLE")
	errKeyNotCurrent = refusalOf(ErrInvalid, "KEY_NOT_CURRENT")
	errBadSignature  = refusalOf(ErrInvalid, "BAD_SIGNATURE")

	errNotPoolMember  = refusalOf(ErrNotEligible, "NOT_POOL_MEMBER")
	errBadPoolRow     = refusalOf(ErrNotEligible, "BAD_POOL_ROW")
	errVerifierLocked = refusalOf(ErrNotEligible, "VERIFIER_LOCKED")
	errNoFreshSupport = refusalOf(ErrNotEligible, "NO_FRESH_SUPPORT")
)
