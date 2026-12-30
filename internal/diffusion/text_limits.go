package diffusion

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Limits on the text of an order, checked before dispatch on top of the input form.
// Keep in step with the shared order text cases (testdata/order_text_v1.json).
const (
	// In characters, as everywhere else in the service. The registered text encoders make about one
	// token per character at most, so this bounds the bytes and the tokens of a prompt too.
	maxPromptChars         = 4000
	maxNegativePromptChars = 2000

	maxPromptNesting   = 32
	embeddingReference = "embedding:"
)

var (
	// escapedParentheses are text, not grouping: any letter stands for them.
	escapedParentheses = strings.NewReplacer(`\)`, "x", `\(`, "x")
	// groupWeight is the weight of a group, after its last colon.
	groupWeight = regexp.MustCompile(`:([^:()]*)\)`)
	// weightNumber is a weight, weightInRange one below 100.
	weightNumber = regexp.MustCompile(`^[+-]?(?:[nN][aA][nN]|[iI][nN][fF](?:[iI][nN][iI][tT][yY])?|` +
		`(?:\p{Nd}[\p{Nd}_]*\.?[\p{Nd}_]*|\.\p{Nd}[\p{Nd}_]*)(?:[eE][+-]?\p{Nd}[\p{Nd}_]*)?)$`)
	weightInRange = regexp.MustCompile(`^[+-]?\p{Nd}{0,2}(?:\.[\p{Nd}_]*)?$`)
)

func isBlank(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }

// blankText reports a text of white space and control characters only.
func blankText(s string) bool { return strings.TrimFunc(s, isBlank) == "" }

// unsupportedVideoText says what a video prompt holds that orders do not take, or "".
func unsupportedVideoText(s string) string {
	if strings.Contains(s, embeddingReference) {
		return "names an embedding"
	}
	s = escapedParentheses.Replace(s)
	depth := 0
	for _, r := range s {
		switch r {
		case '(':
			if depth++; depth > maxPromptNesting {
				return "nests parentheses too deeply"
			}
		case ')':
			depth = max(depth-1, 0)
		}
	}
	for _, m := range groupWeight.FindAllStringSubmatch(s, -1) {
		if w := strings.TrimFunc(m[1], isBlank); weightNumber.MatchString(w) && !weightInRange.MatchString(w) {
			return "gives a weight of 100 or more in parentheses"
		}
	}
	return ""
}

// InputPromptUnsupported refuses prompt syntax video orders do not take.
const InputPromptUnsupported = "prompt_unsupported"

// CheckText refuses an image or video order whose text is outside the limits.
func (o OrderInput) CheckText(video bool) error {
	if utf8.RuneCountInString(o.Prompt) > maxPromptChars {
		return &InputError{Code: "prompt_too_long", Detail: "prompt must hold at most 4000 characters"}
	}
	if utf8.RuneCountInString(o.NegativePrompt) > maxNegativePromptChars {
		return &InputError{Code: "negative_prompt_too_long", Detail: "negative_prompt must hold at most 2000 characters"}
	}
	if blankText(o.Prompt) {
		return &InputError{Code: "prompt_empty", Detail: "prompt must hold visible text"}
	}
	if !video {
		return nil
	}
	if why := unsupportedVideoText(o.Prompt); why != "" {
		return &InputError{Code: InputPromptUnsupported, Detail: "prompt " + why + ", which orders do not take"}
	}
	if why := unsupportedVideoText(o.NegativePrompt); why != "" {
		return &InputError{Code: InputPromptUnsupported, Detail: "negative_prompt " + why + ", which orders do not take"}
	}
	return nil
}

// CheckText refuses a speech order whose text is outside the limits.
func (s SpeechInput) CheckText() error {
	if s.Phonemes != "" {
		if blankText(s.Phonemes) {
			return &InputError{Code: "phonemes_empty", Detail: "phonemes must hold visible text"}
		}
		return nil
	}
	if blankText(s.Text) {
		return &InputError{Code: "text_empty", Detail: "text must hold visible text"}
	}
	return nil
}
