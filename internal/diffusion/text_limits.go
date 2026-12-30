package diffusion

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Limits on the text of an order, checked before dispatch on top of the input form.
// Keep in step with the shared order text cases (testdata/order_text_v1.json).
const (
	maxPromptChars         = 4000
	maxNegativePromptChars = 2000
	// Of either prompt, in UTF-8.
	maxPromptBytes = 8000

	// maxPromptWeight is provisional: above what prompts use, until the weights the registered engine
	// takes have been measured.
	maxPromptWeight    = 10.0
	pairWeight         = 1.1 // of a pair of parentheses that gives no weight
	embeddingReference = "embedding:"
)

var (
	// escapedParentheses are text, not grouping: any letter stands for them.
	escapedParentheses = strings.NewReplacer(`\)`, "x", `\(`, "x")
	// groupWeight is the weight of a group, after its last colon.
	groupWeight = regexp.MustCompile(`:([^:()]*)\)`)
	// weightNumber is a weight, plainWeight one written with a sign, digits and a point only.
	weightNumber = regexp.MustCompile(`^[+-]?(?:[nN][aA][nN]|[iI][nN][fF](?:[iI][nN][iI][tT][yY])?|` +
		`(?:\p{Nd}[\p{Nd}_]*\.?[\p{Nd}_]*|\.\p{Nd}[\p{Nd}_]*)(?:[eE][+-]?\p{Nd}[\p{Nd}_]*)?)$`)
	plainWeight = regexp.MustCompile(`^[+-]?[0-9]*\.?[0-9]*$`)
)

func isBlank(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }

// blankText reports a text of white space and control characters only.
func blankText(s string) bool { return strings.TrimFunc(s, isBlank) == "" }

// unsupportedVideoText says what a video prompt holds that orders do not take, or "".
func unsupportedVideoText(s string) string {
	if strings.Contains(s, embeddingReference) {
		return "names an embedding"
	}
	if !weightsInRange(escapedParentheses.Replace(s)) {
		return "gives a text a weight above 10"
	}
	return ""
}

// weightsInRange reports whether no part of s can get a weight above maxPromptWeight. The weight a
// group gives replaces the one around it, and every other pair of parentheses multiplies by
// pairWeight. So nothing gets more than the largest weight given, times pairWeight for each other pair
// at the deepest place. The two are taken over the whole text, wherever they stand: a text with a high
// weight in one place and deep parentheses in another can be refused though no part gets above the limit.
func weightsInRange(s string) bool {
	weight := pairWeight
	for _, m := range groupWeight.FindAllStringSubmatch(s, -1) {
		w := strings.TrimFunc(m[1], isBlank)
		if !weightNumber.MatchString(w) {
			continue
		}
		v, err := strconv.ParseFloat(w, 64)
		if err != nil || !plainWeight.MatchString(w) {
			return false
		}
		weight = max(weight, math.Abs(v))
	}
	depth, deepest := 0, 0
	for _, r := range s {
		switch r {
		case '(':
			depth++
			deepest = max(deepest, depth)
		case ')':
			depth = max(depth-1, 0)
		}
	}
	for ; deepest > 1 && weight <= maxPromptWeight; deepest-- {
		weight *= pairWeight
	}
	return weight <= maxPromptWeight
}

// InputPromptUnsupported refuses prompt syntax video orders do not take.
const InputPromptUnsupported = "prompt_unsupported"

// CheckText refuses an image or video order whose text is outside the limits.
func (o OrderInput) CheckText(video bool) error {
	if len(o.Prompt) > maxPromptBytes || utf8.RuneCountInString(o.Prompt) > maxPromptChars {
		return &InputError{Code: "prompt_too_long", Detail: "prompt must hold at most 4000 characters and 8000 bytes in UTF-8"}
	}
	if len(o.NegativePrompt) > maxPromptBytes || utf8.RuneCountInString(o.NegativePrompt) > maxNegativePromptChars {
		return &InputError{Code: "negative_prompt_too_long", Detail: "negative_prompt must hold at most 2000 characters and 8000 bytes in UTF-8"}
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
