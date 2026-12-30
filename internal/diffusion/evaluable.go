package diffusion

import (
	"strings"
	"unicode"
)

// Limits on the text of an order that are checked before dispatch, on top of the input form: what
// the registered engines take. They are simpler and stricter than an engine's own prompt parser.
// The node and the engine service hold the same limits, so a change is made in all of them.
const (
	// InputPromptUnsupported refuses prompt syntax on-chain video orders do not take.
	InputPromptUnsupported = "prompt_unsupported"

	maxPromptNesting   = 32
	embeddingReference = "embedding:"
)

// CheckEvaluable refuses an image or video order whose text the engines do not take.
func (o OrderInput) CheckEvaluable(video bool) error {
	if blankText(o.Prompt) {
		return &InputError{Code: "prompt_empty", Detail: "prompt must hold visible text"}
	}
	if !video {
		return nil
	}
	for _, m := range []struct{ name, text string }{{"prompt", o.Prompt}, {"negative_prompt", o.NegativePrompt}} {
		if strings.Contains(m.text, embeddingReference) {
			return &InputError{Code: InputPromptUnsupported, Detail: m.name + " must not name an embedding: on-chain orders take none"}
		}
		if promptNesting(m.text) > maxPromptNesting {
			return &InputError{Code: InputPromptUnsupported, Detail: m.name + " nests parentheses too deeply"}
		}
	}
	return nil
}

// CheckEvaluable refuses a speech order whose text the engines do not take.
func (s SpeechInput) CheckEvaluable() error {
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

// blankText reports a text of white space and control characters only. Languages disagree on which
// control characters are white space, so all of them count.
func blankText(s string) bool {
	return strings.TrimFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) == ""
}

// promptNesting is the deepest level of parentheses, escaped ones included.
func promptNesting(s string) int {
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
	return deepest
}
