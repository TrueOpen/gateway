package diffusion

import (
	"errors"
	"strings"
	"testing"
)

func TestCheckEvaluable(t *testing.T) {
	nested := func(n int) string { return strings.Repeat("(", n) + "dog" + strings.Repeat(")", n) }
	instruct := func(text string) error { return SpeechInput{Text: text}.CheckEvaluable() }
	image := func(prompt string) error { return OrderInput{Prompt: prompt}.CheckEvaluable(false) }
	video := func(prompt, negative string) error {
		return OrderInput{Prompt: prompt, NegativePrompt: negative}.CheckEvaluable(true)
	}
	for name, tc := range map[string]struct {
		err  error
		code string
	}{
		"image prompt":            {image("a dog, (red:1.2)\n"), ""},
		"image blank":             {image(" \t\n"), "prompt_empty"},
		"image wide blank":        {image("\u3000\u00a0"), "prompt_empty"},
		"image control character": {image("\x01"), "prompt_empty"},
		"image takes any syntax":  {image("the word embedding: in a caption " + nested(40)), ""},
		"video prompt":            {video("a dog, (red:1.2)", ""), ""},
		"video blank":             {video(" ", ""), "prompt_empty"},
		"video nesting":           {video(nested(maxPromptNesting), nested(maxPromptNesting)), ""},
		"video deep nesting":      {video(nested(maxPromptNesting+1), ""), InputPromptUnsupported},
		"video deep negative":     {video("a dog", nested(maxPromptNesting+1)), InputPromptUnsupported},
		"video embedding":         {video("a dog, embedding:style", ""), InputPromptUnsupported},
		"video embedding in neg":  {video("a dog", "embedding:style"), InputPromptUnsupported},
		"video siblings":          {video(strings.Repeat("(a) ", 100), ""), ""},
		"speech":                  {instruct("hello"), ""},
		"speech blank":            {instruct(" \n"), "text_empty"},
		"phonemes":                {SpeechInput{Phonemes: "həˈloʊ"}.CheckEvaluable(), ""},
		"phonemes blank":          {SpeechInput{Phonemes: " "}.CheckEvaluable(), "phonemes_empty"},
	} {
		var ie *InputError
		switch {
		case tc.code == "" && tc.err != nil:
			t.Errorf("%s: %v", name, tc.err)
		case tc.code != "" && (!errors.As(tc.err, &ie) || ie.Code != tc.code || !errors.Is(tc.err, ErrInvalidOrder)):
			t.Errorf("%s: got %v, want %s", name, tc.err, tc.code)
		}
	}
}
