package config

import (
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	sharedv1 "github.com/TrueOpen/nexus/gen/trueopen/shared/v1"
)

// CheckSenderConfig sends the check orders of the chain's admission check from this Builder: one
// real order, paid by dispatch.admission_check_account, to each Worker that waits for its check.
//
// The account opens and funds a session with this Builder and registers the key of KeyFile on it,
// with a spend cap and an expiry height, as any user does. This Builder never holds the key of the
// account itself: whoever takes this file can spend no more than the cap.
type CheckSenderConfig struct {
	Enabled bool `yaml:"enabled"`
	// SessionID is the session, 0x followed by 64 lowercase hex characters.
	SessionID string `yaml:"session_id"`
	// KeyFile is the session key, a keystore written by `keys export`; PasswordFile holds its
	// passphrase. The address to register is logged at the start.
	KeyFile      string `yaml:"key_file"`
	PasswordFile string `yaml:"password_file"`
	// Interval is the time between two looks at who waits (default 30s).
	Interval time.Duration `yaml:"interval"`
	// MaxOrdersPerNodePerDay is how many check orders one operator gets in a UTC day, all models
	// together (default 10). One that used them up waits for the next day.
	MaxOrdersPerNodePerDay uint32 `yaml:"max_orders_per_node_per_day"`
	// MinBalance stops the check orders, with an alert, while the session has less than this to
	// spend, in atomic units of the business denom. They also stop below the max_fee of the order.
	// Other orders are not affected.
	MinBalance uint64 `yaml:"min_balance"`
	// Orders has one order for each model that Workers are checked for.
	Orders []CheckOrderConfig `yaml:"orders"`
}

// CheckOrderConfig is the check order of one model.
type CheckOrderConfig struct {
	ModelID        string `yaml:"model_id"` // 64 lowercase hex characters
	ProfileVersion uint32 `yaml:"profile_version"`
	// TaskType is TEXT_GENERATION, CHAT, IMAGE_GENERATION, VIDEO_GENERATION or SPEECH_GENERATION.
	TaskType string `yaml:"task_type"`
	// InputFile is the input as a user would sign it. Every "{{random}}" in it becomes 16 random hex
	// characters and every "{{seed}}" a random whole number, new for each order; it needs one of
	// them, or a Worker could answer from an earlier result.
	InputFile string `yaml:"input_file"`
	MediaType string `yaml:"media_type"` // default application/json
	// MaxOutputTokens is the work units for an image, video or speech model.
	MaxOutputTokens uint64 `yaml:"max_output_tokens"`
	PriceBid        uint64 `yaml:"price_bid"` // atomic units per million tokens or work units
	MaxFee          uint64 `yaml:"max_fee"`   // atomic units, of one order
}

func defaultCheckSender() CheckSenderConfig {
	return CheckSenderConfig{Interval: 30 * time.Second, MaxOrdersPerNodePerDay: 10}
}

var checkOrderTaskTypes = []string{"TEXT_GENERATION", "CHAT", "IMAGE_GENERATION", "VIDEO_GENERATION", "SPEECH_GENERATION"}

// Type is the task type of the order.
func (o CheckOrderConfig) Type() sharedv1.TaskType {
	return sharedv1.TaskType(sharedv1.TaskType_value["TASK_TYPE_"+o.TaskType])
}

// ValidateCheckSender checks check_sender with the dispatch account it needs.
func (c Config) ValidateCheckSender() error {
	s := c.CheckSender
	if !s.Enabled {
		return nil
	}
	hash := func(v string) bool {
		_, err := hex.DecodeString(v)
		return err == nil && len(v) == 64 && strings.ToLower(v) == v
	}
	switch {
	case c.Dispatch.AdmissionCheckAccount == "":
		return fmt.Errorf("check_sender needs dispatch.admission_check_account, the account that pays")
	case !strings.HasPrefix(s.SessionID, "0x") || !hash(strings.TrimPrefix(s.SessionID, "0x")):
		return fmt.Errorf("check_sender.session_id must be 0x followed by 64 lowercase hex characters")
	case s.KeyFile == "" || s.PasswordFile == "":
		return fmt.Errorf("check_sender needs key_file and password_file")
	case s.Interval < time.Second:
		return fmt.Errorf("check_sender.interval must be at least 1s")
	case s.MaxOrdersPerNodePerDay == 0:
		return fmt.Errorf("check_sender.max_orders_per_node_per_day must be positive")
	case len(s.Orders) == 0:
		return fmt.Errorf("check_sender.orders is empty")
	}
	models := map[string]bool{}
	for i, o := range s.Orders {
		at := fmt.Sprintf("check_sender.orders[%d]", i)
		switch {
		case !hash(o.ModelID):
			return fmt.Errorf("%s.model_id must be 64 lowercase hex characters", at)
		case models[o.ModelID]:
			return fmt.Errorf("%s: a second order of the model", at)
		case o.ProfileVersion == 0:
			return fmt.Errorf("%s.profile_version is required", at)
		case !slices.Contains(checkOrderTaskTypes, o.TaskType):
			return fmt.Errorf("%s.task_type must be one of %s", at, strings.Join(checkOrderTaskTypes, ", "))
		case o.InputFile == "":
			return fmt.Errorf("%s.input_file is required", at)
		case o.MaxOutputTokens == 0 || o.MaxOutputTokens > 1<<32 || o.PriceBid == 0 || o.PriceBid > 1<<31:
			return fmt.Errorf("%s: max_output_tokens and price_bid must be positive and in range", at)
		case o.MaxOutputTokens*o.PriceBid < 1_000_000:
			return fmt.Errorf("%s: max_output_tokens x price_bid / 1000000 is 0, and the chain refuses an order of no value", at)
		case o.MaxFee < o.MaxOutputTokens*o.PriceBid/1_000_000:
			return fmt.Errorf("%s.max_fee is below max_output_tokens x price_bid / 1000000", at)
		}
		models[o.ModelID] = true
	}
	return nil
}
