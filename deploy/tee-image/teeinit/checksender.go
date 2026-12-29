package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// The optional attribute trueopen-check-sender lets this Builder send the check orders of the
// chain's admission check: the paying account, the session, its key, and one order for each model.
//
// TEST NETWORKS ONLY. An instance attribute is no secret store: it is kept as plain text, and
// everyone who may read the project's metadata reads the session key. So the session must be used
// for nothing else and hold only what a few days of check orders cost. mkimage refuses a template
// with this value for any other chain. There, the key has to reach the machine after the remote
// attestation, or be sealed to it.
const (
	checkSenderAttribute = "trueopen-check-sender"
	checkSenderDir       = ramfsDir + "/check-sender"
	checkSenderMaxBytes  = 64 << 10

	checkAccountMark = "@CHECK_ACCOUNT@"
	checkSenderMark  = "@CHECK_SENDER@"
)

type checkSender struct {
	Account                string       `json:"account"`
	SessionID              string       `json:"session_id"`
	KeyArmor               string       `json:"key_armor"` // as written by `keys export`
	KeyPassword            string       `json:"key_password"`
	MaxOrdersPerNodePerDay uint32       `json:"max_orders_per_node_per_day"`
	MinBalance             uint64       `json:"min_balance"`
	Orders                 []checkOrder `json:"orders"`
}

type checkOrder struct {
	ModelID         string `json:"model_id"`
	ProfileVersion  uint32 `json:"profile_version"`
	TaskType        string `json:"task_type"`
	MediaType       string `json:"media_type"`
	MaxOutputTokens uint64 `json:"max_output_tokens"`
	PriceBid        uint64 `json:"price_bid"`
	MaxFee          uint64 `json:"max_fee"`
	Input           string `json:"input"` // the text of check_sender.orders.input_file
}

// These are the check_sender settings of nexus (internal/config/checksender.go). JSON is YAML too.
type checkSenderConfig struct {
	Enabled                bool               `json:"enabled"`
	SessionID              string             `json:"session_id,omitempty"`
	KeyFile                string             `json:"key_file,omitempty"`
	PasswordFile           string             `json:"password_file,omitempty"`
	MaxOrdersPerNodePerDay uint32             `json:"max_orders_per_node_per_day,omitempty"`
	MinBalance             uint64             `json:"min_balance,omitempty"`
	Orders                 []checkOrderConfig `json:"orders,omitempty"`
}

type checkOrderConfig struct {
	ModelID         string `json:"model_id"`
	ProfileVersion  uint32 `json:"profile_version"`
	TaskType        string `json:"task_type"`
	InputFile       string `json:"input_file"`
	MediaType       string `json:"media_type,omitempty"`
	MaxOutputTokens uint64 `json:"max_output_tokens"`
	PriceBid        uint64 `json:"price_bid"`
	MaxFee          uint64 `json:"max_fee"`
}

var (
	sessionIDPattern = regexp.MustCompile(`^0x[0-9a-f]{64}$`)
	modelIDPattern   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	taskTypePattern  = regexp.MustCompile(`^[A-Z_]{1,40}$`)
	mediaTypePattern = regexp.MustCompile(`^[a-z0-9.+/-]{0,100}$`)
)

// manual: the orders of the account come from outside, and this Builder sends none itself.
func (c *checkSender) manual() bool { return c.SessionID == "" }

// parseCheckSender checks the form; nexus checks the rest and runs without check orders when it
// refuses something. No error repeats a value: errors go to the console.
func parseCheckSender(raw string) (*checkSender, error) {
	if raw == "" {
		return nil, nil
	}
	fault := func(what string) (*checkSender, error) {
		return nil, fmt.Errorf("attribute %s: %s", checkSenderAttribute, what)
	}
	var c checkSender
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&c) != nil || dec.More() {
		return fault("not the expected JSON document")
	}
	if !builderAddressPattern.MatchString(c.Account) {
		return fault("account is not a trueopen1... address")
	}
	// Only the account: its orders are check orders, and somebody else sends them.
	if c.manual() {
		if c.KeyArmor != "" || c.KeyPassword != "" || len(c.Orders) != 0 || c.MaxOrdersPerNodePerDay != 0 || c.MinBalance != 0 {
			return fault("session_id is missing")
		}
		return &c, nil
	}
	switch {
	case !sessionIDPattern.MatchString(c.SessionID):
		return fault("session_id is not 0x and 64 lowercase hex characters")
	case c.KeyArmor == "" || c.KeyPassword == "":
		return fault("key_armor and key_password are required")
	case len(c.Orders) == 0:
		return fault("orders is empty")
	}
	for i, o := range c.Orders {
		if !modelIDPattern.MatchString(o.ModelID) || !taskTypePattern.MatchString(o.TaskType) || !mediaTypePattern.MatchString(o.MediaType) || o.Input == "" {
			return fault(fmt.Sprintf("orders[%d] has a wrong model_id, task_type or media_type, or no input", i))
		}
	}
	return &c, nil
}

// readCheckSender returns nil when there is nothing to send. A fault costs the check orders, never
// the start of the gateway.
func readCheckSender() *checkSender {
	raw, found, err := metadataValue(checkSenderAttribute, checkSenderMaxBytes)
	if err == nil && !found {
		return nil
	}
	var c *checkSender
	if err == nil {
		c, err = parseCheckSender(raw)
	}
	if err != nil {
		logf("no check orders until the next start: %v", err)
		return nil
	}
	return c
}

func checkInputFile(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("input-%d", i))
}

// write puts the key and the inputs where only nexus reads them.
func (c *checkSender) write(dir string, uid int) error {
	if c.manual() {
		return nil
	}
	files := map[string]string{filepath.Join(dir, "key"): c.KeyArmor, filepath.Join(dir, "password"): c.KeyPassword}
	for i, o := range c.Orders {
		files[checkInputFile(dir, i)] = o.Input
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for path, content := range files {
		if err := os.WriteFile(path, []byte(content), 0o400); err != nil {
			return err
		}
		if err := os.Chown(path, uid, uid); err != nil {
			return err
		}
	}
	return os.Chown(dir, uid, uid)
}

// config returns the values of the two marks in the template. A nil c turns the check orders off.
func (c *checkSender) config(dir string) (account, section string, err error) {
	var out checkSenderConfig
	if c != nil {
		account = c.Account
	}
	if c != nil && !c.manual() {
		out = checkSenderConfig{
			Enabled: true, SessionID: c.SessionID, KeyFile: filepath.Join(dir, "key"), PasswordFile: filepath.Join(dir, "password"),
			MaxOrdersPerNodePerDay: c.MaxOrdersPerNodePerDay, MinBalance: c.MinBalance,
		}
		for i, o := range c.Orders {
			out.Orders = append(out.Orders, checkOrderConfig{
				ModelID: o.ModelID, ProfileVersion: o.ProfileVersion, TaskType: o.TaskType, InputFile: checkInputFile(dir, i),
				MediaType: o.MediaType, MaxOutputTokens: o.MaxOutputTokens, PriceBid: o.PriceBid, MaxFee: o.MaxFee,
			})
		}
	}
	raw, err := json.Marshal(out)
	return account, string(raw), err
}
