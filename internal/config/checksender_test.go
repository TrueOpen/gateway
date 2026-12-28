package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestCheckSender(t *testing.T) {
	if cfg, err := LoadFile(filepath.Join("..", "..", "nexus.example.yaml")); err != nil || cfg.CheckSender.Enabled || cfg.ValidateCheckSender() != nil ||
		cfg.CheckSender.Interval != defaultCheckSender().Interval || cfg.CheckSender.MaxOrdersPerNodePerDay != defaultCheckSender().MaxOrdersPerNodePerDay {
		t.Fatalf("example %+v, %v", cfg.CheckSender, err)
	}
	hash := strings.Repeat("0a", 32)
	dir := t.TempDir()
	file := filepath.Join(dir, "nexus.yaml")
	if err := os.WriteFile(file, []byte(`
dispatch: {admission_check_account: trueopen1account}
check_sender:
  enabled: true
  session_id: "0x`+hash+`"
  key_file: key
  password_file: /etc/password
  max_orders_per_node_per_day: 3
  min_balance: 500
  orders:
    - {model_id: "`+hash+`", profile_version: 1, task_type: CHAT, input_file: chat.json, max_output_tokens: 64, price_bid: 1000000, max_fee: 64}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	good, err := LoadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := good.ValidateCheckSender(); err != nil {
		t.Fatal(err)
	}
	want := CheckSenderConfig{Enabled: true, SessionID: "0x" + hash, KeyFile: filepath.Join(dir, "key"), PasswordFile: "/etc/password",
		Interval: 30 * time.Second, MaxOrdersPerNodePerDay: 3, MinBalance: 500, Orders: []CheckOrderConfig{{ModelID: hash, ProfileVersion: 1,
			TaskType: "CHAT", InputFile: filepath.Join(dir, "chat.json"), MaxOutputTokens: 64, PriceBid: 1_000_000, MaxFee: 64}}}
	if !reflect.DeepEqual(good.CheckSender, want) {
		t.Fatalf("check_sender %+v, want %+v", good.CheckSender, want)
	}
	for name, change := range map[string]func(*Config){
		"no account":    func(c *Config) { c.Dispatch.AdmissionCheckAccount = "" },
		"session":       func(c *Config) { c.CheckSender.SessionID = hash },
		"key":           func(c *Config) { c.CheckSender.KeyFile = "" },
		"password":      func(c *Config) { c.CheckSender.PasswordFile = "" },
		"interval":      func(c *Config) { c.CheckSender.Interval = 0 },
		"daily limit":   func(c *Config) { c.CheckSender.MaxOrdersPerNodePerDay = 0 },
		"no orders":     func(c *Config) { c.CheckSender.Orders = nil },
		"model":         func(c *Config) { c.CheckSender.Orders[0].ModelID = "0x" + hash },
		"model twice":   func(c *Config) { c.CheckSender.Orders = append(c.CheckSender.Orders, c.CheckSender.Orders[0]) },
		"profile":       func(c *Config) { c.CheckSender.Orders[0].ProfileVersion = 0 },
		"task type":     func(c *Config) { c.CheckSender.Orders[0].TaskType = "chat" },
		"input":         func(c *Config) { c.CheckSender.Orders[0].InputFile = "" },
		"no value":      func(c *Config) { c.CheckSender.Orders[0].PriceBid = 1 },
		"max fee":       func(c *Config) { c.CheckSender.Orders[0].MaxFee = 63 },
		"output tokens": func(c *Config) { c.CheckSender.Orders[0].MaxOutputTokens = 1 << 33 },
	} {
		bad := good
		bad.CheckSender.Orders = append([]CheckOrderConfig(nil), good.CheckSender.Orders...)
		change(&bad)
		if bad.ValidateCheckSender() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
