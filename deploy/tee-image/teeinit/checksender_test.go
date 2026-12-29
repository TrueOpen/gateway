package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	goodModel = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	goodCheck = `{"account":"` + goodAddress + `","session_id":"0x` + goodModel + `","key_armor":"ARMOR\n\"hunter2\"","key_password":"hunter2",
 "max_orders_per_node_per_day":3,"min_balance":5000,"orders":[
 {"model_id":"` + goodModel + `","profile_version":1,"task_type":"CHAT","max_output_tokens":64,"price_bid":1000000,"max_fee":100,"input":"a {{random}}"},
 {"model_id":"fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210","profile_version":1,"task_type":"IMAGE_GENERATION",
  "media_type":"application/json","max_output_tokens":10,"price_bid":2000000,"max_fee":50,"input":"b {{seed}}"}]}`
)

// internal/app reads testdata/check-sender.json as nexus does.
func TestCheckSenderSettings(t *testing.T) {
	want, err := os.ReadFile("testdata/check-sender.json")
	if err != nil {
		t.Fatal(err)
	}
	c, err := parseCheckSender(goodCheck)
	if err != nil {
		t.Fatal(err)
	}
	in := goodInputs(t)
	tmpl, err := os.ReadFile("../networks/testnet/nexus.yaml.tmpl")
	if err != nil {
		t.Fatal(err)
	}
	off, err := renderConfig(string(tmpl), in)
	if err != nil || !strings.Contains(off, "\ncheck_sender: {\"enabled\":false}\n") || !strings.Contains(off, "\n  admission_check_account: \"\"\n") {
		t.Fatalf("without the attribute: %v", err)
	}
	in.CheckSender = c
	on, err := renderConfig(string(tmpl), in)
	if err != nil || !strings.Contains(on, "\ncheck_sender: "+string(want)) || !strings.Contains(on, "\n  admission_check_account: \""+goodAddress+"\"\n") {
		t.Fatalf("with the attribute: %v\n%s", err, on)
	}
	if strings.Contains(on, "hunter2") {
		t.Fatal("the configuration, which everyone on the machine can read, holds the key")
	}

	dir := filepath.Join(t.TempDir(), "check-sender")
	if err := c.write(dir, os.Getuid()); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"key": "ARMOR\n\"hunter2\"", "password": "hunter2", "input-0": "a {{random}}", "input-1": "b {{seed}}"} {
		got, err := os.ReadFile(filepath.Join(dir, name))
		info, statErr := os.Stat(filepath.Join(dir, name))
		if err != nil || statErr != nil || string(got) != content || info.Mode().Perm() != 0o400 {
			t.Errorf("%s: %q, %v, %v", name, got, err, statErr)
		}
	}
}

// With the account alone its orders are check orders, but this gateway sends none itself.
func TestCheckSenderAccountOnly(t *testing.T) {
	c, err := parseCheckSender(`{"account":"` + goodAddress + `"}`)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "check-sender")
	if err := c.write(dir, os.Getuid()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Errorf("files without a key: %v", err)
	}
	if account, section, err := c.config(dir); account != goodAddress || section != `{"enabled":false}` || err != nil {
		t.Errorf("%q, %q, %v", account, section, err)
	}
	if _, err := parseCheckSender(`{"account":"` + goodAddress + `","key_password":"hunter2"}`); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("key without a session: %v", err)
	}
}

// A refused value must not appear in the error, which goes to the console.
func TestCheckSenderRefusals(t *testing.T) {
	for name, raw := range map[string]string{
		"no JSON":       "hunter2",
		"unknown field": strings.Replace(goodCheck, `"min_balance"`, `"hunter2"`, 1),
		"more after it": goodCheck + `"hunter2"`,
		"account":       strings.Replace(goodCheck, goodAddress, "hunter2", 1),
		"session":       strings.Replace(goodCheck, "0x"+goodModel, "hunter2", 1),
		"no key":        strings.Replace(goodCheck, `"ARMOR\n\"hunter2\""`, `""`, 1),
		"model":         strings.Replace(goodCheck, `"model_id":"`+goodModel, `"model_id":"hunter2`, 1),
		"task type":     strings.Replace(goodCheck, `"CHAT"`, `"hunter2 "`, 1),
		"media type":    strings.Replace(goodCheck, `"application/json"`, `"HUNTER2\n"`, 1),
		"no input":      strings.Replace(goodCheck, `"a {{random}}"`, `""`, 1),
		"no orders":     goodCheck[:strings.Index(goodCheck, `"orders"`)] + `"orders":[]}`,
		"no password":   strings.Replace(goodCheck, `"key_password":"hunter2"`, `"key_password":""`, 1),
	} {
		c, err := parseCheckSender(raw)
		if err == nil || c != nil || strings.Contains(strings.ToLower(err.Error()), "hunter2") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if c, err := parseCheckSender(""); c != nil || err != nil {
		t.Errorf("empty: %v, %v", c, err)
	}
}

// Without the attribute, or with a wrong one, the gateway starts without check orders.
func TestMetadataValue(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch filepath.Base(r.URL.Path) {
		case "eight":
			_, _ = w.Write([]byte("12345678"))
		case "broken":
			w.WriteHeader(http.StatusForbidden)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	old := metadataBase
	metadataBase = srv.URL + "/"
	defer func() { metadataBase = old }()

	if v, found, err := metadataValue("eight", 8); v != "12345678" || !found || err != nil {
		t.Errorf("%q, %v, %v", v, found, err)
	}
	if _, _, err := metadataValue("eight", 7); err == nil {
		t.Error("a value over the limit was cut and accepted")
	}
	if _, found, err := metadataValue("none", 8); found || err != nil {
		t.Errorf("missing: %v, %v", found, err)
	}
	if _, _, err := metadataValue("broken", 8); err == nil {
		t.Error("HTTP 403 accepted")
	}
	if _, err := metadataAttribute("none"); err == nil {
		t.Error("a missing required attribute accepted")
	}
	if c := readCheckSender(); c != nil {
		t.Error("check orders without the attribute")
	}
}
