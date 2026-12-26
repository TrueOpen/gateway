package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// The attribute trueopen-intake decides whether nexus takes new orders: "open" or "closed". It can
// change while the machine runs. Without the attribute, and until it was read once, no order is
// taken. While the metadata server does not answer, or the value is anything else, the last one stays.
const (
	intakeAttribute = "trueopen-intake"
	intakeFile      = "/run/trueopen/order-intake" // dispatch.intake_file of the measured configuration
	intakeInterval  = 5 * time.Second
)

var intakeState atomic.Pointer[string]

func currentIntake() string {
	if s := intakeState.Load(); s != nil {
		return *s
	}
	return "closed"
}

type intakeSwitch struct {
	client *http.Client
	url    string
	file   string
	logf   func(format string, args ...any)
	value  string
	last   string // the last problem logged
}

func newIntakeSwitch() *intakeSwitch {
	return &intakeSwitch{client: &http.Client{Timeout: 3 * time.Second}, url: metadataBase + intakeAttribute, file: intakeFile, logf: logf}
}

// follow never returns.
func (s *intakeSwitch) follow() {
	for {
		time.Sleep(intakeInterval)
		s.update()
	}
}

func (s *intakeSwitch) update() {
	value, err := s.fetch()
	if err != nil {
		if s.last != err.Error() {
			s.last = err.Error()
			s.logf("order intake not read, it stays %s: %v", s.current(), err)
		}
		return
	}
	s.last = ""
	if value == s.value {
		return
	}
	if err := replaceFile(s.file, value+"\n"); err != nil {
		s.logf("order intake not written, it stays %s: %v", s.current(), err)
		return
	}
	s.value = value
	intakeState.Store(&value)
	s.logf("order intake: %s", value)
}

func (s *intakeSwitch) current() string {
	if s.value == "" {
		return "closed"
	}
	return s.value
}

func (s *intakeSwitch) fetch() (string, error) {
	req, err := http.NewRequest(http.MethodGet, s.url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := s.client.Do(req)
	if err != nil {
		return "", errors.New("the metadata server does not answer")
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil {
		return "", errors.New("the metadata server does not answer")
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return "closed", nil
	default:
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	value := strings.TrimSpace(string(raw))
	if value != "open" && value != "closed" {
		return "", fmt.Errorf("attribute %s is neither open nor closed", intakeAttribute)
	}
	return value, nil
}

func replaceFile(path, content string) error {
	tmp := path + ".new"
	if err := os.WriteFile(tmp, []byte(content), 0o444); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
