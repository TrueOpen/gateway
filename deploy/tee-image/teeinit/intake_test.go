package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestIntakeSwitch(t *testing.T) {
	status, body := http.StatusInternalServerError, ""
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			t.Error("no Metadata-Flavor header")
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	logged := 0
	s := &intakeSwitch{client: server.Client(), url: server.URL, file: filepath.Join(t.TempDir(), "intake"), logf: func(string, ...any) { logged++ }}
	for _, step := range []struct {
		name   string
		status int
		body   string
		want   string // "" is no file, which nexus takes as closed
		logs   int
	}{
		{"first read fails", 500, "", "", 1},
		{"still failing is not logged again", 500, "", "", 1},
		{"first value unknown", 200, "yes", "", 2},
		{"open", 200, "open\n", "open", 3},
		{"unchanged", 200, "open", "open", 3},
		{"a failure keeps open", 503, "", "open", 4},
		{"an unknown value keeps open", 200, "OPEN", "open", 5},
		{"closed", 200, "closed", "closed", 6},
		{"a failure keeps closed", 500, "", "closed", 7},
		{"open again", 200, "open", "open", 8},
		{"attribute removed", 404, "", "closed", 9},
	} {
		status, body = step.status, step.body
		s.update()
		raw, _ := os.ReadFile(s.file)
		want := step.want
		if want != "" {
			want += "\n"
		}
		if string(raw) != want || logged != step.logs {
			t.Fatalf("%s: file %q, %d log lines; want %q, %d", step.name, raw, logged, want, step.logs)
		}
	}
	server.Close()
	status, body = 200, "open"
	s.update()
	if raw, _ := os.ReadFile(s.file); string(raw) != "closed\n" {
		t.Fatalf("server gone: %q", raw)
	}
}
