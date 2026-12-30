package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestBillingCheckAttribute(t *testing.T) {
	templates, err := filepath.Glob("../networks/*/nexus.yaml.tmpl")
	if err != nil || len(templates) == 0 {
		t.Fatalf("%v, %v", templates, err)
	}
	const (
		on      = "billing check: on"
		off     = "billing check: off"
		refused = "attribute trueopen-billing-check is neither on nor off, the billing check stays off"
	)
	for name, tc := range map[string]struct {
		status int
		value  string
		want   bool
		logged []string
	}{
		"missing":     {http.StatusNotFound, "", false, []string{off}},
		"on":          {http.StatusOK, "on\n", true, []string{on}},
		"off":         {http.StatusOK, "off", false, []string{off}},
		"empty":       {http.StatusOK, "", false, []string{refused, off}},
		"upper case":  {http.StatusOK, "ON", false, []string{refused, off}},
		"other value": {http.StatusOK, "true\nhunter2: x", false, []string{refused, off}},
		"too long": {http.StatusOK, "on" + strings.Repeat(" hunter2", 20), false, []string{
			"attribute trueopen-billing-check not read, the billing check stays off: instance attribute trueopen-billing-check is longer than 64 bytes", off}},
		"no access": {http.StatusForbidden, "hunter2", false, []string{
			"attribute trueopen-billing-check not read, the billing check stays off: instance attribute trueopen-billing-check: HTTP 403", off}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.value))
			}))
			defer srv.Close()
			old := metadataBase
			metadataBase = srv.URL + "/"
			defer func() { metadataBase = old }()

			var logged []string
			in := goodInputs(t)
			in.BillingCheck = readBillingCheck(func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) })
			if in.BillingCheck != tc.want || !slices.Equal(logged, tc.logged) {
				t.Fatalf("on: %v, logged %q", in.BillingCheck, logged)
			}
			for _, path := range templates {
				tmpl, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				out, err := renderConfig(string(tmpl), in)
				if err != nil || strings.Count(out, fmt.Sprintf("\nbilling_check:\n  enabled: %v\n", tc.want)) != 1 || strings.Contains(out, "hunter2") {
					t.Errorf("%s: %v", path, err)
				}
			}
		})
	}
}
