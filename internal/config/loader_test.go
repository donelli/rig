package config

import (
	"strings"
	"testing"
)

func TestValidateUses(t *testing.T) {
	provider := func(name string, keys ...string) Service {
		p := map[string]Provided{}
		for _, k := range keys {
			p[k] = Provided{Local: "x"}
		}
		return Service{Name: name, ServeCmd: "run", Provides: p}
	}
	cases := []struct {
		name     string
		services []Service
		wantErr  string
	}{
		{"ok", []Service{provider("memory", "URL"), {Name: "api", ServeCmd: "run", Uses: []string{"memory"}}}, ""},
		{"unknown", []Service{{Name: "api", ServeCmd: "run", Uses: []string{"memory"}}}, "uses unknown service"},
		{"itself", []Service{{Name: "api", ServeCmd: "run", Uses: []string{"api"}, Provides: map[string]Provided{"URL": {Local: "x"}}}}, "uses itself"},
		{"provides nothing", []Service{{Name: "memory", ServeCmd: "run"}, {Name: "api", ServeCmd: "run", Uses: []string{"memory"}}}, "provides nothing"},
		{"no local", []Service{{Name: "memory", ServeCmd: "run", Provides: map[string]Provided{"URL": {Fallback: "y"}}}}, "without a local value"},
		{"same var twice", []Service{provider("a", "URL"), provider("b", "URL"), {Name: "api", ServeCmd: "run", Uses: []string{"a", "b"}}}, "gets URL from both"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := Validate(&Config{Services: c.services})
			if c.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
				t.Fatalf("got %v, want an error containing %q", err, c.wantErr)
			}
		})
	}
}
