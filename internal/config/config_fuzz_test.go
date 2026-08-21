package config

import "testing"

func FuzzParseConfiguration(f *testing.F) {
	f.Add([]byte("routes:\n- name: api\n  match: {pathPrefix: /api}\n  upstreams: [{url: http://127.0.0.1:9000}]\n"))
	f.Add([]byte("routes: []\nunknown: true\n"))
	f.Add([]byte("---\nroutes: []\n---\nroutes: []\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			t.Skip()
		}
		cfg, err := parse(data)
		if err != nil {
			return
		}
		if cfg == nil {
			t.Fatal("successful parse returned nil configuration")
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("successful parse produced invalid configuration: %v", err)
		}
	})
}
