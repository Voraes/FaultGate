package shadow

import (
	"net/http"
	"strings"
	"testing"
)

func FuzzRemoveHopHeaders(f *testing.F) {
	f.Add("X-Internal-Hop", "secret")
	f.Add("close", "value")
	f.Fuzz(func(t *testing.T, nominated, value string) {
		if len(nominated)+len(value) > 8192 || !validFuzzHeaderToken(nominated) {
			t.Skip()
		}
		header := make(http.Header)
		header.Set("Connection", nominated)
		header.Set(nominated, value)
		header.Set("Transfer-Encoding", "chunked")
		removeHopHeaders(header)
		if header.Get("Connection") != "" || header.Get("Transfer-Encoding") != "" || header.Get(nominated) != "" {
			t.Fatalf("hop-by-hop header survived: %v", header)
		}
	})
}

func validFuzzHeaderToken(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if character <= 0x20 || character >= 0x7f || strings.ContainsRune(`()<>@,;:\"/[]?={}`, character) {
			return false
		}
	}
	return true
}
