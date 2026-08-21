package capture

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"
	"unicode/utf8"
)

func FuzzRecordSerialization(f *testing.F) {
	f.Add("GET", "/orders", "X-Test", "value", []byte("body"))
	f.Add("POST", "/encoded/%2F", "Authorization", "secret", []byte{})
	f.Fuzz(func(t *testing.T, method, path, headerName, headerValue string, body []byte) {
		if len(method)+len(path)+len(headerName)+len(headerValue)+len(body) > 64<<10 || headerName == "" || !utf8.ValidString(method) || !utf8.ValidString(path) || !utf8.ValidString(headerName) || !utf8.ValidString(headerValue) {
			t.Skip()
		}
		record := Record{ID: "fuzz", Timestamp: time.Unix(1, 2).UTC(), Method: method, Path: path, Headers: http.Header{headerName: []string{headerValue}}, Body: body, BodyCaptured: true}
		encoded, err := json.Marshal(record)
		if err != nil {
			return
		}
		var decoded Record
		if err := json.Unmarshal(encoded, &decoded); err != nil {
			t.Fatalf("marshal output could not be decoded: %v", err)
		}
		if decoded.ID != record.ID || decoded.Method != record.Method || decoded.Path != record.Path || string(decoded.Body) != string(record.Body) {
			t.Fatalf("record did not round trip: got=%+v want=%+v", decoded, record)
		}
	})
}
