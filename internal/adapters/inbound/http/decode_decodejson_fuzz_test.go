package http

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// FuzzDecodeJSONReceiveOrder: any request body either decodes (exactly when the first JSON
// value decodes into the receive-order request) or is answered with a 400
// application/problem+json carrying a JSON problem; it never panics. decodeJSON reads ONE
// value and does not look at what follows it (recorded as an Observation in PBT.md).
func FuzzDecodeJSONReceiveOrder(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"lines":[{"sku":"S","quantity":1}]}`, `{}}`, `{} {}`, `[]`, `null`, `{"lines":`, `{"lines":[{"quantity":"x"}]}`, "\x00"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		var want receiveOrderRequest
		wantOK := json.NewDecoder(bytes.NewReader(body)).Decode(&want) == nil

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewReader(body))
		var got receiveOrderRequest
		ok := decodeJSON(rec, req, &got)
		if ok != wantOK {
			t.Fatalf("decodeJSON(%q) = %v, want %v", body, ok, wantOK)
		}
		if ok {
			return
		}
		if rec.Code != http.StatusBadRequest || rec.Header().Get("Content-Type") != "application/problem+json" {
			t.Fatalf("rejected %q with %d %q, want a 400 problem+json", body, rec.Code, rec.Header().Get("Content-Type"))
		}
		var p map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil || p["status"] != float64(http.StatusBadRequest) {
			t.Fatalf("problem body %q is not a 400 problem document: %v", rec.Body.String(), err)
		}
	})
}
