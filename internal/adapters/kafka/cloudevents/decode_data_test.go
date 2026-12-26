package cloudevents

import (
	"strings"
	"testing"
	"time"
)

func TestDecodeErrorsNeverQuoteThePayload(t *testing.T) {
	const head = `{"specversion":"1.0","id":"1","source":"/s","type":"t",`
	var dst struct {
		At time.Time `json:"at"`
		N  int       `json:"n"`
	}
	for _, data := range []string{`{"at":"s3cret"}`, `{"n":"s3cret"}`, `{"n":987654.5}`, `"s3cret"`} {
		e, err := Decode([]byte(head + `"data":` + data + `}`))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		err = DataAs(e, &dst)
		if err == nil || strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "987654") {
			t.Errorf("DataAs(%s) = %v", data, err)
		}
	}
	for _, raw := range []string{
		head + `"time":"s3cret"}`,
		`{"specversion":"s3cret","id":"1","source":"/s","type":"t"}`,
		`s3cret`,
	} {
		_, err := Decode([]byte(raw))
		if err == nil || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("Decode(%s) = %v", raw, err)
		}
	}
}
