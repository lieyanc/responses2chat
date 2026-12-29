package gateway

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConvertStreamNestedNamedError(t *testing.T) {
	rec := httptest.NewRecorder()
	err := convertStream(rec, strings.NewReader("event: error\ndata: "+`{"error":{"code":"capacity","param":"model","message":"capacity exceeded"}}`+"\n\n"), streamTestMeta(t), 1<<20)
	event := findStreamEvent(t, rec.Body.String(), "error")
	failed := findStreamEvent(t, rec.Body.String(), "response.failed")
	if err == nil || event["param"] != "model" || event["code"] != "capacity" || event["message"] != "capacity exceeded" ||
		asMap(asMap(failed["response"])["error"])["code"] != "capacity" {
		t.Fatalf("lost nested error: %s", rec.Body)
	}
}
