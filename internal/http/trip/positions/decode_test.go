package positions

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestSaveRejectsMisnamedRecordedAt(t *testing.T) {
	tests := map[string]string{
		"wrong casing": `{"coordinates":{"latitude":56.3,"longitude":44.0},"Recorded_At":"2026-11-30T12:00:00Z"}`,
		"both names":   `{"coordinates":{"latitude":56.3,"longitude":44.0},"recorded_at":"2026-11-30T12:00:00Z","Recorded_At":"2026-11-30T12:01:00Z"}`,
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			id := uuid.New()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+id.String()+"/positions", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			New(nil, nil).Save(w, req, id)
			var problem struct{ Code string }
			if err := json.Unmarshal(w.Body.Bytes(), &problem); err != nil || w.Code != http.StatusBadRequest || problem.Code != "invalid_request" {
				t.Fatalf("response: %d %s", w.Code, w.Body)
			}
		})
	}
}
