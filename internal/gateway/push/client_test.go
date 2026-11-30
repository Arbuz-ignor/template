package push

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
)

func TestRequestPosition(t *testing.T) {
	job := trip.PositionRequest{TripID: uuid.New(), DriverID: uuid.New()}
	for _, tc := range []struct {
		status int
		want   string
	}{
		{http.StatusAccepted, ""},
		{http.StatusTooManyRequests, "push client response"},
		{http.StatusServiceUnavailable, "push server response"},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var data request
			err := json.NewDecoder(r.Body).Decode(&data)
			if r.Method != http.MethodPost || r.URL.Path != "/api/v1/push" ||
				err != nil || data.Kind != "REQUEST_POSITION" || data.RequestID == uuid.Nil ||
				data.RecipientID != job.DriverID || data.Data["trip_id"] != job.TripID.String() {
				t.Errorf("request: %s %s %+v %v", r.Method, r.URL.Path, data, err)
			}
			w.WriteHeader(tc.status)
		}))
		client, err := New(server.URL, time.Second)
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		err = client.RequestPosition(t.Context(), job)
		client.Close()
		server.Close()
		if (tc.want == "" && err != nil) || (tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want))) {
			t.Fatalf("status %d: error=%v, want %q", tc.status, err, tc.want)
		}
	}
}
