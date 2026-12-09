package positions

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"github.com/Arbuz-ignor/template/internal/domain/trip"
	api "github.com/Arbuz-ignor/template/internal/generated"
)

func decode(w http.ResponseWriter, r *http.Request) (api.PositionData, error) {
	var data api.PositionData
	badBody := &trip.ValidationError{Field: "body", Reason: "expected one position object with coordinates and recorded_at"}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		return data, badBody
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&data); err != nil || decoder.Decode(new(any)) != io.EOF {
		return data, badBody
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || data.RecordedAt.IsZero() {
		return data, badBody
	}
	for name := range fields {
		if name != "coordinates" && name != "recorded_at" {
			return data, badBody
		}
	}
	var coordinates map[string]json.RawMessage
	if err := json.Unmarshal(fields["coordinates"], &coordinates); err != nil {
		return data, badBody
	}
	for _, name := range []string{"latitude", "longitude"} {
		value := bytes.TrimSpace(coordinates[name])
		if len(value) == 0 || bytes.Equal(value, []byte("null")) {
			return data, &trip.ValidationError{Field: "coordinates." + name, Reason: "required"}
		}
	}
	return data, nil
}
