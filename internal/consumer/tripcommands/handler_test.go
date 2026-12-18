package tripcommands

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestDriverKeyMatchesDriverID(t *testing.T) {
	id := uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
	zero := float64(0)
	price := int64(1)
	c := createCommand{
		CommandID: uuid.New(), UserID: uuid.New(), DriverID: id, IssuedAt: time.Now(), Price: &price,
		Start: &coordinates{Latitude: &zero, Longitude: &zero}, End: &coordinates{Latitude: &zero, Longitude: &zero},
	}
	for _, key := range []string{id.String(), strings.ToUpper(id.String()), "8860B315-ec86-42Eb-a17c-7c163d721ff5"} {
		input, err := c.input(key)
		if err != nil || input.DriverID != id {
			t.Fatalf("driver key %q was rejected: %v", key, err)
		}
	}
	for _, key := range []string{"", "invalid", uuid.NewString()} {
		if _, err := c.input(key); err == nil {
			t.Fatalf("invalid driver key accepted: %s", key)
		}
	}
}
