package tripcommands

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestDriverKeyUsesCanonicalUUID(t *testing.T) {
	id := uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
	zero := float64(0)
	price := int64(1)
	c := createCommand{
		CommandID: uuid.New(), UserID: uuid.New(), DriverID: id, IssuedAt: time.Now(), Price: &price,
		Start: &coordinates{Latitude: &zero, Longitude: &zero}, End: &coordinates{Latitude: &zero, Longitude: &zero},
	}
	input, err := c.input(id.String())
	if err != nil || input.DriverID != id {
		t.Fatalf("canonical driver key was rejected: %v", err)
	}
	for _, key := range []string{strings.ToUpper(id.String()), uuid.NewString()} {
		if _, err := c.input(key); err == nil {
			t.Fatalf("invalid driver key accepted: %s", key)
		}
	}
}
