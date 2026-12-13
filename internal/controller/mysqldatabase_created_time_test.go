package controller

import (
	"testing"
	"time"
)

// status.databaseCreatedTime is serialized in whole seconds, so it is
// rounded up: never earlier than the CREATE DATABASE that returned.
func TestSchemaCreatedTimeRoundsUp(t *testing.T) {
	base := time.Date(2026, 12, 12, 10, 0, 5, 0, time.UTC)
	for in, want := range map[time.Time]time.Time{
		base:                                    base,
		base.Add(time.Nanosecond):               base.Add(time.Second),
		base.Add(999 * time.Millisecond):        base.Add(time.Second),
		base.In(time.FixedZone("EST", -5*3600)): base,
	} {
		got := schemaCreatedTime(in)
		if !got.Time.Equal(want) || got.Location() != time.UTC {
			t.Errorf("schemaCreatedTime(%s) = %s, want %s UTC", in, got.Time, want)
		}
		if got.Time.Before(in) {
			t.Errorf("schemaCreatedTime(%s) = %s is before the creation", in, got.Time)
		}
	}
}
