package inbox

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// These cases need code that misbehaves.

func TestPanicInAnEventHandlerIsAnError(t *testing.T) {
	handler := func(context.Context, pgx.Tx, Event) (bool, error) { panic("0901234567") }
	_, err := call(t.Context(), handler, nil, Event{})
	if err == nil || strings.Contains(err.Error(), "0901234567") {
		t.Errorf("error %v, want one that does not quote the panic", err)
	}
}

func TestDecodeAcceptsNewFields(t *testing.T) {
	var into struct{ ID int }
	if err := (Event{payload: []byte(`{"id":1,"added_later":true}`)}).Decode(&into); err != nil || into.ID != 1 {
		t.Error(into, err)
	}
}

// The path of a wrong value names the field for the person who reads the log, but the key of a map is content.
func TestDecodeSaysWhereButNotWhat(t *testing.T) {
	var fields struct {
		Version int
		Phones  map[string]int
	}
	var phones map[string]int
	for _, c := range []struct {
		payload string
		into    any
		want    string
	}{
		{`{"Version":"0901234567"}`, &fields, `field "Version"`},
		{`{"Phones":{"0901234567":"x"}}`, &fields, `field "Phones"`},
		{`{"0901234567":"x"}`, &phones, "at byte"},
		{`["0901234567"]`, &fields, "at byte"},
	} {
		err := (Event{payload: []byte(c.payload)}).Decode(c.into)
		if !errors.Is(err, ErrUnreadable) || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "0901234567") {
			t.Errorf("%s: %v, want %q and nothing of the content", c.payload, err, c.want)
		}
	}
}
