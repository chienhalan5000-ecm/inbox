package inbox

import (
	"context"
	"encoding/json"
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

// Two ways of a struct to take keys that it does not declare. The path in the error then begins with a key of the sender.
type (
	withRest struct {
		ID   int            `json:"id"`
		Rest map[string]int `json:",embed"`
	}
	withOwnDecoder struct{ phones map[string]int }
)

func (w *withOwnDecoder) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, &w.phones) }

// The path of a wrong value names the field for the person who reads the log, but a key that no struct declares is content.
func TestDecodeSaysWhereButNotWhat(t *testing.T) {
	type Common struct {
		Seller int `json:"seller_id,omitempty"`
	}
	var fields struct {
		Common
		Version int
		Phones  map[string]int
		Buyer   withOwnDecoder `json:"buyer"`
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
		{`{"version":"0901234567"}`, &fields, `field "Version"`},
		{`{"seller_id":"0901234567"}`, &fields, `field "seller_id"`},
		{`{"buyer":{"0901234567":"x"}}`, &fields, "at byte"},
		{`{"id":"0901234567"}`, &withRest{}, `field "id"`},
		{`{"0901234567":"x"}`, &withRest{}, "payload: wrong type at byte"},
		{`{"0901234567":"x"}`, &withOwnDecoder{}, "payload: wrong type at byte"},
	} {
		err := (Event{payload: []byte(c.payload)}).Decode(c.into)
		if !errors.Is(err, ErrUnreadable) || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "0901234567") {
			t.Errorf("%s: %v, want %q and nothing of the content", c.payload, err, c.want)
		}
	}
}
