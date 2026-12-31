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

func TestDecodeDoesNotQuoteTheKeyOfAMap(t *testing.T) {
	var into struct{ Phones map[string]int }
	err := (Event{payload: []byte(`{"phones":{"0901234567":"x"}}`)}).Decode(&into)
	if !errors.Is(err, ErrUnreadable) || strings.Contains(err.Error(), "0901234567") {
		t.Errorf("error %v, want ErrUnreadable without the key", err)
	}
}
