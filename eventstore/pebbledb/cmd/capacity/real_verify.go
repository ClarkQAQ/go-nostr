package main

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"fiatjaf.com/nostr"
)

func sameEvent(a, b nostr.Event) bool {
	return a.ID == b.ID && a.PubKey == b.PubKey && a.CreatedAt == b.CreatedAt &&
		a.Kind == b.Kind && a.Sig == b.Sig && a.Content == b.Content &&
		slices.EqualFunc(a.Tags, b.Tags, slices.Equal[nostr.Tag])
}

func (c config) verifyReal(ref *realOracle) (result error) {
	ctx := context.Background()
	s, err := c.open()
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, s.Close()) }()
	total, err := s.CountEvents(ctx, nostr.Filter{})
	if err != nil {
		return err
	}
	if total != int64(ref.Unique) {
		return fmt.Errorf("database contains %d events, want %d", total, ref.Unique)
	}
	const batchSize = 128
	pending := make(map[nostr.ID]nostr.Event, batchSize)
	ids := make([]nostr.ID, 0, batchSize)
	check := func() error {
		if len(ids) == 0 {
			return nil
		}
		f := nostr.Filter{IDs: ids, Limit: len(ids)}
		for ev, err := range s.QueryEvents(ctx, f, len(ids)) {
			if err != nil {
				return err
			}
			want, ok := pending[ev.ID]
			if !ok || !sameEvent(ev, want) {
				return fmt.Errorf("unexpected event or changed original fields for %s", ev.ID.Hex())
			}
			delete(pending, ev.ID)
		}
		for id := range pending {
			return fmt.Errorf("missing event %s", id.Hex())
		}
		ids = ids[:0]
		return nil
	}
	var extended int
	input, err := c.readReal(func(ev nostr.Event) error {
		if !commonEvent(ev) {
			extended++
		}
		if prior, ok := pending[ev.ID]; ok {
			if !sameEvent(ev, prior) {
				return fmt.Errorf("conflicting source rows for %s", ev.ID.Hex())
			}
			return nil
		}
		ids = append(ids, ev.ID)
		pending[ev.ID] = ev
		if len(ids) == batchSize {
			return check()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if input != ref.Input {
		return errors.New("verification input differs from the oracle")
	}
	if err := check(); err != nil {
		return err
	}
	emitResult("verify", c, map[string]any{"rows_checked": input.Accepted, "unique": total, "extended_rows_checked": extended})
	return nil
}
