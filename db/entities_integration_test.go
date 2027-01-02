// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"fmt"
	"strings"
	"testing"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

func TestFindEntitiesPostgres(t *testing.T) {
	ctx, tx := retentionTx(t)
	applyBaseline(t, ctx, tx)
	if _, err := tx.Exec(ctx, `INSERT INTO iata_codes(iata) VALUES ('GOT'),('STO') ON CONFLICT DO NOTHING`); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	id := func(n int) uuid.UUID { return uuid.MustParse(fmt.Sprintf("00000000-0000-4000-8000-%012d", n)) }
	key := func(n int) []byte { return []byte(fmt.Sprintf("%032d", n)) }
	node := func(n int, name string, iatas ...string) {
		t.Helper()
		// A higher number was heard more recently.
		if _, err := tx.Exec(ctx, `INSERT INTO nodes(id,public_key,node_type,name,last_seen) VALUES ($1,$2,2,$3,$4)`, id(n), key(n), name, start.Add(time.Duration(n)*time.Minute)); err != nil {
			t.Fatal(err)
		}
		for _, iata := range iatas {
			if _, err := tx.Exec(ctx, `INSERT INTO node_iatas(node_id,iata,last_heard) VALUES ($1,$2,$3)`, id(n), iata, start); err != nil {
				t.Fatal(err)
			}
		}
	}
	node(1, "Ridge", "GOT")
	for n := 2; n <= 8; n++ {
		node(n, fmt.Sprintf("Ridge %d", n), "STO") // six and more newer partial matches
	}
	node(20, "Twin", "GOT")
	node(21, "  twin ", "STO")
	node(30, "100% solar")
	node(31, "1000 solar")
	node(32, "Hill   Top")
	if _, err := tx.Exec(ctx, `INSERT INTO observers(id,public_key,display_name,observer_type,last_iata,last_seen) VALUES ($1,$2,'Ridge Station','meshcoretomqtt','GOT',$3)`, id(50), key(50), start); err != nil {
		t.Fatal(err)
	}

	store := &Store{q: sqlc.New(tx)}
	find := func(q api.EntityQuery) (string, bool) {
		t.Helper()
		if q.Limit == 0 {
			q.Limit = 5
		}
		found, err := store.FindEntities(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, m := range found.Items {
			var n int
			_, _ = fmt.Sscanf(m.ID.String()[24:], "%d", &n)
			out = append(out, fmt.Sprintf("%s%d:%s", m.Kind[:1], n, m.MatchType))
		}
		return strings.Join(out, " "), found.HasMore
	}
	hexKey := fmt.Sprintf("%x", key(50))
	for name, c := range map[string]struct {
		q    api.EntityQuery
		want string
		more bool
	}{
		"exact before newer partials": {api.EntityQuery{Text: "ridge", Kind: api.EntityNode, Limit: 3}, "n1:exact_name n8:partial_name n7:partial_name", true},
		"two identical names":         {api.EntityQuery{Text: " TWIN "}, "n21:exact_name n20:exact_name", false},
		"spaces":                      {api.EntityQuery{Text: "hill top"}, "n32:exact_name", false},
		"percent is a character":      {api.EntityQuery{Text: "100%"}, "n30:partial_name", false},
		"both kinds":                  {api.EntityQuery{Text: "ridge st"}, "o50:partial_name", false},
		"area keeps nodes apart":      {api.EntityQuery{Text: "twin", IATAs: []string{"GOT"}}, "n20:exact_name", false},
		"area of an observer":         {api.EntityQuery{Text: "station", IATAs: []string{"STO"}}, "", false},
		"observer by key":             {api.EntityQuery{Text: strings.ToUpper(hexKey), Kind: api.EntityObserver}, "o50:id", false},
		"start of a key":              {api.EntityQuery{Text: hexKey[:62]}, "o50:key_prefix", false},
		"by id":                       {api.EntityQuery{Text: id(20).String()}, "n20:id", false},
		"nothing":                     {api.EntityQuery{Text: "nobody"}, "", false},
	} {
		if got, more := find(c.q); got != c.want || more != c.more {
			t.Errorf("%s: %q more %v, want %q more %v", name, got, more, c.want, c.more)
		}
	}
	found, err := store.FindEntities(ctx, api.EntityQuery{Text: "Ridge Station", Limit: 1})
	if err != nil || len(found.Items) != 1 || found.Items[0].Type != "meshcoretomqtt" || found.Items[0].PublicKey != hexKey || len(found.Items[0].IATAs) != 1 {
		t.Errorf("observer fields: %+v %v", found, err)
	}
}
