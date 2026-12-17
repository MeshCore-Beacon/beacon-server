// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// continuation binds the existing endpoint cursor to the tool and original
// validated filters. It is not an authorization token or a database snapshot.
// The anchor makes explicit relative time filters stable across pages.
type continuation struct {
	enabled           bool
	anchor            int64
	filters           []byte
	entityArg         string
	region            bool
	regionFingerprint string
}

type continuationKey struct{}

const maxInnerCursorLen = 1152

// Reject a changed region before querying its data. The catalogue is already
// read for area validation, so this does not add a separate REST call.
func checkRegionContinuation(ctx context.Context, codes []string) error {
	c, _ := ctx.Value(continuationKey{}).(*continuation)
	if c == nil || !c.region {
		return nil
	}
	body, err := json.Marshal(canonicalAreaSet(codes))
	if err != nil {
		return err
	}
	sum := sha256.Sum256(body)
	fingerprint := hex.EncodeToString(sum[:])
	if c.regionFingerprint != "" && c.regionFingerprint != fingerprint {
		return errInvalid("Region membership changed since the previous page. Restart without cursor.")
	}
	c.regionFingerprint = fingerprint
	return nil
}

func prepareContinuation(t *tool, a wireArgs, now time.Time, original ...wireArgs) (continuation, error) {
	var c continuation
	c.enabled = t.hasArg("cursor")
	if !c.enabled {
		return c, nil
	}
	switch t.name {
	case "beacon_list_node_packets":
		c.entityArg = "node"
	case "beacon_list_observer_adverts":
		c.entityArg = "observer"
	}
	filterArgs := a
	if len(original) > 0 {
		filterArgs = original[0]
	}
	c.region = filterArgs.str("region") != ""
	filters := make(wireArgs, len(filterArgs))
	for k, v := range filterArgs {
		switch k {
		case "cursor", "limit", "detail", "fields", "summaryOnly", "includeTypeFacets", "onAmbiguous":
			// Presentation and page size do not determine the candidate set.
		default:
			filters[k] = v
		}
	}
	body, err := json.Marshal(struct {
		Tool string   `json:"tool"`
		Args wireArgs `json:"args"`
	}{t.name, filters})
	if err != nil {
		return c, err
	}
	c.filters = body
	c.anchor = now.UnixMilli()
	if token := a.str("cursor"); token != "" {
		parts := strings.SplitN(token, ".", 4)
		bad := errInvalid("Invalid cursor or changed filters. Restart without cursor, then repeat the original filters and use page.nextCursor unchanged.")
		if len(parts) != 4 || parts[0] != "v1" || len(parts[3]) == 0 || len(parts[3]) > maxInnerCursorLen {
			return c, bad
		}
		anchor, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || anchor <= 0 || anchor > now.Add(time.Minute).UnixMilli() {
			return c, bad
		}
		c.anchor = anchor
		if parts[2] != c.digest(parts[3]) {
			return c, bad
		}
		inner := parts[3]
		if c.region {
			fingerprint, cursor, ok := strings.Cut(inner, ":")
			if !ok || len(fingerprint) != 64 || !hexSpec.MatchString(fingerprint) || cursor == "" {
				return c, bad
			}
			c.regionFingerprint = fingerprint
			inner = cursor
		}
		if c.entityArg != "" {
			id, cursor, ok := strings.Cut(inner, ":")
			if !ok || !uuidSpec.MatchString(id) || cursor == "" {
				return c, bad
			}
			// Use the original resolved identity even if its name now resolves elsewhere.
			a.setString(c.entityArg, id)
			inner = cursor
		}
		a.setString("cursor", inner)
	}
	// Packet listing supports an upper time bound. Keep the default bound
	// stable across pages, rather than letting newly arriving traffic extend
	// the window. Observation backfill does not accept a time bound.
	if t.name == "beacon_search_packets" && !a.has("afterObservationId") && !a.has("until") {
		a.setString("until", time.UnixMilli(c.anchor).UTC().Format(time.RFC3339Nano))
	}
	for _, key := range []string{"since", "until", "heardSince"} {
		if value := a.str(key); ageSpec.MatchString(strings.ToLower(value)) {
			ms, err := parseWhen(key, value, time.UnixMilli(c.anchor))
			if err != nil {
				return c, err
			}
			a.setString(key, time.UnixMilli(ms).UTC().Format(time.RFC3339Nano))
		}
	}
	return c, nil
}

func (c continuation) digest(inner string) string {
	// This detects accidental filter changes and corrupt cursors. The
	// backend still validates the inner cursor and enforces all read limits.
	h := sha256.New()
	h.Write(c.filters)
	h.Write([]byte("." + strconv.FormatInt(c.anchor, 10) + "." + inner))
	return hex.EncodeToString(h.Sum(nil))
}

func (c continuation) finish(env *envelope) error {
	if !c.enabled || env.Page == nil || !env.Page.HasMore {
		return nil
	}
	inner := env.Page.NextCursor
	if inner == "" || len(inner) > maxInnerCursorLen {
		return &callError{Code: codeInternal, Message: "The upstream reported more results but did not return a usable continuation. Narrow the filters or retry."}
	}
	if c.entityArg != "" {
		id, _ := env.Scope[c.entityArg+"Id"].(string)
		if !uuidSpec.MatchString(id) {
			return &callError{Code: codeInternal, Message: "The result has no canonical entity ID for continuation."}
		}
		inner = id + ":" + inner
	}
	if c.region {
		if c.regionFingerprint == "" {
			return &callError{Code: codeInternal, Message: "The region membership was not validated for continuation."}
		}
		inner = c.regionFingerprint + ":" + inner
	}
	if len(inner) > maxInnerCursorLen {
		return &callError{Code: codeInternal, Message: "The continuation exceeds the supported cursor length."}
	}
	env.Page.NextCursor = "v1." + strconv.FormatInt(c.anchor, 10) + "." + c.digest(inner) + "." + inner
	return nil
}
