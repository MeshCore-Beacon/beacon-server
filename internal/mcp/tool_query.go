// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/base64"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// area turns the area arguments into query parameters and a scope note.
func area(iata, region string, q url.Values, scope map[string]any) error {
	if iata != "" && region != "" {
		return errInvalid("Give iata or region, not both.")
	}
	if v := iata; v != "" {
		codes := []string{}
		for _, part := range strings.Split(v, ",") {
			code := strings.ToUpper(strings.TrimSpace(part))
			if code == "" {
				continue
			}
			if !iataCode.MatchString(code) {
				return errInvalid("%q is not an IATA code. Use beacon_list_areas to see valid codes.", part)
			}
			codes = append(codes, code)
		}
		if len(codes) == 0 {
			return errInvalid("Give at least one IATA code.")
		}
		if len(codes) > 50 {
			return errInvalid("Give at most 50 IATA codes.")
		}
		q.Set("iatas", strings.Join(codes, ","))
		scope["iata"] = codes
	}
	if v := strings.ToLower(region); v != "" {
		q.Set("region", v)
		scope["region"] = v
	}
	if iata == "" && region == "" {
		scope["area"] = "all areas on this server"
	}
	return nil
}

var (
	iataCode     = regexp.MustCompile(`^[A-Z0-9]{2,8}$`)
	iataPathCode = regexp.MustCompile(`^[A-Z]{3}$`)
	ageSpec      = regexp.MustCompile(`^(\d{1,5})(m|h|d|w)$`)
	uuidSpec     = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	hexSpec      = regexp.MustCompile(`^[0-9a-fA-F]+$`)
	// fieldName is a JSON field name a caller may ask for by name.
	fieldName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]{0,39}$`)
)

// parseWhen reads an age (24h, 7d), a date or an ISO 8601 time as epoch milliseconds.
func parseWhen(name, v string, now time.Time) (int64, error) {
	if m := ageSpec.FindStringSubmatch(strings.ToLower(v)); m != nil {
		n, _ := strconv.Atoi(m[1])
		unit := map[string]time.Duration{"m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour}[m[2]]
		if time.Duration(n) > time.Duration(1<<63-1)/unit {
			return 0, errInvalid("%s age is too large; use an explicit ISO 8601 timestamp.", name)
		}
		return now.Add(-time.Duration(n) * unit).UnixMilli(), nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, errInvalid("%s must be an age such as 24h or 7d, a date such as 2026-01-31, or an ISO 8601 time.", name)
}

// window reads since and until. The default duration ends at the effective
// until (or now). Presence is distinct from epoch zero.
func window(sinceText, untilText string, q url.Values, scope map[string]any, defSince time.Duration, needBoth bool) error {
	now := time.Now()
	var since, until int64
	var hasSince, hasUntil bool
	if v := untilText; v != "" {
		ms, err := parseWhen("until", v, now)
		if err != nil {
			return err
		}
		until, hasUntil = ms, true
	} else if needBoth {
		until, hasUntil = now.UnixMilli(), true
	}
	if v := sinceText; v != "" {
		ms, err := parseWhen("since", v, now)
		if err != nil {
			return err
		}
		since, hasSince = ms, true
	} else if defSince > 0 {
		anchor := now
		if hasUntil {
			anchor = time.UnixMilli(until)
		}
		since, hasSince = anchor.Add(-defSince).UnixMilli(), true
	}
	if hasSince && hasUntil && since >= until {
		return errInvalid("since must be earlier than until.")
	}
	if hasSince {
		q.Set("since", strconv.FormatInt(since, 10))
		scope["since"] = time.UnixMilli(since).UTC().Format(time.RFC3339Nano)
	}
	if hasUntil {
		q.Set("until", strconv.FormatInt(until, 10))
		scope["until"] = time.UnixMilli(until).UTC().Format(time.RFC3339Nano)
	}
	return nil
}

const maxUpstreamCursorLen = 700

func encodeCursor(key, value string) string {
	if value == "" || len(value) > maxUpstreamCursorLen {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(key + "=" + value))
}

// applyCursor puts a cursor from a previous page back into the query. Only the paging parameters
// this server hands out are accepted, so a cursor cannot smuggle in other filters.
func applyCursor(token string, q url.Values) error {
	if token == "" {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	key, value, ok := strings.Cut(string(raw), "=")
	if err != nil || !ok || value == "" || len(value) > maxUpstreamCursorLen || (key != "cursor" && key != "pageCursor") {
		return errInvalid("cursor is not valid. Pass page.nextCursor from the previous call unchanged.")
	}
	q.Set(key, value)
	return nil
}
