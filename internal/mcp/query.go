// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// query is a REST read being put together: its parameters, and the scope the answer will report.
type query struct {
	params url.Values
	scope  map[string]any
}

func newQuery() *query { return &query{params: url.Values{}, scope: map[string]any{}} }

// text sets a parameter, unless the argument was left out.
func (q *query) text(param, v string) {
	if v != "" {
		q.params.Set(param, v)
	}
}

// name filters by part of a name. The reads match it as an SQL pattern, in which _ and % stand for anything.
func (q *query) name(v string) { q.text("name", patternChars.Replace(v)) }

var patternChars = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// number sets a parameter, unless the argument was left out.
func (q *query) number(param string, v int) {
	if v != 0 {
		q.params.Set(param, strconv.Itoa(v))
	}
}

func (q *query) flag(param string, v *bool) {
	if v != nil {
		q.params.Set(param, strconv.FormatBool(*v))
	}
}

// page sets how many rows to read and where to go on from. Only the paging parameters this server hands out
// are accepted, so a cursor cannot smuggle in other filters.
func (q *query) page(limit int, cursor string) error {
	q.number("limit", limit)
	if cursor == "" {
		return nil
	}
	key, value, ok := decodeCursor(cursor)
	if !ok || len(value) > 700 || key != "cursor" && key != "pageCursor" {
		return errCursor()
	}
	q.params.Set(key, value)
	return nil
}

func errCursor() error {
	return errInvalid("cursor is not valid. Pass page.nextCursor from the previous call unchanged.")
}

func encodeCursor(key, value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(key + "=" + value))
}

func decodeCursor(token string) (key, value string, ok bool) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	key, value, ok = strings.Cut(string(raw), "=")
	return key, value, ok && err == nil && value != ""
}

// option is an argument that only some uses of a tool take.
type option struct {
	name  string
	given bool
}

// refuse fails when an option was given that the use asked for does not take, rather than ignoring it.
func refuse(use string, options ...option) error {
	for _, o := range options {
		if o.given {
			return errInvalid("%s does not apply to %s.", o.name, use)
		}
	}
	return nil
}

// window sets since and until. A since left out falls back to def ago, or stays unset when def is zero; an
// until left out becomes now when the read needs both ends.
func (q *query) window(since, until string, def time.Duration, closed bool) error {
	now := time.Now()
	var from, to *int64
	if since != "" {
		at, err := parseWhen("since", since, now)
		if err != nil {
			return err
		}
		from = &at
	} else if def > 0 {
		from = new(now.Add(-def).UnixMilli())
	}
	if until != "" {
		at, err := parseWhen("until", until, now)
		if err != nil {
			return err
		}
		to = &at
	} else if closed {
		to = new(now.UnixMilli())
	}
	if from != nil && to != nil && *from >= *to {
		return errInvalid("since must be earlier than until.")
	}
	q.between(from, to)
	return nil
}

// wholeHours sets since for a read of the hourly rollups, which starts on the hour and has no end.
func (q *query) wholeHours(since string, def time.Duration) error {
	if err := q.window(since, "", def, false); err != nil {
		return err
	}
	from, _ := strconv.ParseInt(q.params.Get("since"), 10, 64)
	from -= from % time.Hour.Milliseconds()
	q.params.Set("since", strconv.FormatInt(from, 10))
	if since == "" {
		q.scope["since"] = isoTime(from)
	}
	effective(q.scope, "since", "requestedSince", from)
	return nil
}

// between sets the ends of a window that are there.
func (q *query) between(since, until *int64) {
	for name, ms := range map[string]*int64{"since": since, "until": until} {
		if ms != nil {
			q.params.Set(name, strconv.FormatInt(*ms, 10))
			q.scope[name] = isoTime(*ms)
		}
	}
}

// asked is the window the query reads. Both ends must be set.
func (q *query) asked() span {
	since, _ := strconv.ParseInt(q.params.Get("since"), 10, 64)
	until, _ := strconv.ParseInt(q.params.Get("until"), 10, 64)
	return span{since, until}
}

// wholeHoursOf is a window as the hourly statistics round it: both ends down to the hour.
func wholeHoursOf(w span) span {
	hour := time.Hour.Milliseconds()
	return span{w.since - w.since%hour, w.until - w.until%hour}
}

// covered puts the window a read really covered in scope, and keeps the one asked for when they differ.
func (q *query) covered(w span) { covered(q.scope, w) }

func covered(scope map[string]any, w span) {
	effective(scope, "since", "requestedSince", w.since)
	effective(scope, "until", "requestedUntil", w.until)
}

func effective(scope map[string]any, name, requested string, ms int64) {
	got := isoTime(ms)
	if asked, ok := scope[name].(string); ok && asked != got {
		scope[requested] = asked
	}
	scope[name] = got
}

// span is a stretch of time in epoch milliseconds: from since up to, not including, until.
type span struct{ since, until int64 }

// unknownIn is the part of a window no records cover, nil when there is none. Hours before rolledUntil come from
// rollups and those from rawFrom on from raw rows; nothing is known about any in between.
func unknownIn(window span, rolledUntil, rawFrom *int64) *span {
	if rawFrom == nil {
		return nil
	}
	gap := span{window.since, min(window.until, *rawFrom)}
	if rolledUntil != nil {
		gap.since = max(window.since, *rolledUntil)
	}
	if gap.since >= gap.until {
		return nil
	}
	return &gap
}

// describe names the unknown part of a window in an answer. It adds nothing when everything is known.
func (gap *span) describe(out map[string]any) {
	if gap != nil {
		out["unknownSince"], out["unknownUntil"] = isoTime(gap.since), isoTime(gap.until)
	}
}

// flag warns that an answer has an unknown part.
func (gap *span) flag(env *envelope) {
	if gap != nil {
		if env.Quality == nil {
			env.Quality = map[string]any{}
		}
		gap.describe(env.Quality)
		env.Notes = append(env.Notes, "Nothing is known about the time between quality.unknownSince and quality.unknownUntil: no observations there does not mean silence.")
	}
}

// partHours is how long a window an oversized hourly answer suggests instead. Ten days fit, whatever the counts are.
const partHours = 240

// parts splits a window of hours whose answer is too large into ones that fit. They start at the oldest hour kept,
// so they cannot tell of the lost ones before it.
type parts struct {
	span
	lost *span
}

// instead names the first part and how to go on from it. It is nil for a window too short to split.
func (p *parts) instead() *callError {
	if p == nil {
		return nil
	}
	hour := time.Hour.Milliseconds()
	hours := min(partHours, (p.until-p.since)/hour/2)
	if hours < 1 {
		return nil
	}
	first := span{p.since, min(p.until, p.since+hours*hour)}
	out := &callError{Code: codeTooLarge, TryInstead: first.arguments(), Message: fmt.Sprintf(
		"%s Keep the other arguments and use since %s and until %s. Then go on in %d-hour windows, each until being the next since, ending at %s. Active observers, areas and scopes are distinct counts and cannot be added up across the parts.",
		tooLarge, isoTime(first.since), isoTime(first.until), hours, isoTime(p.until))}
	if p.lost != nil {
		out.Message += " " + notKept(p.lost)
		out.Quality = map[string]any{"coverage": coveragePartial, "reason": clippedByRetention}
		p.lost.describe(out.Quality)
	}
	return out
}

func notKept(lost *span) string {
	return fmt.Sprintf("Hourly statistics from %s to %s are not kept any more: that time was not measured, which does not mean it was quiet.", isoTime(lost.since), isoTime(lost.until))
}

// arguments are a window as since and until.
func (w span) arguments() map[string]string {
	return map[string]string{"since": isoTime(w.since), "until": isoTime(w.until)}
}

// pinnedNote goes with a page whose call repeated the window of the first. The cursor carries that window, so a
// relative since does not move between pages.
const pinnedNote = "The cursor keeps the window of its first page; the range, since or until sent with it was not applied."

var ageSpec = regexp.MustCompile(`^(\d{1,5})(m|h|d|w)$`)

// parseWhen reads an age (24h, 7d), a date or an ISO 8601 time as epoch milliseconds. Times count from the Unix
// epoch, which also keeps an age from overflowing.
func parseWhen(name, v string, now time.Time) (int64, error) {
	tooOld := errInvalid("%s must not be before 1970.", name)
	if m := ageSpec.FindStringSubmatch(strings.ToLower(v)); m != nil {
		n, _ := strconv.Atoi(m[1])
		unit := map[string]time.Duration{"m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour}[m[2]]
		if time.Duration(n) > now.Sub(time.Unix(0, 0))/unit {
			return 0, tooOld
		}
		return now.Add(-time.Duration(n) * unit).UnixMilli(), nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			if t.Unix() < 0 {
				return 0, tooOld
			}
			return t.UnixMilli(), nil
		}
	}
	return 0, errInvalid("%s must be an age such as 24h or 7d, a date such as 2026-01-31, or an ISO 8601 time.", name)
}

const maxAreaCodes = 50

var iataCode = regexp.MustCompile(`^[A-Z0-9]{2,8}$`)

// inArea starts a query limited to the area arguments. Leaving both out means the whole server; one that names
// nothing is an error.
func (s *service) inArea(ctx context.Context, in areaInput) (*query, error) {
	q := newQuery()
	switch {
	case in.IATA != nil && in.Region != nil:
		return nil, errInvalid("Give iata or region, not both.")
	case in.IATA != nil:
		codes, err := s.codes(ctx, "iata", *in.IATA, maxAreaCodes)
		if err != nil {
			return nil, err
		}
		q.scope["iata"] = codes
		q.params.Set("iatas", strings.Join(codes, ","))
	case in.Region != nil && *in.Region == "":
		return nil, errInvalid("region must name at least one area.")
	case in.Region != nil:
		slug, err := s.regionSlug(ctx, *in.Region)
		if err != nil {
			return nil, err
		}
		q.scope["region"] = slug
		q.params.Set("region", slug)
	default:
		q.scope["area"] = "all areas on this server"
	}
	return q, nil
}

// codes reads a comma-separated list of 1 to max IATA codes that the server must know. A list with no code in
// it is an error, never "everywhere". One unknown code fails the whole list, so a typing mistake is not
// mistaken for a quiet area.
func (s *service) codes(ctx context.Context, name, value string, max int) ([]string, error) {
	var codes, unknown []string
	for part := range strings.SplitSeq(value, ",") {
		code := strings.ToUpper(strings.TrimSpace(part))
		if code == "" || slices.Contains(codes, code) {
			continue
		}
		if !iataCode.MatchString(code) {
			return nil, errInvalid("%q is not an IATA code. Use beacon_list_areas to see valid codes.", part)
		}
		codes = append(codes, code)
	}
	if len(codes) == 0 {
		return nil, errInvalid("%s must name at least one area.", name)
	}
	if len(codes) > max {
		return nil, errInvalid("%s takes at most %d IATA codes.", name, max)
	}
	known, err := s.iataCodes(ctx)
	if err != nil {
		return nil, err
	}
	for _, c := range codes {
		if slices.Contains(known, c) {
			continue
		}
		isNew := false
		if len(unknown) < 2 { // two that are not there settle it
			if isNew, err = s.newArea(ctx, c); err != nil {
				return nil, err
			}
		}
		if !isNew {
			unknown = append(unknown, c)
		}
	}
	if len(unknown) > 0 {
		return nil, unknownArea(unknown...)
	}
	return codes, nil
}

// areaNamed works out whether a value is an IATA code or a region slug, using the server's own lists.
func (s *service) areaNamed(ctx context.Context, name, value string) (url.Values, string, error) {
	if len(value) > 64 || strings.ContainsAny(value, "/?#&= ,") {
		return nil, "", errInvalid("%s must be one IATA code or region slug. Use beacon_list_areas.", name)
	}
	known, err := s.iataCodes(ctx)
	if err != nil {
		return nil, "", err
	}
	code := strings.ToUpper(value)
	if slices.Contains(known, code) {
		return url.Values{"iatas": {code}}, code, nil
	}
	slug, err := s.regionSlug(ctx, value)
	if err == nil {
		return url.Values{"region": {slug}}, slug, nil
	}
	var unknown *verdict
	if errors.As(err, &unknown) && iataCode.MatchString(code) {
		if isNew, lookErr := s.newArea(ctx, code); lookErr != nil {
			return nil, "", lookErr
		} else if isNew {
			return url.Values{"iatas": {code}}, code, nil
		}
	}
	return nil, "", err
}

// newArea asks about one code that is not in the server's list. An area exists from its first packet, but the list
// is cached and can lack it for an hour.
func (s *service) newArea(ctx context.Context, code string) (bool, error) {
	_, err := s.get(ctx, "/iatas/"+code, nil)
	var ce *callError
	if errors.As(err, &ce) && ce.Code == codeNotFound {
		return false, nil
	}
	return err == nil, err
}

// regionSlug finds a region by its slug, ignoring case.
func (s *service) regionSlug(ctx context.Context, value string) (string, error) {
	slugs, err := s.regionSlugs(ctx)
	if err != nil {
		return "", err
	}
	for _, slug := range slugs {
		if strings.EqualFold(slug, value) {
			return slug, nil
		}
	}
	return "", unknownArea(cleanString(value, 80))
}

func unknownArea(names ...string) error {
	return &verdict{envelope{Status: "not_found", Reason: "unknown_area", UnknownAreas: names,
		Summary: "This server has no area " + quote(strings.Join(names, ", ")) + ". beacon_list_areas with search finds codes and regions by name."}}
}

// iataCodes are the codes the server has an area for, including areas without traffic.
func (s *service) iataCodes(ctx context.Context) ([]string, error) {
	var rows []struct {
		IATA string `json:"iata"`
	}
	err := s.registry(ctx, "/iatas", &rows)
	codes := make([]string, len(rows))
	for i, r := range rows {
		codes[i] = r.IATA
	}
	return codes, err
}

func (s *service) regionSlugs(ctx context.Context) ([]string, error) {
	var rows []struct {
		Slug string `json:"slug"`
	}
	err := s.registry(ctx, "/regions", &rows)
	slugs := make([]string, len(rows))
	for i, r := range rows {
		slugs[i] = r.Slug
	}
	return slugs, err
}
