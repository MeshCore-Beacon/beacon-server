// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

// payloadTypes are the names api.PayloadTypeFromString accepts; TestPayloadTypesMatchTheServer keeps them in step.
var payloadTypes = []string{"advert", "grp_txt", "grp_data", "txt_msg", "request", "response", "anon_req", "ack", "path", "trace", "multipart", "control", "raw_custom"}

var routeTypeIDs = map[string]string{"transport_flood": "0", "flood": "1", "direct": "2", "transport_direct": "3"}

func trafficTools() []*tool {
	return []*tool{
		newTool("beacon_search_packets", "Search packets", "Recent packets, newest first; one row per packet. Backfill is one batch of observation rows, not pageable.",
			func(ctx context.Context, s *service, a *searchPacketsInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if a.AfterObservationId != nil {
					for _, check := range []struct {
						name string
						set  bool
					}{{"since", a.Since != ""}, {"until", a.Until != ""}, {"hashPrefix", a.HashPrefix != ""}, {"cursor", a.Cursor != ""}} {
						if check.set {
							return nil, errInvalid("afterObservationId cannot be combined with %s.", check.name)
						}
					}
					q.Set("afterObservationId", strconv.Itoa(valueOr(a.AfterObservationId, 0)))
					setStr(q, "payloadTypeName", a.PayloadType)
					setStr(q, "scope", a.Scope)
					if v := a.RouteType; v != "" {
						q.Set("routeType", routeTypeIDs[v])
					}
					scope["afterObservationId"] = valueOr(a.AfterObservationId, 0)
					scope["countType"] = "observations"
					q.Set("limit", strconv.Itoa(valueOr(a.Limit, defaultLimit)+1))
					if err := s.validateAreaQuery(ctx, q); err != nil {
						return nil, err
					}
					scope["effectiveQuery"] = q
					scope["limit"] = valueOr(a.Limit, defaultLimit)
					raw, err := s.get(ctx, "/packets/backfill", q)
					if err != nil {
						return nil, err
					}
					return backfillResult(raw, a, scope)
				}
				if err := window(a.Since, a.Until, q, scope, 0, false); err != nil {
					return nil, err
				}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				setStr(q, "payloadTypeName", a.PayloadType)
				setStr(q, "scope", a.Scope)
				if prefix := a.HashPrefix; prefix != "" {
					if len(prefix) < 4 || len(prefix) > 16 || !hexSpec.MatchString(prefix) {
						return nil, errInvalid("hashPrefix must be 4-16 hex characters.")
					}
					q.Set("hashPrefix", strings.ToLower(prefix))
				}
				if v := a.RouteType; v != "" {
					q.Set("routeType", routeTypeIDs[v])
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/packets", q)
				if err != nil {
					return nil, err
				}
				env, err := respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "packet(s)")
				if err != nil {
					return nil, err
				}
				// The REST hash-prefix endpoint and some fallback area queries
				// expose a timestamp-only cursor. Do not imply tie-safe replay.
				if env.Page != nil && env.Page.HasMore {
					cursor, _ := base64.RawURLEncoding.DecodeString(env.Page.NextCursor)
					if strings.HasPrefix(string(cursor), "cursor=") {
						scope["paginationMode"] = "timestamp_only"
						env.Notes = append(env.Notes, "The upstream timestamp-only cursor may omit packets sharing the page-boundary millisecond. This is not a lossless export.")
					} else if strings.HasPrefix(string(cursor), "pageCursor=") {
						scope["paginationMode"] = "opaque_keyset"
					}
				}
				return env, nil
			},
			enumConstraint("payloadType", payloadTypes),
			enumConstraint("routeType", []string{"transport_flood", "flood", "direct", "transport_direct"}),
			intConstraint("afterObservationId", 0, 1<<53-1),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_packet", "Get a packet", "Packet header, decoded summary, scope, observers, signal and paths; brokers are MQTT sources.",
			func(ctx context.Context, s *service, a *getPacketInput) (*envelope, error) {
				// People and models paste hashes shortened, upper-cased or with an ellipsis.
				hash := strings.ToLower(strings.TrimRight(strings.TrimPrefix(strings.TrimSpace(a.Hash), "0x"), ".…"))
				if !hexSpec.MatchString(hash) || len(hash) < 4 || len(hash) > 64 {
					return nil, errInvalid("hash must be a packet hash in hex, or at least its first 4 characters.")
				}
				raw, err := s.get(ctx, "/packets/"+hash, nil)
				var ce *callError
				if errors.As(err, &ce) && (ce.Code == codeNotFound || ce.Code == codeInvalidArgument) && len(hash) <= 16 {
					// Not a full hash: look it up as a prefix.
					found, ferr := s.get(ctx, "/packets", url.Values{"hashPrefix": {hash}, "limit": {"6"}})
					if ferr != nil {
						return nil, ferr
					}
					items, more, ferr := decodePacketCandidates(found, hash)
					if ferr != nil {
						return nil, ferr
					}
					switch {
					case len(items) == 0:
						return &envelope{Status: "not_found", Summary: "No packet has a hash starting with " + quote(hash) + "."}, nil
					case len(items) == 1 && !more:
						full, _ := items[0]["packetHash"].(string)
						hash = strings.ToLower(full)
						raw, err = s.get(ctx, "/packets/"+hash, nil)
					default:
						candidates := []map[string]any{}
						sh := shaped{}
						for i, item := range items {
							if i == maxCandidates {
								break
							}
							candidate := keep(item, "packetHash", "payloadTypeName", "lastHeardAt", "observationCount")
							candidates = append(candidates, sh.walk("", candidate, true).(map[string]any))
						}
						env := &envelope{Status: "ambiguous", Candidates: candidates,
							Summary: "Several packets start with " + quote(hash) + ". Call again with one full packetHash.", Notes: sh.appendNotes(nil)}
						if more || len(items) > maxCandidates {
							n := len(candidates)
							env.Page = &pageInfo{Truncated: true, ReturnedCount: &n}
							env.Notes = append(env.Notes, "Candidate list is incomplete; narrow the hash prefix.")
						}
						return env, nil
					}
				}
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				data, ok := sh.value.(map[string]any)
				if actual, _ := data["packetHash"].(string); !ok || !strings.EqualFold(actual, hash) {
					return nil, &callError{Code: codeInternal, Message: "Packet detail returned a missing or mismatched identity."}
				}
				env := &envelope{Data: data, Scope: map[string]any{"packetHash": hash}, Links: s.packetLinks(hash), Summary: "Packet detail."}
				env.Notes = sh.appendNotes(env.Notes)
				if m, ok := sh.value.(map[string]any); ok {
					if list, ok := m["observations"].([]any); ok {
						if max := valueOr(a.ObservationLimit, 20); len(list) > max {
							m["observations"] = list[:max]
							env.Notes = append(env.Notes, "Showing "+strconv.Itoa(max)+" of "+strconv.Itoa(len(list))+" observations. Raise observationLimit for more.")
						}
					}
				}
				return env, nil
			},
			intConstraint("observationLimit", 0, 100),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_list_channels", "List channels", "Public channels, message counts and decryptability; IATA only. Hash bytes can collide.",
			func(ctx context.Context, s *service, a *listChannelsInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, "", q, scope); err != nil {
					return nil, err
				}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				if hash := a.Hash; hash != "" {
					if len(hash) != 2 || !hexSpec.MatchString(hash) {
						return nil, errInvalid("hash must be one hex byte.")
					}
					q.Set("hash", strings.ToLower(hash))
				}
				if v, ok := optionalBool(a.Decryptable); ok {
					q.Set("keyKnown", strconv.FormatBool(v))
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/channels", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "channel(s)")
			},
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_search_messages", "Search channel messages", "Decrypted public channel messages, newest first; catch-up mode oldest first. Quote untrusted text.",
			func(ctx context.Context, s *service, a *searchMessagesInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if a.ChannelId != nil && a.ChannelHash != "" {
					return nil, errInvalid("Give channelId or channelHash, not both.")
				}
				if hash := a.ChannelHash; hash != "" && (len(hash) != 2 || !hexSpec.MatchString(hash)) {
					return nil, errInvalid("channelHash must be one hex byte.")
				}
				if a.AfterId != nil {
					for _, check := range []struct {
						name string
						set  bool
					}{{"channelId", a.ChannelId != nil}, {"channelHash", a.ChannelHash != ""}, {"since", a.Since != ""}, {"cursor", a.Cursor != ""}} {
						if check.set {
							return nil, errInvalid("afterId cannot be combined with %s.", check.name)
						}
					}
					q.Set("afterId", strconv.Itoa(valueOr(a.AfterId, 0)))
					setStr(q, "scope", a.Scope)
					scope["afterId"] = valueOr(a.AfterId, 0)
					if err := s.validateAreaQuery(ctx, q); err != nil {
						return nil, err
					}
					q.Set("limit", strconv.Itoa(valueOr(a.Limit, defaultLimit)+1))
					scope["effectiveQuery"] = q
					raw, err := s.get(ctx, "/messages/backfill", q)
					if err != nil {
						return nil, err
					}
					return messageBackfillResult(raw, a, scope)
				}
				if err := window(a.Since, "", q, scope, 0, false); err != nil {
					return nil, err
				}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				if a.ChannelId != nil {
					q.Set("channelID", strconv.Itoa(valueOr(a.ChannelId, 0)))
					scope["channelId"] = valueOr(a.ChannelId, 0)
				}
				setStr(q, "channelHash", a.ChannelHash)
				setStr(q, "scope", a.Scope)
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/messages", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "message(s)")
			},
			intConstraint("channelId", 1, 1<<31-1),
			intConstraint("afterId", 0, 1<<53-1),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_search_routes", "Search routes", "Saved multi-hop routes or segments between hop hashes. Historical evidence, not current reachability.",
			func(ctx context.Context, s *service, a *searchRoutesInput) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{}
				if err := area(a.IATA, "", q, scope); err != nil {
					return nil, err
				}
				from, to := a.From, a.To
				if (from == "") != (to == "") {
					return nil, errInvalid("Give both from and to, or neither.")
				}
				for _, hash := range []string{from, to} {
					if hash != "" && (len(hash) < 2 || len(hash) > 8 || len(hash)%2 != 0 || !hexSpec.MatchString(hash)) {
						return nil, errInvalid("from and to must be 1-4 byte hex hop hashes.")
					}
				}
				cross, _ := optionalBool(a.CrossArea)
				if from != "" && (a.Cursor != "" || a.HopCount != nil) {
					return nil, errInvalid("cursor and hopCount apply only to saved-route listing, without from and to.")
				}
				if cross && len(canonicalAreaSet(strings.Split(q.Get("iatas"), ","))) < 2 {
					return nil, errInvalid("crossArea needs at least two distinct IATA codes.")
				}
				path := "/routes"
				switch {
				case from != "" && cross:
					path = "/routes/cross"
					q.Set("fromHash", from)
					q.Set("toHash", to)
				case from != "":
					path = "/routes/search"
					q.Set("from", from)
					q.Set("to", to)
				default:
					if cross {
						return nil, errInvalid("crossArea needs from and to.")
					}
					q.Set("limit", strconv.Itoa(valueOr(a.Limit, defaultLimit)+1))
					if a.HopCount != nil {
						q.Set("hopCount", strconv.Itoa(valueOr(a.HopCount, 0)))
					}
				}
				if from != "" {
					scope["from"], scope["to"] = from, to
				}
				dir := orDefault(a.Direction, "out")
				if from == "" && a.Direction != "" {
					return nil, errInvalid("direction needs from and to.")
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				if from == "" {
					return s.listRoutePage(ctx, a, q, scope)
				}
				scope["direction"] = dir
				scope["effectiveQuery"] = q
				if dir != "out" {
					queries := map[string]any{}
					scope["effectiveQuery"] = queries
					fromKey, toKey := "from", "to"
					if cross {
						fromKey, toKey = "fromHash", "toHash"
					}
					out := map[string]any{}
					total := 0
					for _, d := range []string{"out", "in"} {
						if dir != "either" && dir != d {
							continue
						}
						dq := url.Values{}
						for k, v := range q {
							dq[k] = v
						}
						if d == "in" {
							dq.Set(fromKey, to)
							dq.Set(toKey, from)
						}
						queries[d] = dq
						raw, err := s.get(ctx, path, dq)
						if err != nil {
							return nil, err
						}
						sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
						if err != nil {
							return nil, err
						}
						list, page := truncateList(sh.value, valueOr(a.Limit, defaultLimit))
						out[d], total = list, total+count(list)
						if page != nil {
							scope[d+"Truncated"] = true
						}
					}
					return &envelope{Data: out, Scope: scope, Notes: []string{untrustedNote},
						Summary: strconv.Itoa(total) + " route(s). out is from to to, in is the reverse."}, nil
				}
				raw, err := s.get(ctx, path, q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "route(s)")
			},
			enumConstraint("direction", []string{"out", "in", "either"}),
			intConstraint("hopCount", 1, 64),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_list_area_carriers", "Relays between two areas", "One-way flood advert relays between area groups; share of crossings and path position (0 sender, 1 observer).",
			func(ctx context.Context, s *service, a *listAreaCarriersInput) (*envelope, error) {
				side := func(name, value string) (string, error) {
					var codes []string
					for _, part := range strings.Split(value, ",") {
						if code := strings.ToUpper(strings.TrimSpace(part)); code != "" {
							if !iataCode.MatchString(code) {
								return "", errInvalid("%q is not an IATA code.", part)
							}
							codes = append(codes, code)
						}
					}
					if len(codes) == 0 || len(codes) > 10 {
						return "", errInvalid("%s takes 1 to 10 IATA codes.", name)
					}
					return strings.Join(codes, ","), nil
				}
				from, err := side("from", a.From)
				if err != nil {
					return nil, err
				}
				to, err := side("to", a.To)
				if err != nil {
					return nil, err
				}
				if err := s.validateAreaSides(ctx, from, to, true); err != nil {
					return nil, err
				}
				hours := valueOr(a.Hours, 24)
				q := url.Values{"fromIata": {from}, "toIata": {to}, "hours": {strconv.Itoa(hours)}, "limit": {strconv.Itoa(valueOr(a.Limit, 15))}}
				raw, err := s.get(ctx, "/routes/carriers", q)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, true)
				if err != nil {
					return nil, err
				}
				env := &envelope{Data: sh.value, Scope: map[string]any{"from": from, "to": to, "hours": hours}, Notes: []string{untrustedNote,
					"A relay is named by a short path hash that several relays can share: exact and likely matches name one relay, ambiguous ones list candidates and none of them may be right."}}
				data, ok := sh.value.(map[string]any)
				if !ok || len(data) == 0 {
					return nil, &callError{Code: codeInternal, Message: "Carrier analysis returned a malformed object."}
				}
				num := func(v any) float64 {
					n, _ := v.(json.Number)
					f, _ := n.Float64()
					return f
				}
				if packets, ok := finiteNumber(data["packets"]); !ok || packets < 0 {
					return nil, &callError{Code: codeInternal, Message: "Carrier analysis returned an invalid packet count."}
				}
				packets := num(data["packets"])
				carriers, _ := data["carriers"].([]any)
				switch {
				case packets == 0:
					env.Summary = "No advert sent on the from side was heard on the to side in the window."
				case len(carriers) == 0:
					env.Summary = strconv.Itoa(int(packets)) + " advert(s) crossed, but no relay on their paths could be read."
				default:
					top, _ := carriers[0].(map[string]any)
					share := num(top["share"])
					env.Summary = strconv.Itoa(int(packets)) + " advert(s) crossed in " + strconv.Itoa(hours) + " hours; the busiest relay was on " + strconv.Itoa(int(share*100+0.5)) + "% of them."
				}
				return env, nil
			},
			intConstraint("hours", 1, 72),
			intConstraint("limit", 1, 30)),
		newTool("beacon_analyze_crossings", "Crossings between two groups of areas", "Two-way flood crossings: far-side first hops, near-side last hops, bridges and repeaters per packet. Report shareOf; only uniquely matched hashes count.",
			func(ctx context.Context, s *service, a *analyzeCrossingsInput) (*envelope, error) {
				sideA, err := sideCodes(a.SideA, "sideA", 20)
				if err != nil {
					return nil, err
				}
				sideB, err := sideCodes(a.SideB, "sideB", 20)
				if err != nil {
					return nil, err
				}
				if err := s.validateAreaSides(ctx, sideA, sideB, false); err != nil {
					return nil, err
				}
				hours := valueOr(a.Hours, 24)
				raw, err := s.get(ctx, "/routes/crossings", url.Values{"sideA": {sideA}, "sideB": {sideB}, "hours": {strconv.Itoa(hours)}})
				if err != nil {
					return nil, err
				}
				env, data, err := analysisEnvelope(raw, map[string]any{"sideA": sideA, "sideB": sideB, "hours": hours})
				if err != nil {
					return nil, err
				}
				if want, _ := optionalBool(a.Map); !want {
					if _, ok := data["map"]; ok {
						delete(data, "map")
						data["mapAvailable"] = "Call again with map true for the links and numbered nodes."
					}
				}
				if packets, ok := finiteNumber(data["crossingPackets"]); !ok || packets < 0 {
					return nil, &callError{Code: codeInternal, Message: "Crossing analysis returned an invalid packet count."}
				}
				packets := int(jsonNum(data["crossingPackets"]))
				if packets == 0 {
					env.Summary = "No flood packet was heard on both sides in the window."
					return env, nil
				}
				env.Summary = fmt.Sprintf("%d packet(s) were heard on both sides (%d from side A, %d from side B, %d unclear); %d%% of hops could be matched to one repeater.",
					packets, int(jsonNum(data["aToB"])), int(jsonNum(data["bToA"])), int(jsonNum(data["unclearDirection"])), int(100*jsonNum(data["hopsMatchedShare"])+0.5))
				if list, _ := data["repeaters"].([]any); len(list) > 0 {
					top, _ := list[0].(map[string]any)
					name, _ := top["name"].(string)
					env.Summary += fmt.Sprintf(" Most often on crossing paths: %s (%d%%).", quote(name), int(100*jsonNum(top["share"])+0.5))
				}
				return env, nil
			},
			intConstraint("hours", 1, 72)),
		newTool("beacon_repeater_reach", "How far a repeater's packets get", "Flood packets with repeater as first hop: areas, hop histogram, farthest placed observer by direction. Only hashes unique within 300 km; straight-line distances.",
			func(ctx context.Context, s *service, a *repeaterReachInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				hours := valueOr(a.Hours, 24)
				q := url.Values{"hours": {strconv.Itoa(hours)}}
				scope := entityScope("node", e)
				scope["hours"] = hours
				if a.MaxHops != nil {
					q.Set("maxHops", strconv.Itoa(valueOr(a.MaxHops, 0)))
					scope["maxHops"] = valueOr(a.MaxHops, 0)
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/reach", q)
				if err != nil {
					return nil, err
				}
				env, data, err := analysisEnvelope(raw, scope)
				if err != nil {
					return nil, err
				}
				if want, _ := optionalBool(a.Map); !want {
					delete(data, "observers")
				}
				if packets, ok := finiteNumber(data["packets"]); !ok || packets < 0 {
					return nil, &callError{Code: codeInternal, Message: "Reach analysis returned an invalid packet count."}
				}
				packets := int(jsonNum(data["packets"]))
				areas, _ := data["areas"].([]any)
				switch {
				case packets == 0:
					env.Summary = "No flood packet with this repeater as its first hop was found in the window."
				case data["farthestKm"] == nil:
					env.Summary = fmt.Sprintf("%d packet(s) went through it first and were heard in %d area(s); no observer that heard them has a known position.", packets, len(areas))
				default:
					env.Summary = fmt.Sprintf("%d packet(s) went through it first and were heard in %d area(s); the farthest placed observer was %.0f km away.", packets, len(areas), jsonNum(data["farthestKm"]))
				}
				return env, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			intConstraint("hours", 1, 72),
			intConstraint("maxHops", 1, 63),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_get_route_evidence", "Route evidence", "Stored observations for an exact route; use iata and pathKey from beacon_search_routes.",
			func(ctx context.Context, s *service, a *getRouteEvidenceInput) (*envelope, error) {
				iata, key := strings.ToUpper(a.IATA), strings.ToLower(a.PathKey)
				if !api.ValidRouteEvidenceKey(iata, key) {
					return nil, errInvalid("iata must be an IATA code and pathKey 32 hex characters, both from a beacon_search_routes row.")
				}
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{"iata": iata, "pathKey": key}
				if a.Range != "" && (a.Since != "" || a.Until != "") {
					return nil, errInvalid("Give range, or since and until, not both.")
				}
				if a.Cursor != "" {
					// The cursor pins the window of the first page; sending one again is refused.
					if err := applyCursor(a.Cursor, q); err != nil {
						return nil, err
					}
				} else {
					setStr(q, "range", a.Range)
					if a.Since != "" || a.Until != "" {
						if err := window(a.Since, a.Until, q, scope, 24*time.Hour, true); err != nil {
							return nil, err
						}
					}
				}
				if err := s.validateAreaCodes(ctx, iata, false); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/routes/"+iata+"/"+key+"/observations", q)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				_, page, err := checkedList(sh.value, true)
				if err != nil {
					return nil, err
				}
				if m, ok := sh.value.(map[string]any); ok {
					for _, k := range []string{"hasMore", "nextPageCursor", "nextCursor"} {
						delete(m, k)
					}
				}
				env := &envelope{Data: sh.value, Page: page, Scope: scope, Summary: "Stored reports for this route. They show what was heard in the window, not current reachability."}
				if sh.userText {
					env.Notes = append(env.Notes, untrustedNote)
				}
				return env, nil
			},
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_search_traces", "Search traces", "Trace and ping runs, newest first; use traceTag with beacon_get_trace.",
			func(ctx context.Context, s *service, a *searchTracesInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := window(a.Since, a.Until, q, scope, 0, false); err != nil {
					return nil, err
				}
				setStr(q, "type", a.Type)
				setStr(q, "scope", a.Scope)
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/traces", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "trace(s)")
			},
			enumConstraint("type", []string{"TRACE", "PING"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_trace", "Get a trace", "Packets in one trace run, per-hop signal and resolved route.",
			func(ctx context.Context, s *service, a *getTraceInput) (*envelope, error) {
				tag := strings.ToLower(a.Tag)
				if !hexSpec.MatchString(tag) || len(tag) > 32 {
					return nil, errInvalid("tag must be a hex trace tag from beacon_search_traces.")
				}
				raw, err := s.get(ctx, "/traces/"+tag, nil)
				if err != nil {
					return nil, err
				}
				return respondOne(raw, detailed(a.Detail, ""), map[string]any{"traceTag": tag}, "Trace detail.")
			},
			enumConstraint("detail", []string{"concise", "detailed"})),
	}
}

// sideCodes reads a comma-separated list of 1 to max IATA codes and returns it normalised.
func sideCodes(value, name string, max int) (string, error) {
	var codes []string
	for _, part := range strings.Split(value, ",") {
		if code := strings.ToUpper(strings.TrimSpace(part)); code != "" {
			if !iataCode.MatchString(code) {
				return "", errInvalid("%q is not an IATA code.", part)
			}
			codes = append(codes, code)
		}
	}
	if len(codes) == 0 || len(codes) > max {
		return "", errInvalid("%s takes 1 to %d IATA codes.", name, max)
	}
	return strings.Join(codes, ","), nil
}

func jsonNum(v any) float64 {
	n, _ := v.(json.Number)
	f, _ := n.Float64()
	return f
}

// analysisEnvelope shapes an analysis answer: its own notes move to the envelope, ahead of the
// warning about names, and the rest stays as data the caller may trim.
func analysisEnvelope(raw json.RawMessage, scope map[string]any) (*envelope, map[string]any, error) {
	sh, err := shape(raw, true)
	if err != nil {
		return nil, nil, err
	}
	data, ok := sh.value.(map[string]any)
	if !ok || len(data) == 0 {
		return nil, nil, &callError{Code: codeInternal, Message: "Analysis returned a missing or malformed object."}
	}
	env := &envelope{Data: data, Scope: scope}
	if notes, ok := data["notes"].([]any); ok {
		for _, n := range notes {
			if text, ok := n.(string); ok {
				env.Notes = append(env.Notes, text)
			}
		}
	}
	delete(data, "notes")
	env.Notes = sh.appendNotes(append(env.Notes, untrustedNote))
	return env, data, nil
}

// decodePacketCandidates checks the actual page before treating it as an empty
// or unique match. Never resolve a malformed or unrelated hash.
func decodePacketCandidates(raw json.RawMessage, prefix string) ([]map[string]any, bool, error) {
	bad := &callError{Code: codeInternal, Message: "Packet search returned a malformed candidate page."}
	var decoded map[string]any
	if err := decodeArguments(raw, &decoded); err != nil {
		return nil, false, bad
	}
	rows, page, err := checkedList(decoded, true)
	if err != nil || (page.HasMore && len(rows) == 0) {
		return nil, false, bad
	}
	items := make([]map[string]any, 0, len(rows))
	seen := map[string]bool{}
	for _, value := range rows {
		row, ok := value.(map[string]any)
		hash, _ := row["packetHash"].(string)
		hash = strings.ToLower(hash)
		if !ok || len(hash) < 8 || len(hash) > 64 || len(hash)%2 != 0 || !hexSpec.MatchString(hash) || !strings.HasPrefix(hash, prefix) || seen[hash] {
			return nil, false, bad
		}
		seen[hash] = true
		items = append(items, row)
	}
	return items, page.HasMore, nil
}
