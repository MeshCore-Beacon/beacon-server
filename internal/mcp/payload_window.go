// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"net/url"
	"strconv"
	"time"
)

// pinPayloadStart validates the actual overview bounds and pins only the
// supported lower bound. The existing REST breakdown has no until parameter.
func pinPayloadStart(q url.Values, overview map[string]any) error {
	parse := func(value any) (int64, bool) {
		switch v := value.(type) {
		case json.Number:
			ms, err := v.Int64()
			return ms, err == nil
		case string:
			t, err := time.Parse(time.RFC3339Nano, v)
			return t.UnixMilli(), err == nil && t.Nanosecond() == 0
		default:
			return 0, false
		}
	}
	since, startOK := parse(overview["since"])
	until, endOK := parse(overview["until"])
	hour := int64(time.Hour / time.Millisecond)
	if !startOK || !endOK || since >= until || since%hour != 0 || until%hour != 0 || until-since != 24*hour {
		return &callError{Code: codeInternal, Message: "The overview did not supply a valid 24-hour UTC window; the payload breakdown cannot be aligned."}
	}
	q.Set("since", strconv.FormatInt(since, 10))
	return nil
}
