// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import "strings"

// projectRows is deliberately limited to list identity fields, not path or
// evidence results. Callers must explicitly ask to omit data.
func projectionFields(spec string, summary bool) (map[string]bool, error) {
	if spec == "" {
		return nil, nil
	}
	if summary {
		return nil, errInvalid("fields cannot be combined with summaryOnly=true.")
	}
	keys := map[string]bool{"id": true, "name": true, "displayName": true, "nodeTypeName": true}
	for _, k := range strings.Split(spec, ",") {
		k = strings.TrimSpace(k)
		if !fieldName.MatchString(k) {
			return nil, errInvalid("fields must contain comma-separated field names.")
		}
		keys[k] = true
	}
	return keys, nil
}

func projectRows(env *envelope, fields string, summary bool) error {
	keys, err := projectionFields(fields, summary)
	if err != nil {
		return err
	}
	if keys != nil {
		if rows, ok := env.Data.([]any); ok {
			seen := map[string]bool{}
			for i, v := range rows {
				row, ok := v.(map[string]any)
				if !ok {
					continue
				}
				out := map[string]any{}
				for k, value := range row {
					if keys[k] {
						out[k] = value
						seen[k] = true
					}
				}
				rows[i] = out
			}
			env.Notes = append(env.Notes, "Only requested and identity fields that were present in the response are shown. Omitted fields are not evidence of absence.")
			if len(rows) > 0 {
				var absent []string
				for _, field := range strings.Split(fields, ",") {
					field = strings.TrimSpace(field)
					if !seen[field] && !contains(absent, field) {
						absent = append(absent, field)
					}
				}
				if len(absent) > 0 {
					env.Notes = append(env.Notes, "Requested fields not present on any returned row (check spelling or availability): "+strings.Join(absent, ", ")+".")
				}
			}
		}
	}
	if summary {
		env.Data = nil
		env.DataOmitted = true
		env.Notes = append(env.Notes, "Data rows omitted at the caller's request; the summary is not necessarily a total count.")
		if env.Page != nil && env.Page.HasMore {
			env.Notes = append(env.Notes, "Continuing from this cursor skips the omitted rows. Repeat this page without summaryOnly to retrieve them.")
		}
	}
	return nil
}
