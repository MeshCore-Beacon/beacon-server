// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"io/fs"
	"log/slog"
	"sort"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// The MCP skills extension: short guides a client can load on demand. Each skill is one SKILL.md,
// listed by skills/list and read with resources/read.
const skillsExtension = "io.modelcontextprotocol/skills"

//go:embed skills/*/SKILL.md
var skillFiles embed.FS

type skillResourceRef struct {
	URI    string `json:"uri"`
	Digest string `json:"digest"`
	Size   int    `json:"size"`
}

type skillEntry struct {
	URI         string             `json:"uri"`
	Frontmatter map[string]string  `json:"frontmatter"`
	Resources   []skillResourceRef `json:"resources"`
	body        string
}

// The skills never change while the server runs, so clients may cache them.
const skillTTLMs = 3600000

type skillsListParams struct {
	sdk.ParamsBase
	Cursor string `json:"cursor,omitempty"`
}

type skillsGetParams struct {
	sdk.ParamsBase
	URI string `json:"uri"`
}

type skillsListResult struct {
	sdk.ResultBase
	ResultType string        `json:"resultType"`
	Skills     []*skillEntry `json:"skills"`
	TTLMs      int           `json:"ttlMs"`
	CacheScope string        `json:"cacheScope"`
}

type skillsGetResult struct {
	sdk.ResultBase
	ResultType string      `json:"resultType"`
	Skill      *skillEntry `json:"skill"`
	TTLMs      int         `json:"ttlMs"`
	CacheScope string      `json:"cacheScope"`
}

// loadSkills reads the embedded skills. A skill whose folder and frontmatter name differ is skipped,
// because the extension requires them to match.
func loadSkills() []*skillEntry {
	var out []*skillEntry
	dirs, _ := fs.ReadDir(skillFiles, "skills")
	for _, d := range dirs {
		raw, err := skillFiles.ReadFile("skills/" + d.Name() + "/SKILL.md")
		if err != nil {
			continue
		}
		fm := frontmatter(string(raw))
		if fm["name"] != d.Name() || fm["description"] == "" {
			slog.Error("mcp: skipping a skill with bad frontmatter", "component", "mcp", "skill", d.Name())
			continue
		}
		sum := sha256.Sum256(raw)
		uri := "skill://" + d.Name() + "/SKILL.md"
		out = append(out, &skillEntry{
			URI: uri, Frontmatter: fm, body: string(raw),
			Resources: []skillResourceRef{{URI: uri, Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: len(raw)}},
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].URI < out[j].URI })
	return out
}

// frontmatter reads the flat key: value block at the top of a SKILL.md.
func frontmatter(doc string) map[string]string {
	fm := map[string]string{}
	rest, ok := strings.CutPrefix(doc, "---\n")
	if !ok {
		return fm
	}
	block, _, ok := strings.Cut(rest, "\n---\n")
	if !ok {
		return fm
	}
	for _, line := range strings.Split(block, "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			fm[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return fm
}

func (s *service) registerSkills() {
	s.skills = loadSkills()
	for _, sk := range s.skills {
		s.server.AddResource(&sdk.Resource{
			URI: sk.URI, Name: sk.Frontmatter["name"], Description: sk.Frontmatter["description"],
			MIMEType: "text/markdown", Size: int64(len(sk.body)),
		}, s.readResource)
	}
	err := sdk.AddReceivingCustomMethod(s.server, "skills/list",
		func(context.Context, *sdk.ServerSession, *skillsListParams) (*skillsListResult, error) {
			return &skillsListResult{ResultType: "complete", Skills: s.skills, TTLMs: skillTTLMs, CacheScope: "public"}, nil
		})
	if err == nil {
		err = sdk.AddReceivingCustomMethod(s.server, "skills/get",
			func(_ context.Context, _ *sdk.ServerSession, p *skillsGetParams) (*skillsGetResult, error) {
				for _, sk := range s.skills {
					if p != nil && sk.URI == p.URI {
						return &skillsGetResult{ResultType: "complete", Skill: sk, TTLMs: skillTTLMs, CacheScope: "public"}, nil
					}
				}
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "No skill is served at that URI."}
			})
	}
	if err != nil {
		slog.Error("mcp: skills methods not registered", "component", "mcp", "error", err)
	}
}

func (s *service) skillResource(uri string) (body, mime string, ok bool) {
	for _, sk := range s.skills {
		if sk.URI == uri {
			return sk.body, "text/markdown", true
		}
	}
	return "", "", false
}
