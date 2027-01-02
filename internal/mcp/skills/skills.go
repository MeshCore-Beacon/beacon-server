// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package skills serves Beacon's short guides over the MCP skills extension. Each skill is one SKILL.md, listed
// by skills/list and read with resources/read, so a client loads only the one it needs.
package skills

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// Extension is the capability a server declares for these methods.
	Extension = "io.modelcontextprotocol/skills"
	// Scheme starts the address of every skill.
	Scheme = "skill://"
	// TTL is how long a client may keep a skill. They never change while the server runs.
	TTL = time.Hour
)

//go:embed */SKILL.md
var files embed.FS

type skill struct {
	URI         string            `json:"uri"`
	Frontmatter map[string]string `json:"frontmatter"`
	Resources   []resource        `json:"resources"`
	body        string
}

type resource struct {
	URI    string `json:"uri"`
	Digest string `json:"digest"`
	Size   int    `json:"size"`
}

type listParams struct {
	sdk.ParamsBase
	Cursor string `json:"cursor,omitempty"`
}

type getParams struct {
	sdk.ParamsBase
	URI string `json:"uri"`
}

type listResult struct {
	sdk.ResultBase
	ResultType string  `json:"resultType"`
	Skills     []skill `json:"skills"`
	TTLMs      int64   `json:"ttlMs"`
	CacheScope string  `json:"cacheScope"`
}

type getResult struct {
	sdk.ResultBase
	ResultType string `json:"resultType"`
	Skill      skill  `json:"skill"`
	TTLMs      int64  `json:"ttlMs"`
	CacheScope string `json:"cacheScope"`
}

// Register adds the skills and their two methods to a server. cacheScope is public or private.
func Register(server *sdk.Server, cacheScope string) error {
	all, err := load()
	if err != nil {
		return err
	}
	for _, sk := range all {
		server.AddResource(&sdk.Resource{
			URI: sk.URI, Name: sk.Frontmatter["name"], Description: sk.Frontmatter["description"],
			MIMEType: "text/markdown", Size: int64(len(sk.body)),
		}, func(context.Context, *sdk.ReadResourceRequest) (*sdk.ReadResourceResult, error) {
			return &sdk.ReadResourceResult{Contents: []*sdk.ResourceContents{{Text: sk.body}}}, nil
		})
	}
	err = sdk.AddReceivingCustomMethod(server, "skills/list", func(context.Context, *sdk.ServerSession, *listParams) (*listResult, error) {
		return &listResult{ResultType: "complete", Skills: all, TTLMs: TTL.Milliseconds(), CacheScope: cacheScope}, nil
	})
	if err != nil {
		return err
	}
	return sdk.AddReceivingCustomMethod(server, "skills/get", func(_ context.Context, _ *sdk.ServerSession, p *getParams) (*getResult, error) {
		for _, sk := range all {
			if p != nil && sk.URI == p.URI {
				return &getResult{ResultType: "complete", Skill: sk, TTLMs: TTL.Milliseconds(), CacheScope: cacheScope}, nil
			}
		}
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "No skill is served at that URI."}
	})
}

// load reads the embedded skills, in order of name. The extension requires a skill's folder and name to match.
func load() ([]skill, error) {
	dirs, err := files.ReadDir(".")
	if err != nil {
		return nil, err
	}
	var all []skill
	for _, d := range dirs {
		raw, err := files.ReadFile(d.Name() + "/SKILL.md")
		if err != nil {
			return nil, err
		}
		fm := frontmatter(string(raw))
		if fm["name"] != d.Name() || fm["description"] == "" {
			return nil, fmt.Errorf("skill %s: the frontmatter needs that name and a description", d.Name())
		}
		sum := sha256.Sum256(raw)
		uri := Scheme + d.Name() + "/SKILL.md"
		all = append(all, skill{URI: uri, Frontmatter: fm, body: string(raw),
			Resources: []resource{{URI: uri, Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: len(raw)}}})
	}
	return all, nil
}

// frontmatter reads the flat key: value block at the top of a SKILL.md.
func frontmatter(doc string) map[string]string {
	fm := map[string]string{}
	rest, _ := strings.CutPrefix(doc, "---\n")
	block, _, ok := strings.Cut(rest, "\n---\n")
	if !ok || rest == doc {
		return fm
	}
	for line := range strings.SplitSeq(block, "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			fm[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return fm
}
