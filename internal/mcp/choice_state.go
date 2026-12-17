// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
)

const choiceTTL = 10 * time.Minute

// choiceSigner authenticates stateless elicitation receipts. Receipts bind a
// choice to the tool, original validated arguments and presented candidate IDs.
// They do not grant access to data. Without an explicit deployment key they
// are invalidated on process restart; replicas may share an independent key.
type choiceSigner struct {
	key [32]byte
}

type choiceReceipt struct {
	Tool       string            `json:"tool"`
	Target     string            `json:"target"`
	Arguments  [32]byte          `json:"arguments"`
	IDs        []string          `json:"ids"`
	Expires    int64             `json:"expires"`
	Selections map[string]string `json:"selections,omitempty"`
}

func newChoiceSigner(shared ...*[32]byte) (*choiceSigner, error) {
	s := &choiceSigner{}
	if len(shared) > 0 && shared[0] != nil {
		s.key = *shared[0]
		return s, nil
	}
	_, err := rand.Read(s.key[:])
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *choiceSigner) mac(body []byte) []byte {
	h := hmac.New(sha256.New, s.key[:])
	h.Write(body)
	return h.Sum(nil)
}

func (s *choiceSigner) seal(tool, target string, arguments []byte, ids []string, now time.Time) (string, error) {
	return s.sealWithSelections(tool, target, arguments, ids, nil, now)
}

func (s *choiceSigner) sealWithSelections(tool, target string, arguments []byte, ids []string, selections map[string]string, now time.Time) (string, error) {
	if s == nil || tool == "" || target == "" || len(ids) < 2 || len(ids) > 5 || len(selections) > 2 {
		return "", errors.New("invalid choice receipt")
	}
	r := choiceReceipt{Tool: tool, Target: target, Arguments: sha256.Sum256(arguments), IDs: ids, Expires: now.Add(choiceTTL).Unix(), Selections: selections}
	body, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(body) + "." + base64.RawURLEncoding.EncodeToString(s.mac(body)), nil
}

func (s *choiceSigner) open(token, tool string, arguments []byte, id string, now time.Time) (string, error) {
	r, err := s.read(token, tool, arguments, now)
	if err != nil || !slices.Contains(r.IDs, id) {
		return "", errors.New("invalid or expired choice receipt")
	}
	return r.Target, nil
}

func (s *choiceSigner) read(token, tool string, arguments []byte, now time.Time) (choiceReceipt, error) {
	invalid := errors.New("invalid or expired choice receipt")
	if s == nil || len(token) > 4096 {
		return choiceReceipt{}, invalid
	}
	encoded, signature, ok := strings.Cut(token, ".")
	if !ok {
		return choiceReceipt{}, invalid
	}
	body, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return choiceReceipt{}, invalid
	}
	mac, err := base64.RawURLEncoding.DecodeString(signature)
	if err != nil || !hmac.Equal(mac, s.mac(body)) {
		return choiceReceipt{}, invalid
	}
	var r choiceReceipt
	if json.Unmarshal(body, &r) != nil || r.Tool != tool || r.Target == "" ||
		r.Arguments != sha256.Sum256(arguments) || now.Unix() >= r.Expires || len(r.Selections) > 2 {
		return choiceReceipt{}, invalid
	}
	return r, nil
}
