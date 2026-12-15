// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// ErrPollKeyBinding marks a key binding that is malformed or whose signatures do not check out.
var ErrPollKeyBinding = errors.New("poll key binding does not check out")

const (
	pollKeySigPrefix = "corescope-poll-key/v1"
	maxPollKeyBytes  = 2048
	// PollKeyFutureMax is how far ahead of the server's clock a binding may be dated. It is retained, so it may
	// be any age.
	PollKeyFutureMax = 300 * time.Second
)

// PollKeyBinding says an observer holds a polling key: both keys signed the same line.
type PollKeyBinding struct {
	Observer  []byte // 32 bytes
	PollKey   []byte // 32 bytes
	Timestamp time.Time
}

// ParsePollKeyBinding checks a /pollkey message. Both signatures must verify over
//
//	corescope-poll-key/v1|origin_id|poll_key|timestamp
//
// with the ids in lowercase: sig by the observer's key and poll_key_sig by the polling key, so neither can name
// a key it does not hold.
func ParsePollKeyBinding(raw []byte) (PollKeyBinding, error) {
	bad := PollKeyBinding{}
	if len(raw) > maxPollKeyBytes || hasDuplicateKeys(raw) {
		return bad, ErrPollKeyBinding
	}
	var top map[string]json.RawMessage
	if json.Unmarshal(raw, &top) != nil {
		return bad, ErrPollKeyBinding
	}
	// A binding is not also a reading or a claim.
	for _, k := range []string{"readings", "nodes"} {
		if _, has := top[k]; has {
			return bad, ErrPollKeyBinding
		}
	}
	if string(top["v"]) != "1" {
		return bad, ErrPollKeyBinding
	}
	field := func(name string, size int) ([]byte, string, bool) {
		s, ok := sigString(top[name])
		if !ok || len(s) != size*2 {
			return nil, "", false
		}
		b, err := hex.DecodeString(s)
		return b, strings.ToLower(s), err == nil
	}
	observer, observerHex, ok1 := field("origin_id", ed25519.PublicKeySize)
	pollKey, pollKeyHex, ok2 := field("poll_key", ed25519.PublicKeySize)
	sig, _, ok3 := field("sig", ed25519.SignatureSize)
	keySig, _, ok4 := field("poll_key_sig", ed25519.SignatureSize)
	stamp, ok5 := sigString(top["timestamp"])
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !sigTimeRe.MatchString(stamp) {
		return bad, ErrPollKeyBinding
	}
	at, err := parseTime("timestamp", stamp)
	if err != nil {
		return bad, ErrPollKeyBinding
	}
	line := []byte(strings.Join([]string{pollKeySigPrefix, observerHex, pollKeyHex, stamp}, "|"))
	if !ed25519.Verify(ed25519.PublicKey(pollKey), line, keySig) || !ed25519.Verify(ed25519.PublicKey(observer), line, sig) {
		return bad, ErrPollKeyBinding
	}
	return PollKeyBinding{Observer: observer, PollKey: pollKey, Timestamp: at}, nil
}
