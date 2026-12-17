// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestProgressStopsAfterFailedNotification(t *testing.T) {
	var sent []int
	p := &toolProgress{notify: func(ctx context.Context, count int) error {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > progressSendTimeout {
			t.Error("notification is not bounded")
		}
		sent = append(sent, count)
		if count == 2 {
			return errors.New("delivery failed")
		}
		return nil
	}}
	ctx := context.WithValue(context.Background(), toolProgressKey{}, p)
	for range 4 {
		reportReadProgress(ctx)
	}
	if !reflect.DeepEqual(sent, []int{1, 2}) {
		t.Fatalf("sent progress values: %v", sent)
	}
}

func TestCancelledProgressDoesNotNotify(t *testing.T) {
	p := &toolProgress{notify: func(context.Context, int) error {
		t.Error("cancelled request sent progress")
		return nil
	}}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), toolProgressKey{}, p))
	cancel()
	reportReadProgress(ctx)
}
