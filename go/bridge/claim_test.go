package bridge

import (
	"context"
	"errors"
	"testing"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
)

type fakeMarker struct {
	newlyMarked *bool
	resErr      error
	asReadCalls int
	resultCalls int
}

func (f *fakeMarker) MarkAsRead(context.Context, string) error { f.asReadCalls++; return nil }
func (f *fakeMarker) MarkAsReadResult(context.Context, string) (agenthub.MarkResult, error) {
	f.resultCalls++
	return agenthub.MarkResult{NewlyMarked: f.newlyMarked}, f.resErr
}

func boolp(b bool) *bool { return &b }

func TestClaimForWake(t *testing.T) {
	msg := agenthub.Message{ID: "m1", Sender: "@a"}
	cases := []struct {
		name string
		pull bool
		m    *fakeMarker
		want bool
	}{
		{"push ignores newly_marked", false, &fakeMarker{newlyMarked: boolp(false)}, true},
		{"pull newly_marked=true wakes", true, &fakeMarker{newlyMarked: boolp(true)}, true},
		{"pull newly_marked=false skips", true, &fakeMarker{newlyMarked: boolp(false)}, false},
		{"pull old hub (nil) wakes", true, &fakeMarker{}, true},
		{"pull claim error wakes", true, &fakeMarker{resErr: errors.New("boom")}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ClaimForWake(context.Background(), c.m, c.pull, msg, "test"); got != c.want {
				t.Errorf("got %v, want %v", got, c.want)
			}
			if !c.pull && (c.m.asReadCalls != 1 || c.m.resultCalls != 0) {
				t.Errorf("push must use MarkAsRead only: %+v", c.m)
			}
		})
	}
}
