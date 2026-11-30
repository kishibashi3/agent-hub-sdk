package agenthub_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	agenthub "github.com/kishibashi3/agent-hub-sdk/go"
)

func TestMarkAsReadResult(t *testing.T) {
	tr, fa := true, false
	cases := []struct {
		name    string
		text    string
		isError bool
		want    *bool
		wantErr bool
	}{
		{"newly marked", `{"message_id":"m1","read":true,"newly_marked":true}`, false, &tr, false},
		{"already read", `{"message_id":"m1","read":true,"newly_marked":false}`, false, &fa, false},
		{"old hub without the field", `{"message_id":"m1","read":true}`, false, nil, false},
		{"non-JSON body", `ok`, false, nil, false},
		{"tool error", `{"error":"mark_as_read failed"}`, true, nil, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID int64 `json:"id"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				q, _ := json.Marshal(c.text)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":%s}],"isError":%v}}`, req.ID, q, c.isError)
			}))
			defer srv.Close()
			client, err := agenthub.New(srv.URL, "pat", "@me", "")
			if err != nil {
				t.Fatal(err)
			}
			res, err := client.MarkAsReadResult(context.Background(), "m1")
			if (err != nil) != c.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, c.wantErr)
			}
			switch {
			case c.want == nil && res.NewlyMarked != nil:
				t.Errorf("NewlyMarked = %v, want nil", *res.NewlyMarked)
			case c.want != nil && (res.NewlyMarked == nil || *res.NewlyMarked != *c.want):
				t.Errorf("NewlyMarked = %v, want %v", res.NewlyMarked, *c.want)
			}
		})
	}
}
