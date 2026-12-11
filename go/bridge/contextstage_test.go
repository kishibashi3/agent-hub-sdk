package bridge

import "testing"

// TestResolveContextStage は AGENT_HUB_CONTEXT_STAGE の解決を確認する (issue #339)。
// 値は bridge-claude2 と揃えている。
func TestResolveContextStage(t *testing.T) {
	cases := []struct {
		env     string
		want    ContextStage
		wantErr bool
	}{
		{env: "", want: ContextStageNone},
		{env: "none", want: ContextStageNone},
		{env: "last", want: ContextStageLast},
		{env: "thread", want: ContextStageThread},
		{env: "chain", wantErr: true},
		{env: "NONE", wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.env, func(t *testing.T) {
			t.Setenv(ContextStageEnv, c.env)
			got, err := ResolveContextStage()
			if c.wantErr {
				if err == nil {
					t.Fatalf("env %q: want error, got %q", c.env, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("env %q: unexpected error: %v", c.env, err)
			}
			if got != c.want {
				t.Fatalf("env %q: got %q, want %q", c.env, got, c.want)
			}
		})
	}
}
