package bridge

import "testing"

func TestResolveDelivery(t *testing.T) {
	cases := []struct {
		name    string
		flagSet bool
		flagVal string
		env     string
		def     DeliveryMode
		want    DeliveryMode
		wantErr bool
	}{
		{"default push", false, "", "", DeliveryPush, DeliveryPush, false},
		{"default pull", false, "", "", DeliveryPull, DeliveryPull, false},
		{"env pull", false, "", "pull", DeliveryPush, DeliveryPull, false},
		{"flag wins over env", true, "push", "pull", DeliveryPull, DeliveryPush, false},
		{"bad flag", true, "bogus", "", DeliveryPush, "", true},
		{"bad env", false, "", "bogus", DeliveryPush, "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv(DeliveryEnv, c.env)
			got, err := ResolveDelivery(c.flagSet, c.flagVal, c.def)
			if (err != nil) != c.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, c.wantErr)
			}
			if got != c.want {
				t.Fatalf("got %q, want %q", got, c.want)
			}
		})
	}
}
