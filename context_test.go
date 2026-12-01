package kv

import (
	"errors"
	"reflect"
	"testing"
)

func TestPlacement(t *testing.T) {
	c := newTestCluster(t, 3, 2, 2)
	cases := []struct {
		key  string
		want []string
	}{
		{"cart:1001", []string{"n1", "n3", "n4", "n5", "n2"}},
		{"cart:1002", []string{"n2", "n4", "n3", "n1", "n5"}},
		{"user:7", []string{"n5", "n2", "n4", "n3", "n1"}},
	}
	for _, tc := range cases {
		preferred, spare := c.Replicas(tc.key)
		got := append(append([]string{}, preferred...), spare...)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: order = %v, want %v", tc.key, got, tc.want)
		}
		if len(preferred) != 3 || len(spare) != 2 {
			t.Errorf("%s: preferred=%v spare=%v", tc.key, preferred, spare)
		}
	}
}

func TestKeyDigest(t *testing.T) {
	if got := KeyDigest("cart:1001"); got != "5bce529e" {
		t.Fatalf("KeyDigest(cart:1001) = %s", got)
	}
}

func TestConfigValidation(t *testing.T) {
	bad := [][3]int{{3, 0, 2}, {3, 4, 2}, {3, 2, 0}, {3, 2, 4}, {0, 1, 1}, {6, 1, 1}, {3, -1, 2}, {3, 2, -1}}
	for _, tc := range bad {
		if _, err := NewCluster(tc[0], tc[1], tc[2]); !errors.Is(err, ErrConfig) {
			t.Errorf("NewCluster(%v) err = %v, want ErrConfig", tc, err)
		}
	}
	for _, tc := range [][3]int{{1, 1, 1}, {2, 1, 2}, {3, 2, 2}, {5, 5, 5}, {5, 1, 3}} {
		c, err := NewCluster(tc[0], tc[1], tc[2])
		if err != nil {
			t.Errorf("NewCluster(%v): %v", tc, err)
			continue
		}
		c.Close()
	}
}

func TestContextTokens(t *testing.T) {
	for _, s := range []string{"", "vc1:"} {
		ctx, err := ParseContext(s)
		if err != nil || len(ctx) != 0 {
			t.Fatalf("ParseContext(%q) = %v, %v", s, ctx, err)
		}
	}
	for _, s := range []string{"vc2:", "n1=1", "vc1:x", "vc1:x=", "vc1:=2", "vc1:x=-1", "vc1:x=a", "vc1:x=1,", "vc1:,x=1"} {
		if _, err := ParseContext(s); !errors.Is(err, ErrBadContext) {
			t.Errorf("ParseContext(%q) err = %v, want ErrBadContext", s, err)
		}
	}
	ctx, err := ParseContext("vc1:n3=1,n1=2")
	if err != nil {
		t.Fatal(err)
	}
	if got := FormatContext(ctx); got != "vc1:n1=2,n3=1" {
		t.Fatalf("round trip = %q", got)
	}
	if got := FormatContext(Context{}); got != "vc1:" {
		t.Fatalf("empty = %q", got)
	}
}

func TestSurvivorsAndToken(t *testing.T) {
	a := &Version{Dot: Dot{Node: "n1", Count: 1}}
	b := &Version{Dot: Dot{Node: "n1", Count: 2}}
	if alive := survivors(newVersionSet([]*Version{a, b})); len(alive) != 2 {
		t.Fatalf("empty contexts must not evict: %v", alive)
	}
	c := &Version{Dot: Dot{Node: "n3", Count: 1}, Context: Context{"n1": 2}}
	alive := survivors(newVersionSet([]*Version{a, b, c}))
	if len(alive) != 1 || alive[0] != c {
		t.Fatalf("survivors = %v, want only c", alive)
	}
	if got := FormatContext(tokenOf(alive)); got != "vc1:n1=2,n3=1" {
		t.Fatalf("token = %q", got)
	}
}
