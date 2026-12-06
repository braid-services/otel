package procotel

import (
	"fmt"
	"testing"
)

// Guards I14.
func TestCarrier(t *testing.T) {
	c := carrier{}
	for _, k := range []string{"j", "i", "h", "g", "f", "e", "d", "c", "b", "a"} {
		c.Set(k, k+k)
	}
	if c.Get("a") != "aa" || c.Get("zz") != "" || fmt.Sprint(c.Keys()) != "[a b c d e f g h i j]" {
		t.Fatalf("%v, keys %v", c, c.Keys())
	}
}
