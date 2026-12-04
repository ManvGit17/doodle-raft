package main

import "testing"

func TestParseMap(t *testing.T) {
	m, err := parseMap("1=a:1, 2=b:2,3=http://c:3")
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 3 || m[1] != "a:1" || m[2] != "b:2" || m[3] != "http://c:3" {
		t.Fatalf("parsed %v", m)
	}
	for _, bad := range []string{"", "1", "x=a", "0=a"} {
		if _, err := parseMap(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestRunNeedsID(t *testing.T) {
	t.Setenv("DR_ID", "")
	if err := run([]string{"-peers", "1=a"}); err == nil {
		t.Fatal("started without an id")
	}
}
