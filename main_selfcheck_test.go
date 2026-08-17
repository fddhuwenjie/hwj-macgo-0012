package main

import "testing"

func TestRunSelfCheck(t *testing.T) {
	if err := runSelfCheck(); err != nil {
		t.Fatalf("self check failed: %v", err)
	}
}
