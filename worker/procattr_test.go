package main

import "testing"

// Every platform must isolate the child into its own process group so a
// cancel/timeout can SIGKILL the whole tree.
func TestSysProcAttrSetsProcessGroup(t *testing.T) {
	attr := sysProcAttr()
	if attr == nil {
		t.Fatal("sysProcAttr returned nil")
	}
	if !attr.Setpgid {
		t.Fatal("Setpgid must be true so kill(-pgid) reaches the whole tree")
	}
}
