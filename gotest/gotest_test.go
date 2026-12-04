package gotest

import "testing"

func TestSequenceNameDropsTheTopLevelTest(t *testing.T) {
	if got := sequenceName("TestReceiveEmail/acceptsAnEmailRequest"); got != "acceptsAnEmailRequest" {
		t.Fatalf("got %q", got)
	}
}

func TestSequenceNameKeepsATopLevelTestName(t *testing.T) {
	if got := sequenceName("TestReceiveEmail"); got != "TestReceiveEmail" {
		t.Fatalf("got %q", got)
	}
}

func TestSequenceNameJoinsNestedSubtests(t *testing.T) {
	if got := sequenceName("TestA/b/c"); got != "b.c" {
		t.Fatalf("got %q", got)
	}
}
