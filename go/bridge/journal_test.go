package bridge

import "testing"

func TestJournalWriteLoadDelete(t *testing.T) {
	t.Setenv(JournalDirEnv, t.TempDir())
	j := NewJournal("kaz__bot")
	e := j.MakeEntry("@x", "hello", "cause1")
	if !j.Write(e) {
		t.Fatal("write failed")
	}
	got := j.LoadAll()
	if len(got) != 1 || got[0].ID != e.ID || got[0].To != "@x" || got[0].CausedBy != "cause1" {
		t.Fatalf("loadAll = %+v", got)
	}
	j.Delete(e.ID)
	if got := j.LoadAll(); len(got) != 0 {
		t.Fatalf("after delete = %+v", got)
	}
}
