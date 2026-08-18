package repository
import ("context"; "testing"; "github.com/benzhi/rule-driven-event-archive/domain"; "github.com/benzhi/rule-driven-event-archive/persistence")
func TestBug09BatchQueryDoesNotDuplicate(t *testing.T) { s:=persistence.NewMemoryStore(); r:=NewEventRepository(s,domain.NewUUIDGenerator()); _=r.Save(context.Background(),&domain.Event{ID:"e",DedupeKey:"k"}); got,_:=r.ListByBatch(context.Background(),"b"); if len(got)!=1 { t.Fatalf("batch query lost or duplicated events: %d",len(got)) } }
