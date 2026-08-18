package scheduler
import ("testing"; "time")
func TestBug05BackoffHonorsZeroMax(t *testing.T) { b:=NewExponentialBackoff(time.Second,0,2); if got:=b.Duration(3); got>0 { t.Fatalf("zero max must not wait, got %v",got) } }
