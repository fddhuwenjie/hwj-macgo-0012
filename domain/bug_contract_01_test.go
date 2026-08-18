package domain
import "testing"
func TestBug01SealTransition(t *testing.T) { if !CanTransition(StateCollecting, StateSealed) { t.Fatal("collecting batch must be sealable") } }
