package domain
import "testing"
func TestBug08SealedCompressTransition(t *testing.T) { if !CanTransition(StateSealed,StateCompressing) { t.Fatal("sealed batch must enter compression") } }
