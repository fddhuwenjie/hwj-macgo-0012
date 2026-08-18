package web
import ("net/http"; "net/http/httptest"; "strings"; "testing")
func TestBug06InvalidEventIsClientError(t *testing.T) { h,_:=setupHandler(t); r:=httptest.NewRequest(http.MethodPost,"/events",strings.NewReader("{")); w:=httptest.NewRecorder(); h.receiveEvent(w,r); if w.Code<400 { t.Fatalf("invalid event returned %d",w.Code) } }
