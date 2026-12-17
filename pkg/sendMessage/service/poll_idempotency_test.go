package send_service

import "testing"

func TestPollRequestFingerprint(t *testing.T) {
	p:=PollStruct{Id:"first",IdempotencyKey:"event-1",Number:"group@g.us",Question:"Treino?",Options:[]string{"Sim","Não"},MaxAnswer:1}
	a,err:=pollRequestFingerprint(&p)
	if err!=nil { t.Fatal(err) }
	p.Id="second"
	b,err:=pollRequestFingerprint(&p)
	if err!=nil || a!=b { t.Fatal("transport message ID changed operation fingerprint",err) }
	p.Question="Outro treino?"
	c,err:=pollRequestFingerprint(&p)
	if err!=nil || a==c { t.Fatal("changed request not detected",err) }
}
