package poll_service

import (
	"crypto/sha256"
	"fmt"
	"testing"
)

func TestResolvePollOptionHashes(t *testing.T) {
	options := []string{"Vou participar","Não poderei ir"}
	hash := fmt.Sprintf("%x",sha256.Sum256([]byte(options[0])))
	labels,err := resolveOptionHashes(options,[]string{hash})
	if err!=nil || len(labels)!=1 || labels[0]!=options[0] { t.Fatal("exact option not resolved",err) }
	if _,err:=resolveOptionHashes(options,[]string{"unknown"});err==nil { t.Fatal("unknown option accepted") }
	if _,err:=resolveOptionHashes(options,[]string{hash,hash});err==nil { t.Fatal("duplicate vote accepted") }
	if labels,err:=resolveOptionHashes(options,nil);err!=nil || len(labels)!=0 { t.Fatal("withdrawal not resolved",err) }
}
