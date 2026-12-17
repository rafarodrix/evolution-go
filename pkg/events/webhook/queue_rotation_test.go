package webhook_producer

import (
 "bytes"
 "encoding/base64"
 "testing"
)

func TestQueueKeyRotation(t *testing.T) {
 oldKey:=base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1},32))
 newKey:=base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2},32))
 old,err:=loadQueueCipher(oldKey)
 if err!=nil { t.Fatal(err) }
 ring,err:=loadQueueKeyring(newKey,oldKey)
 if err!=nil { t.Fatal(err) }
 fresh,err:=loadQueueCipher(newKey)
 if err!=nil { t.Fatal(err) }
 a,err:=old.seal("https://example.test","instance",[]byte("old"))
 if err!=nil { t.Fatal(err) }
 _,body,err:=ring.open("instance",a)
 if err!=nil || string(body)!="old" { t.Fatal("previous key unavailable",err) }
 b,err:=ring.seal("https://example.test","instance",[]byte("new"))
 if err!=nil { t.Fatal(err) }
 if _,_,err:=fresh.open("instance",b);err!=nil { t.Fatal("active key not used",err) }
 if _,_,err:=old.open("instance",b);err==nil { t.Fatal("new ciphertext uses old key") }
 if _,err:=loadQueueKeyring(newKey,newKey);err==nil { t.Fatal("duplicate key accepted") }
 if _,err:=loadQueueKeyring(newKey,"invalid");err==nil { t.Fatal("invalid previous key accepted") }
}
