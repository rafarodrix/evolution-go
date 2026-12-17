package webhook_producer

import (
 "bytes"
 "encoding/base64"
 "testing"
)

func TestQueueCipherRoundTrip(t *testing.T) {
 c, err := loadQueueCipher(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7},32)))
 if err != nil { t.Fatal(err) }
 url := "https://example.test/hook?token=secret"
 body := []byte("private payload")
 a, err := c.seal(url,"tenant-a",body)
 if err != nil { t.Fatal(err) }
 b, err := c.seal(url,"tenant-a",body)
 if err != nil { t.Fatal(err) }
 if bytes.Equal(a,b) || bytes.Contains(a,body) || bytes.Contains(a,[]byte(url)) { t.Fatal("ciphertext not protected") }
 got, payload, err := c.open("tenant-a",a)
 if err != nil || got != url || !bytes.Equal(payload,body) { t.Fatal("round trip failed",err) }
 if _,_,err := c.open("tenant-b",a); err == nil { t.Fatal("wrong tenant accepted") }
 a[len(a)-1] ^= 1
 if _,_,err := c.open("tenant-a",a); err == nil { t.Fatal("tampering accepted") }
 if _,err := loadQueueCipher(""); err == nil { t.Fatal("missing key accepted") }
}
