package webhook_producer

import (
 "crypto/aes"
 "crypto/cipher"
 "crypto/rand"
 "encoding/base64"
 "encoding/json"
 "errors"
 "strings"
 "crypto/sha256"
)

type queueCipher struct { aead cipher.AEAD; previous []cipher.AEAD }

type queueEnvelope struct {
 URL string
 Body []byte
}

func loadQueueCipher(raw string) (*queueCipher, error) {
 key, err := base64.StdEncoding.DecodeString(raw)
 if err != nil || len(key) != 32 {
  return nil, errors.New("WEBHOOK_QUEUE_KEY must contain a base64-encoded 32-byte key")
 }
 block, err := aes.NewCipher(key)
 if err != nil { return nil, err }
 aead, err := cipher.NewGCM(block)
 if err != nil { return nil, err }
 return &queueCipher{aead: aead}, nil
}

// The active key encrypts new events. Previous keys only decrypt existing events.
func loadQueueKeyring(active, previous string) (*queueCipher,error) {
 c,err := loadQueueCipher(active)
 if err != nil { return nil,err }
 if strings.TrimSpace(previous)=="" { return c,nil }
 keys:=strings.Split(previous,",")
 if len(keys)>4 { return nil,errors.New("at most four previous webhook keys are allowed") }
 seen:=map[[32]byte]bool{}
 activeBytes,_:=base64.StdEncoding.DecodeString(active)
 seen[sha256.Sum256(activeBytes)]=true
 for _,raw:=range keys {
  raw=strings.TrimSpace(raw)
  old,err:=loadQueueCipher(raw)
  if err!=nil { return nil,errors.New("invalid previous webhook queue key") }
  decoded,_:=base64.StdEncoding.DecodeString(raw)
  fingerprint:=sha256.Sum256(decoded)
  if seen[fingerprint] { return nil,errors.New("duplicate webhook queue key") }
  seen[fingerprint]=true
  c.previous=append(c.previous,old.aead)
 }
 return c,nil
}

func (c *queueCipher) seal(url, user string, body []byte) ([]byte, error) {
 data, err := json.Marshal(queueEnvelope{URL:url, Body:body})
 if err != nil { return nil, err }
 nonce := make([]byte, c.aead.NonceSize())
 if _, err := rand.Read(nonce); err != nil { return nil, err }
 return c.aead.Seal(nonce, nonce, data, []byte("webhook:v1:"+user)), nil
}

func (c *queueCipher) open(user string, data []byte) (string, []byte, error) {
 n := c.aead.NonceSize()
 if len(data) < n+c.aead.Overhead() { return "", nil, errors.New("invalid webhook ciphertext") }
 plain, err := c.aead.Open(nil, data[:n], data[n:], []byte("webhook:v1:"+user))
 if err != nil {
  for _,old:=range c.previous {
   plain,err=old.Open(nil,data[:n],data[n:],[]byte("webhook:v1:"+user))
   if err==nil { break }
  }
 }
 if err != nil { return "", nil, errors.New("webhook ciphertext authentication failed") }
 var e queueEnvelope
 if err := json.Unmarshal(plain, &e); err != nil { return "", nil, err }
 return e.URL, e.Body, nil
}
