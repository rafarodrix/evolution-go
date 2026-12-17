package webhook_producer

import (
 "crypto/aes"
 "crypto/cipher"
 "crypto/rand"
 "encoding/base64"
 "encoding/json"
 "errors"
)

type queueCipher struct { aead cipher.AEAD }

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
 if err != nil { return "", nil, err }
 var e queueEnvelope
 if err := json.Unmarshal(plain, &e); err != nil { return "", nil, err }
 return e.URL, e.Body, nil
}
