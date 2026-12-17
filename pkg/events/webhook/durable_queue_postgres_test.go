package webhook_producer

import (
 "bytes"
 "encoding/base64"
 "errors"
 "os"
 "testing"
 "time"

 "github.com/google/uuid"
 "gorm.io/driver/postgres"
 "gorm.io/gorm"
 "gorm.io/gorm/logger"
)

// Use an isolated schema in an explicitly supplied disposable PostgreSQL database.
func TestDurableQueuePostgres(t *testing.T) {
 dsn := os.Getenv("WEBHOOK_TEST_POSTGRES_DSN")
 if dsn == "" { t.Skip("WEBHOOK_TEST_POSTGRES_DSN not configured") }
 db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger:logger.Default.LogMode(logger.Silent)})
 if err != nil { t.Fatal("cannot connect to test database") }
 pool, err := db.DB()
 if err != nil { t.Fatal(err) }
 defer pool.Close()
 pool.SetMaxOpenConns(1)
 schema := "webhook_test_" + uuid.New().String()
 // Identifier is generated locally, never from external input.
 quoted := `"` + schema + `"`
 if err := db.Exec("CREATE SCHEMA "+quoted).Error; err != nil { t.Fatal(err) }
 defer db.Exec("DROP SCHEMA "+quoted+" CASCADE")
 if err := db.Exec("SET search_path TO "+quoted).Error; err != nil { t.Fatal(err) }
 t.Setenv("WEBHOOK_QUEUE_KEY",base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5},32)))
 q,err := newGormQueue(db)
 if err != nil { t.Fatal(err) }
 now := time.Now().UTC().Truncate(time.Microsecond)
 url := "https://example.test/hook?token=secret"
 payload := []byte("private payload")
 id,err := q.Store(url,"inst",payload,now)
 if err != nil { t.Fatal(err) }
 var stored WebhookPending
 if err := db.First(&stored,id).Error; err != nil { t.Fatal(err) }
 if stored.URL != "" || bytes.Contains(stored.Body,payload) || bytes.Contains(stored.Body,[]byte(url)) { t.Fatal("plaintext persisted") }
 q,err = newGormQueue(db)
 if err != nil { t.Fatal(err) }
 row,ok,err := q.Lease(id,now,now.Add(time.Minute),now.Add(-time.Hour))
 if err != nil || !ok || row.URL != url || !bytes.Equal(row.Body,payload) { t.Fatal("recovery failed",err) }
 first := *row.LeasedUntil
 later := now.Add(2*time.Minute)
 row,ok,err = q.Lease(id,later,later.Add(time.Minute),now.Add(-time.Hour))
 if err != nil || !ok { t.Fatal("reclaim failed",err) }
 if !errors.Is(q.Delivered(id,first,later),errLeaseLost) { t.Fatal("stale lease accepted") }
 if err := q.Refused(id,*row.LeasedUntil,"http_401",later); err != nil { t.Fatal(err) }
 if err := db.First(&stored,id).Error; err != nil { t.Fatal(err) }
 if stored.Status != statusRefused || len(stored.Body)!=0 || stored.URL!="" { t.Fatal("terminal data retained") }
}
