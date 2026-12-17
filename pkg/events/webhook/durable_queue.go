package webhook_producer

// Durable webhook delivery (opt-in: WEBHOOK_DURABLE_QUEUE=true).
//
// The default producer retries in memory (5 attempts, 30 s apart): if the
// receiver stays down for more than ~2.5 min, or if this process restarts in the
// middle, the event is lost. With the queue on, every event is stored in the
// users DB (table webhook_pending) before the first attempt and deleted when the
// receiver answers 2xx. A background deliverer resumes whatever is still pending,
// also after a restart, until WEBHOOK_RETENTION (default 72h).
//
// Delivery is at-least-once: every POST carries the X-Webhook-Id header (the
// same value on every attempt of the same event), so the receiver can drop a
// repeated delivery.
//
// Off (the default) nothing changes: no table, no goroutine, same retry as before.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gormlogger "gorm.io/gorm/logger"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

const (
	defaultWebhookRetention      = 72 * time.Hour
	defaultWebhookTimeoutSeconds = 10
	// defaultWebhookRetryDelays: waits after each failed attempt; after the last
	// one it repeats until the retention is over (~75 attempts in 72h).
	defaultWebhookRetryDelays = "5s,15s,1m,5m,15m,1h"
	// minimumLease: an attempt that takes longer than its lease (process died in
	// the middle) is picked up again. The lease is never shorter than the HTTP
	// timeout plus leaseMargin, so a slow request is not sent twice at once.
	minimumLease = 2 * time.Minute
	leaseMargin  = 30 * time.Second
	// keepFinishedFor: refused and expired rows stay this long after they
	// finished, for diagnosis.
	keepFinishedFor = 7 * 24 * time.Hour
	// deliveryBatch and deliveryWorkers: how many due events are read at once and
	// how many are sent at the same time, so a slow receiver does not hold the rest.
	deliveryBatch   = 50
	deliveryWorkers = 8
	// storeTimeout and queryTimeout: a stalled database returns an error (and the
	// event goes to the in-memory retry) instead of blocking the caller.
	storeTimeout = 5 * time.Second
	queryTimeout = 15 * time.Second
	// maxLoggedResponseBody caps what goes to the log: the response may echo
	// message content.
	maxLoggedResponseBody = 200
	maxResponseBodyBytes  = 64 * 1024

	webhookIDHeader = "X-Webhook-Id"

	statusPending = "pending"
	statusRefused = "refused"
	statusExpired = "expired"
)

// WebhookPending is one event waiting to be delivered.
type WebhookPending struct {
	ID          uint       `gorm:"primaryKey"`
	URL         string     `gorm:"type:text;not null"`
	UserID      string     `gorm:"type:varchar(100);index"`
	Body        []byte     `gorm:"not null"`
	Status      string     `gorm:"type:varchar(20);not null;default:pending;index;index:idx_webhook_due,priority:1"`
	Attempts    int        `gorm:"not null;default:0"`
	NextAt      time.Time  `gorm:"not null;index;index:idx_webhook_due,priority:2"`
	LeasedUntil *time.Time `gorm:""`
	LastError   string     `gorm:"type:varchar(300)"`
	CreatedAt   time.Time  `gorm:"not null;index"`
	// FinishedAt: when the row became refused or expired (cleanup counts from here).
	FinishedAt *time.Time `gorm:"index"`
}

var errLeaseLost = errors.New("webhook delivery lease lost")

func (WebhookPending) TableName() string { return "webhook_pending" }

// durableQueue is what the deliverer needs from storage (a fake in unit tests).
type durableQueue interface {
	Store(url, userID string, body []byte, now time.Time) (uint, error)
	// Lease marks the row as being delivered until `until`; false if it is not
	// pending, not due yet, older than notBefore (past the retention) or already
	// leased by someone else.
	Lease(id uint, now, until, notBefore time.Time) (*WebhookPending, bool, error)
	Delivered(id uint, lease, now time.Time) error
	Refused(id uint, lease time.Time, reason string, now time.Time) error
	Retry(id uint, lease, now time.Time, attempts int, next time.Time, reason string) error
	// Due lists pending rows that can be sent now, the longest waiting first.
	Due(now, notBefore time.Time, limit int) ([]uint, error)
	// Expire marks pending rows older than retention as expired (returns how many)
	// and deletes finished rows that finished more than keepFinishedFor ago.
	Expire(now time.Time, retention time.Duration) (int64, error)
}

// durableDelivery stores, delivers and resumes events. Nil on the producer: off.
type durableDelivery struct {
	queue         durableQueue
	slots         chan struct{}
	client        *http.Client
	retryDelays   []time.Duration
	retention     time.Duration
	lease         time.Duration
	now           func() time.Time
	loggerWrapper *logger_wrapper.LoggerManager
}

// DurableQueueEnabled reads WEBHOOK_DURABLE_QUEUE (default false).
func DurableQueueEnabled() bool {
	on, err := strconv.ParseBool(strings.TrimSpace(os.Getenv("WEBHOOK_DURABLE_QUEUE")))
	return err == nil && on
}

// EnableDurableQueue creates the table and starts the deliverer. On error the
// producer keeps the in-memory retry.
func EnableDurableQueue(producer producer_interfaces.Producer, db *gorm.DB) error {
	p, ok := producer.(*webhookProducer)
	if !ok {
		return errors.New("not a webhook producer")
	}
	queue, err := newGormQueue(db)
	if err != nil {
		return err
	}
	p.durable = newDurableDelivery(queue, p.loggerWrapper)
	go p.durable.deliverer(nil)
	return nil
}

func newDurableDelivery(queue durableQueue, loggerWrapper *logger_wrapper.LoggerManager) *durableDelivery {
	timeout := webhookTimeout()
	lease := minimumLease
	if timeout+leaseMargin > lease {
		lease = timeout + leaseMargin
	}
	return &durableDelivery{
		queue:         queue,
		slots:         make(chan struct{}, deliveryWorkers),
		client:        &http.Client{Timeout: timeout, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }},
		retryDelays:   webhookRetryDelays(loggerWrapper),
		retention:     webhookRetention(),
		lease:         lease,
		now:           time.Now,
		loggerWrapper: loggerWrapper,
	}
}

// enqueue stores the event and tries it right away. False if it could not be
// stored (database down or too slow): the caller falls back to the in-memory retry.
func (d *durableDelivery) enqueue(url string, body []byte, userID string) bool {
	id, err := d.queue.Store(url, userID, body, d.now())
	if err != nil {
		d.logError(userID, "[%s] webhook queue unavailable, retrying in memory: %s", userID, "storage_error")
		return false
	}
	// If all slots are busy the persistent queue retains the event for the next sweep.
	select {
	case d.slots <- struct{}{}:
		go func() {
			defer func() { <-d.slots }()
			d.attemptReserved(id)
		}()
	default:
	}
	return true
}

// delayFor is the wait after the n-th failed attempt: the configured delays and
// then the last one again, until the retention is over.
func (d *durableDelivery) delayFor(attempts int) time.Duration {
	if len(d.retryDelays) == 0 {
		return time.Minute
	}
	i := attempts - 1
	if i < 0 {
		i = 0
	}
	if i >= len(d.retryDelays) {
		i = len(d.retryDelays) - 1
	}
	return d.retryDelays[i]
}

// attempt delivers one stored event once, if it is due, not leased and not past
// the retention.
func (d *durableDelivery) attempt(id uint) {
	d.slots <- struct{}{}
	defer func() { <-d.slots }()
	d.attemptReserved(id)
}

func (d *durableDelivery) attemptReserved(id uint) {
	now := d.now()
	row, ok, err := d.queue.Lease(id, now, now.Add(d.lease), now.Add(-d.retention))
	if err != nil {
		d.logError("webhook", "[webhook] could not lease event %d: storage_error", id)
		return
	}
	if !ok || row.LeasedUntil == nil {
		return
	}
	lease := *row.LeasedUntil
	safeURL := "[destination redacted]"
	_, statusCode, retryable, err := d.post(row.ID, row.URL, row.Body)
	// The wait counts from the end of the attempt: a slow receiver does not eat it.
	finished := d.now()
	if err == nil {
		if derr := d.queue.Delivered(id, lease, finished); derr != nil {
			d.logError(row.UserID, "[%s] webhook %d delivered but not removed from the queue (it may be sent again): storage_error", row.UserID, id)
			return
		}
		d.logInfo(row.UserID, "[%s] webhook sent successfully - url: %s, status: %d, attempt: %d", row.UserID, safeURL, statusCode, row.Attempts+1)
		return
	}
	reason := "transport_error"
	if statusCode != 0 {
		reason = fmt.Sprintf("http_%d", statusCode)
	}
	if !retryable {
		if uerr := d.queue.Refused(id, lease, reason, finished); uerr != nil {
			d.logError(row.UserID, "[%s] webhook %d refused (status %d) but the refusal was not recorded, it will be tried again: storage_error", row.UserID, id, statusCode)
			return
		}
		d.logError(row.UserID, "[%s] webhook refused (status %d), not retried - url: %s", row.UserID, statusCode, safeURL)
		return
	}
	attempts := row.Attempts + 1
	wait := d.delayFor(attempts)
	if uerr := d.queue.Retry(id, lease, finished, attempts, finished.Add(wait), reason); uerr != nil {
		d.logError(row.UserID, "[%s] webhook %d failed and the next attempt was not recorded (it is tried again when the lease ends): storage_error", row.UserID, id)
		return
	}
	d.logWarn(row.UserID, "[%s] webhook failed - url: %s, attempt: %d, status: %d, error: %s, next in %s",
		row.UserID, safeURL, attempts, statusCode, reason, wait)
}

// post sends the payload once. retryable is false only for a response a retry
// cannot fix: 4xx except 408 (timeout) and 429 (rate limited).
func (d *durableDelivery) post(id uint, url string, body []byte) ([]byte, int, bool, error) {
	req, err := http.NewRequest("POST", url, bytes.NewBuffer(body))
	if err != nil {
		return nil, 0, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhookIDHeader, strconv.FormatUint(uint64(id), 10))
	resp, err := d.client.Do(req)
	if err != nil {
		return nil, 0, true, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyBytes))
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil, resp.StatusCode, true, nil
	}
	retryable := resp.StatusCode < 400 || resp.StatusCode >= 500 ||
		resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests
	return nil, resp.StatusCode, retryable, fmt.Errorf("received HTTP %d", resp.StatusCode)
}

// deliverer resumes due events every 2 s and expires old ones every 10 min.
func (d *durableDelivery) deliverer(stop <-chan struct{}) {
	tick := time.NewTicker(2 * time.Second)
	expire := time.NewTicker(10 * time.Minute)
	defer tick.Stop()
	defer expire.Stop()
	d.expireOld()
	for {
		select {
		case <-stop:
			return
		case <-expire.C:
			d.expireOld()
		case <-tick.C:
			d.deliverDue()
		}
	}
}

// deliverDue sends one batch of due events, deliveryWorkers at a time, and waits
// for the batch: a slow receiver holds one worker, not the whole queue.
func (d *durableDelivery) deliverDue() {
	now := d.now()
	ids, err := d.queue.Due(now, now.Add(-d.retention), deliveryBatch)
	if err != nil {
		d.logError("webhook", "[webhook] could not read pending events: storage_error")
		return
	}
	workers := make(chan struct{}, deliveryWorkers)
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		workers <- struct{}{}
		go func(id uint) {
			defer wg.Done()
			defer func() { <-workers }()
			d.attempt(id)
		}(id)
	}
	wg.Wait()
}

func (d *durableDelivery) expireOld() {
	lost, err := d.queue.Expire(d.now(), d.retention)
	if err != nil {
		d.logError("webhook", "[webhook] could not expire old events: storage_error")
		return
	}
	if lost > 0 {
		d.logError("webhook", "[webhook] %d events expired undelivered after %s", lost, d.retention)
	}
}

// ── storage ──────────────────────────────────────────────────────

type gormQueue struct {
	db *gorm.DB
	cipher *queueCipher
}

func newGormQueue(db *gorm.DB) (*gormQueue, error) {
	if db == nil {
		return nil, errors.New("no database")
	}
	if err := ValidateQueueSettings(); err != nil {
		return nil, err
	}
	// Do not log SQL parameters, ciphertext or database error details from queue queries.
	db = db.Session(&gorm.Session{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	cipher, err := loadQueueKeyring(os.Getenv("WEBHOOK_QUEUE_KEY"), os.Getenv("WEBHOOK_QUEUE_PREVIOUS_KEYS"))
	if err != nil {
		return nil, err
	}
	if err := db.AutoMigrate(&WebhookPending{}); err != nil {
		return nil, err
	}
	var legacy int64
	if err := db.Model(&WebhookPending{}).Where("status = ? AND url <> ?", statusPending, "").Count(&legacy).Error; err != nil {
		return nil, err
	}
	if legacy > 0 {
		return nil, errors.New("legacy plaintext pending webhooks exist; drain with previous version before enabling encrypted queue")
	}
	if err := db.Model(&WebhookPending{}).Where("status IN ?", []string{statusRefused, statusExpired}).Updates(map[string]interface{}{"body": []byte{}, "url": "", "last_error": ""}).Error; err != nil {
		return nil, err
	}
	return &gormQueue{db: db, cipher: cipher}, nil
}

func (q *gormQueue) with(timeout time.Duration) (*gorm.DB, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	return q.db.WithContext(ctx), cancel
}

func (q *gormQueue) Store(url, userID string, body []byte, now time.Time) (uint, error) {
	db, cancel := q.with(storeTimeout)
	defer cancel()
	sealed, err := q.cipher.seal(url, userID, body)
	if err != nil {
		return 0, err
	}
	row := WebhookPending{URL: "", UserID: userID, Body: sealed, Status: statusPending, NextAt: now, CreatedAt: now}
	if err := db.Create(&row).Error; err != nil {
		return 0, err
	}
	return row.ID, nil
}

func (q *gormQueue) Lease(id uint, now, until, notBefore time.Time) (*WebhookPending, bool, error) {
	db, cancel := q.with(queryTimeout)
	defer cancel()
	var row WebhookPending
	var acquired bool
	err := db.Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&WebhookPending{}).
			Where("id = ? AND status = ? AND next_at <= ? AND created_at >= ? AND (leased_until IS NULL OR leased_until <= ?)", id, statusPending, now, notBefore, now).
			Update("leased_until", until)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		if err := tx.First(&row, id).Error; err != nil {
			return err
		}
		destination, payload, err := q.cipher.open(row.UserID, row.Body)
		if err != nil || row.URL != "" {
			return errors.New("webhook queue ciphertext unavailable; inspect key or legacy rows")
		}
		row.URL, row.Body = destination, payload
		acquired = true
		return nil
	})
	if err != nil || !acquired {
		return nil, false, err
	}
	return &row, true, nil
}

func (q *gormQueue) Delivered(id uint, lease, now time.Time) error {
	db, cancel := q.with(queryTimeout)
	defer cancel()
	return leaseResult(db.Where("id = ? AND status = ? AND leased_until = ? AND leased_until > ?", id, statusPending, lease, now).Delete(&WebhookPending{}))
}

func (q *gormQueue) Refused(id uint, lease time.Time, reason string, now time.Time) error {
	db, cancel := q.with(queryTimeout)
	defer cancel()
	return leaseResult(db.Model(&WebhookPending{}).Where("id = ? AND status = ? AND leased_until = ? AND leased_until > ?", id, statusPending, lease, now).
		Updates(map[string]interface{}{"status": statusRefused, "last_error": clip(reason), "leased_until": nil, "finished_at": now, "body": []byte{}, "url": ""}))
}

func (q *gormQueue) Retry(id uint, lease, now time.Time, attempts int, next time.Time, reason string) error {
	db, cancel := q.with(queryTimeout)
	defer cancel()
	return leaseResult(db.Model(&WebhookPending{}).Where("id = ? AND status = ? AND leased_until = ? AND leased_until > ?", id, statusPending, lease, now).
		Updates(map[string]interface{}{"attempts": attempts, "next_at": next, "last_error": clip(reason), "leased_until": nil}))
}

func leaseResult(result *gorm.DB) error {
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errLeaseLost
	}
	return nil
}

func (q *gormQueue) Due(now, notBefore time.Time, limit int) ([]uint, error) {
	db, cancel := q.with(queryTimeout)
	defer cancel()
	var ids []uint
	err := db.Model(&WebhookPending{}).
		Where("status = ? AND next_at <= ? AND created_at >= ? AND (leased_until IS NULL OR leased_until < ?)", statusPending, now, notBefore, now).
		Order(clause.OrderByColumn{Column: clause.Column{Name: "next_at"}}).
		Order(clause.OrderByColumn{Column: clause.Column{Name: "id"}}).
		Limit(limit).Pluck("id", &ids).Error
	return ids, err
}

func (q *gormQueue) Expire(now time.Time, retention time.Duration) (int64, error) {
	db, cancel := q.with(queryTimeout)
	defer cancel()
	res := db.Model(&WebhookPending{}).
		Where("status = ? AND created_at < ? AND (leased_until IS NULL OR leased_until <= ?)", statusPending, now.Add(-retention), now).
		Updates(map[string]interface{}{"status": statusExpired, "leased_until": nil, "finished_at": now, "body": []byte{}, "url": ""})
	if res.Error != nil {
		return 0, res.Error
	}
	err := db.Where("status <> ? AND COALESCE(finished_at, created_at) < ?", statusPending, now.Add(-keepFinishedFor)).
		Delete(&WebhookPending{}).Error
	return res.RowsAffected, err
}

// ── settings and helpers ─────────────────────────────────────────

// webhookRetention reads WEBHOOK_RETENTION (a Go duration, default 72h).
func webhookRetention() time.Duration {
	raw := strings.TrimSpace(os.Getenv("WEBHOOK_RETENTION"))
	if raw == "" {
		return defaultWebhookRetention
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return defaultWebhookRetention
	}
	return d
}

// webhookTimeout reads WEBHOOK_TIMEOUT_SECONDS (seconds, default 10).
func webhookTimeout() time.Duration {
	raw := strings.TrimSpace(os.Getenv("WEBHOOK_TIMEOUT_SECONDS"))
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds <= 0 || seconds > 600 {
		return defaultWebhookTimeoutSeconds * time.Second
	}
	return time.Duration(seconds) * time.Second
}

// webhookRetryDelays reads WEBHOOK_RETRY_DELAYS ("5s,15s,1m,..."). An invalid
// value (including a zero or negative delay) falls back to the default and is
// reported in the log.
func webhookRetryDelays(loggerWrapper *logger_wrapper.LoggerManager) []time.Duration {
	raw := strings.TrimSpace(os.Getenv("WEBHOOK_RETRY_DELAYS"))
	if raw == "" {
		delays, _ := parseRetryDelays(defaultWebhookRetryDelays)
		return delays
	}
	delays, err := parseRetryDelays(raw)
	if err != nil {
		if loggerWrapper != nil {
			loggerWrapper.GetLogger("webhook").LogWarn("[webhook] invalid WEBHOOK_RETRY_DELAYS, using defaults")
		}
		delays, _ = parseRetryDelays(defaultWebhookRetryDelays)
	}
	return delays
}

func parseRetryDelays(raw string) ([]time.Duration, error) {
	parts := strings.Split(raw, ",")
	delays := make([]time.Duration, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty delay in %q", raw)
		}
		d, err := time.ParseDuration(part)
		if err != nil {
			return nil, err
		}
		// A zero wait would hammer a receiver that is down.
		if d <= 0 {
			return nil, fmt.Errorf("delay %q must be positive", part)
		}
		delays = append(delays, d)
	}
	return delays, nil
}

func clip(s string) string {
	if len(s) > 300 {
		return s[:300]
	}
	return s
}

// withoutSecret drops what may carry a credential: the user info
// (user:password@) and the query string (?token=...).
func withoutSecret(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		out := u.Scheme + "://" + u.Host + u.EscapedPath()
		if u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
			out += "?…"
		}
		return out
	}
	if i := strings.IndexAny(raw, "?#"); i >= 0 {
		return raw[:i] + "?…"
	}
	return raw
}

// redactError writes the error without the receiver URL's credentials: the Go
// HTTP client repeats the full URL (query included) in its error message.
func redactError(err error, rawURL string) string {
	if err == nil {
		return ""
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Sprintf("%s %q: %v", urlErr.Op, withoutSecret(rawURL), urlErr.Err)
	}
	msg := err.Error()
	if rawURL != "" {
		msg = strings.ReplaceAll(msg, rawURL, withoutSecret(rawURL))
	}
	return msg
}

// truncateForLog limits what is written to the log: the response body may carry
// message content, so only the first 200 characters are kept.
func truncateForLog(body []byte) string {
	text := strings.TrimSpace(string(body))
	if text == "" {
		return "-"
	}
	runes := []rune(text)
	if len(runes) > maxLoggedResponseBody {
		return string(runes[:maxLoggedResponseBody]) + "...(truncated)"
	}
	return text
}

func (d *durableDelivery) logger(userID string) *logger_wrapper.Logger {
	if d.loggerWrapper == nil {
		return nil
	}
	return d.loggerWrapper.GetLogger(userID)
}

func (d *durableDelivery) logInfo(userID, format string, args ...interface{}) {
	if l := d.logger(userID); l != nil {
		l.LogInfo(format, args...)
	}
}

func (d *durableDelivery) logWarn(userID, format string, args ...interface{}) {
	if l := d.logger(userID); l != nil {
		l.LogWarn(format, args...)
	}
}

func (d *durableDelivery) logError(userID, format string, args ...interface{}) {
	if l := d.logger(userID); l != nil {
		l.LogError(format, args...)
	}
}
