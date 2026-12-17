package webhook_producer

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

type webhookProducer struct {
	url           string
	loggerWrapper *logger_wrapper.LoggerManager
	// durable is set by EnableDurableQueue (WEBHOOK_DURABLE_QUEUE=true). Nil:
	// the in-memory retry below.
	durable *durableDelivery
	// inMemory replaces the in-memory retry in tests; nil runs sendWebhookWithRetry.
	inMemory func(url string, payload []byte, userID string)
}

func NewWebhookProducer(
	url string,
	loggerWrapper *logger_wrapper.LoggerManager,
) producer_interfaces.Producer {
	return &webhookProducer{
		url:           url,
		loggerWrapper: loggerWrapper,
	}
}

func (p *webhookProducer) Produce(
	queueName string,
	payload []byte,
	webhookUrl string,
	userID string,
) error {
	splitQueue := strings.Split(queueName, ".")

	if len(splitQueue) < 2 {
		return nil
	}

	for _, url := range []string{p.url, webhookUrl} {
		if url == "" {
			continue
		}
		if p.durable != nil && p.durable.enqueue(url, payload, userID) {
			continue
		}
		if p.inMemory != nil {
			p.inMemory(url, payload, userID)
			continue
		}
		go p.sendWebhookWithRetry(url, payload, 5, 30*time.Second, userID)
	}

	return nil
}

func (p *webhookProducer) sendWebhookWithRetry(url string, body []byte, maxRetries int, retryInterval time.Duration, userID string) {
	for i := 0; i < maxRetries; i++ {
		err, _, statusCode := p.sendWebhook(url, body, userID)
		if err == nil {
			p.loggerWrapper.GetLogger(userID).LogInfo("[%s] webhook sent successfully - status: %d", userID, statusCode)
			return
		}
		p.loggerWrapper.GetLogger(userID).LogWarn("[%s] webhook failed - attempt: %d, status: %d", userID, i+1, statusCode)

		if i+1 < maxRetries {
			time.Sleep(retryInterval)
		}
	}
	p.loggerWrapper.GetLogger(userID).LogError("[%s] webhook failed after maximum retries", userID)
}

func (p *webhookProducer) sendWebhook(url string, body []byte, userID string) (error, []byte, int) {
	req, err := http.NewRequest("POST", url, bytes.NewBuffer(body))
	if err != nil {
		return err, nil, 0
	}

	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{
		Timeout: webhookTimeout(),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return err, nil, 0
	}
	defer resp.Body.Close()

	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("received HTTP %d", resp.StatusCode), nil, resp.StatusCode
	}

	return nil, nil, resp.StatusCode
}

// CreateGlobalQueues não faz nada para webhook producer
func (p *webhookProducer) CreateGlobalQueues() error {
	return nil
}
