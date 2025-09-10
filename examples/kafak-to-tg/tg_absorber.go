package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bolthen/kafka-time-wheel/pkg/etl"
	"github.com/bolthen/kafka-time-wheel/pkg/wheelmsg"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/sethvargo/go-retry"
	"go.uber.org/zap"
)

var sendBackoff = retry.WithMaxRetries(15,
	retry.WithMaxDuration(time.Minute,
		retry.WithJitterPercent(15,
			retry.NewFibonacci(5*time.Second))))

type tgAbsorber[S any] struct {
	client *http.Client
	wgDone sync.WaitGroup
	log    *zap.Logger
}

func newTgAbsorber[S any](log *zap.Logger) *tgAbsorber[S] {
	return &tgAbsorber[S]{
		client: &http.Client{Timeout: 5 * time.Second},
		wgDone: sync.WaitGroup{},
		log:    log,
	}
}

func (t *tgAbsorber[S]) Absorb(flow *etl.Flow, items <-chan etl.Item[*kafka.Message, S]) <-chan error {
	end := make(chan error, 1)

	t.wgDone.Add(1)
	go func() {
		defer t.wgDone.Done()
		defer close(end)
		defer func() { end <- flow.Ctx.Err() }()

		for {
			select {
			case <-flow.Ctx.Done():
				return
			case item, ok := <-items:
				if !ok {
					return
				}

				msg := item.Value

				var msgTime time.Time
				for _, h := range msg.Headers {
					if h.Key == wheelmsg.TargetTimeHeader {
						readUnix, err := strconv.ParseInt(string(h.Value), 10, 64)
						if err != nil {
							t.log.Warn("failed to parse header ts", zap.Error(err), zap.String("header", string(h.Value)))
							continue
						}
						msgTime = time.Unix(readUnix, 0)
					}
				}

				diff := time.Since(msgTime)

				text := fmt.Sprintf(
					"📩 New Kafka message\n"+
						"Topic:   %s\n"+
						"Offset:\t%d\n"+
						"Value: \t%s\n"+
						"Lag:      %s",
					*msg.TopicPartition.Topic,
					msg.TopicPartition.Offset,
					msg.Value,
					diff)

				if err := t.sendMessage(flow.Ctx, text); err != nil {
					t.log.Error("failed to send telegram message", zap.Error(err))
				} else {
					t.log.Info("telegram message sent", zap.Int64("offset", int64(msg.TopicPartition.Offset)))
				}
			}
		}
	}()

	return end
}

func (t *tgAbsorber[S]) sendMessage(ctx context.Context, text string) error {
	apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", TgBotToken)

	data := url.Values{}
	data.Set("chat_id", strconv.FormatInt(TgChatId, 10))
	data.Set("text", text)

	req, err := http.NewRequestWithContext(ctx, "POST", apiURL, strings.NewReader(data.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	return retry.Do(ctx, sendBackoff, func(ctx context.Context) error {
		resp, err := t.client.Do(req)
		if err != nil {
			return retry.RetryableError(err)
		}
		defer func() {
			_ = resp.Body.Close()
		}()

		if resp.StatusCode >= 300 {
			t.log.Warn("failed to send telegram message", zap.Int("status_code", resp.StatusCode))
			return retry.RetryableError(fmt.Errorf("telegram api returned status %d", resp.StatusCode))
		}

		return nil
	})
}

func (t *tgAbsorber[S]) Close() {
	t.wgDone.Wait()
}
