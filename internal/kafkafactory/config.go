package kafkafactory

import (
	"strings"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	groupId = "timeWheelScroller"
)

func DataConsumerConfig(hosts, username, password string) *kafka.ConfigMap {
	return enrichAuthIfNeeded(&kafka.ConfigMap{
		"bootstrap.servers":             hosts,
		"group.id":                      groupId,
		"auto.offset.reset":             "earliest",
		"enable.auto.commit":            false,
		"enable.partition.eof":          true,
		"partition.assignment.strategy": "roundrobin", // cooperative-sticky,roundrobin,range
	}, username, password)
}

func DataProducerConfig(hosts, username, password string) *kafka.ConfigMap {
	return enrichAuthIfNeeded(&kafka.ConfigMap{"bootstrap.servers": hosts}, username, password)
}

func AdminConfig(hosts, username, password string) *kafka.ConfigMap {
	return enrichAuthIfNeeded(&kafka.ConfigMap{"bootstrap.servers": hosts}, username, password)
}

func enrichAuthIfNeeded(cfg *kafka.ConfigMap, username, password string) *kafka.ConfigMap {
	if strings.TrimSpace(username) != "" && strings.TrimSpace(password) != "" {
		_ = cfg.SetKey("security.protocol", "SASL_PLAINTEXT")
		_ = cfg.SetKey("security.protocol", "SASL_SSL")
		_ = cfg.SetKey("security.sasl.username", username)
		_ = cfg.SetKey("security.sasl.password", password)
	}

	return cfg
}
