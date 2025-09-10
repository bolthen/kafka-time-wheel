package steps

import (
	"encoding/json"

	"github.com/bolthen/kafka-time-wheel/pkg/etl"
	"github.com/bolthen/kafka-time-wheel/pkg/models"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

var _ etl.MapFuncT[*kafka.Message, *models.ScheduledMsg] = (*KafkaDeserializer[models.ScheduledMsg])(nil).Unmarshal

type KafkaDeserializer[T any] struct {
}

func (sd *KafkaDeserializer[T]) Unmarshal(f *etl.Flow, msg *kafka.Message) (*T, error) {
	var result = new(T)
	if err := json.Unmarshal(msg.Value, result); err != nil {
		return nil, err
	}

	return result, nil
}
