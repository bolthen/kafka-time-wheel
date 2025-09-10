package wheelmsg

import "github.com/bolthen/kafka-time-wheel/pkg/models"

type TopologyProvider interface {
	OrderedDesc() ([]models.WheelInfo, error)
}
