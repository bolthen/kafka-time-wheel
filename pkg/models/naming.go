package models

import "regexp"

// _timewheel.wheel.1m.data.0
// _timewheel.wheel.1m.data.1
// _timewheel.wheel.1m.data.2
// _timewheel.wheel.1m.data.3
// _timewheel.wheel.5m.data.0
// _timewheel.wheel.5m.data.1
// _timewheel.wheel.20m.data.0
// _timewheel.wheel.20m.data.1
// _timewheel.wheel.1h.data.0
// _timewheel.wheel.1h.data.1
// _timewheel.wheel.1h.data.2
// _timewheel.wheel.1h.data.3
// _timewheel.wheel.1d.data.0
// _timewheel.wheel.1d.data.1

const (
	WheelsTopicPattern = `^_timewheel\.wheel\..*\.data\..*$`
)

var (
	WheelsTopicsRegexp = regexp.MustCompile(`_timewheel\.wheel\.(\d+)([smhd])\.data\.(\d+)`)
)
