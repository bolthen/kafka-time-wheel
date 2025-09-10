package config

import "os"

var (
	KafkaBrokersEnv      = os.Getenv("KAFKA_BROKERS")
	KafkaSaslUsernameEnv = os.Getenv("KAFKA_SASL_USERNAME")
	KafkaSaslPasswordEnv = os.Getenv("KAFKA_SASL_PASSWORD")
)
