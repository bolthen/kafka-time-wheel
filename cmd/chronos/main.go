package main

import (
	"C"
	"fmt"
	"os"
	"strings"

	"github.com/bolthen/kafka-time-wheel/internal/config"
	"github.com/bolthen/kafka-time-wheel/internal/userruntime"
	"github.com/bolthen/kafka-time-wheel/internal/wheelticker"

	"go.uber.org/zap"
)

func main() {
	log := config.CreateLogger()
	defer func() {
		if err := log.Sync(); err != nil {
			fmt.Printf("error syncing zap logger: %v", err)
		}
	}()

	exitCode, err := run(log)
	log.Info("program completed", zap.Error(err))
	os.Exit(exitCode)
}

func run(log *zap.Logger) (int, error) {
	if strings.TrimSpace(config.KafkaBrokersEnv) == "" {
		log.Error("kafka brokers are not configured (missing KAFKA_BROKERS env)")
		return 1, fmt.Errorf("missing KAFKA_BROKERS env")
	}

	wt, err := wheelticker.StartNewTicker(
		userruntime.RootContext,
		config.KafkaBrokersEnv,
		config.KafkaSaslUsernameEnv,
		config.KafkaSaslPasswordEnv,
		log)
	if err != nil {
		log.Error("error starting wheelticker", zap.Error(err))
		userruntime.CancelRootContext()
		return 1, err
	}
	defer func() {
		if err := wt.Close(); err != nil {
			log.Error("failed to close wheel consumer", zap.Error(err))
		} else {
			log.Info("wheel consumer closed successfully")
		}
	}()

	var rootErr error
	var exitCode int
	select {
	case <-userruntime.RootContext.Done():
		rootErr = fmt.Errorf("os signal")
		exitCode = 0
	case rootErr = <-wt.Errors():
		exitCode = 2
	}

	log.Info("execution interrupted, closing...")
	return exitCode, rootErr
}
