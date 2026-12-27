package config

import (
	"fmt"
	"strings"
)

func loadBroker(getenv func(string) string) (Broker, error) {
	var cfg Broker
	raw, err := required(getenv, "BROKER_BROKERS")
	if err != nil {
		return cfg, err
	}
	for address := range strings.SplitSeq(raw, ",") {
		address = strings.TrimSpace(address)
		if address == "" {
			return cfg, fmt.Errorf("BROKER_BROKERS contains an empty address")
		}
		cfg.Addresses = append(cfg.Addresses, address)
	}
	if cfg.Timeout, err = duration(getenv, "BROKER_TIMEOUT"); err != nil {
		return cfg, err
	}
	for _, field := range []struct {
		name string
		out  *string
	}{
		{"TRIP_EVENTS_TOPIC", &cfg.EventsTopic},
		{"TRIP_COMMANDS_TOPIC", &cfg.CommandsTopic},
		{"TRIP_COMMANDS_DLQ_TOPIC", &cfg.DLQTopic},
		{"CONSUMER_GROUP", &cfg.Group},
	} {
		if *field.out, err = required(getenv, field.name); err != nil {
			return cfg, err
		}
	}
	if cfg.EventsTopic == cfg.CommandsTopic || cfg.DLQTopic == cfg.CommandsTopic || cfg.DLQTopic == cfg.EventsTopic {
		return cfg, fmt.Errorf("broker topics must be distinct")
	}
	return cfg, nil
}
