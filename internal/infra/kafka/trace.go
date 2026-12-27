package kafka

import (
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

type recordHeaders struct{ record *kgo.Record }

func (c recordHeaders) Get(key string) string {
	for index := len(c.record.Headers) - 1; index >= 0; index-- {
		header := c.record.Headers[index]
		if strings.EqualFold(header.Key, key) {
			return string(header.Value)
		}
	}
	return ""
}

func (c recordHeaders) Set(key, value string) {
	kept := c.record.Headers[:0]
	for _, header := range c.record.Headers {
		if !strings.EqualFold(header.Key, key) {
			kept = append(kept, header)
		}
	}
	kept = append(kept, kgo.RecordHeader{Key: key, Value: []byte(value)})
	c.record.Headers = kept
}

func (c recordHeaders) Keys() []string {
	keys := make([]string, 0, len(c.record.Headers))
	for _, header := range c.record.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}
