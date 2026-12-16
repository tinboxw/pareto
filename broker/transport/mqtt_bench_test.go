package transport

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkMQTTDispatch(b *testing.B) {
	for _, n := range []int{8, 256} {
		c := &MQTT{ctx: context.Background(), subs: make(map[string]mqttSubscription)}
		session := new(mqttSession)
		c.online.Store(session)
		calls := 0
		sub := mqttSubscription{handler: func(Message) { calls++ }}
		for i := 0; i < n; i++ {
			c.subs[fmt.Sprintf("cars/%d/status", i)] = sub
		}
		c.subs["cars/+/gps"] = sub
		for _, tc := range []struct {
			name, topic string
			hit         bool
		}{
			{"exact", "cars/1/status", true},
			{"wildcard", "cars/1/gps", true},
			{"miss", "cars/1/other", false},
		} {
			b.Run(fmt.Sprintf("%d/%s", n, tc.name), func(b *testing.B) {
				item := mqttDelivery{session, Message{Address: tc.topic}}
				calls = 0
				for i := 0; i < b.N; i++ {
					c.deliver(item)
				}
				if tc.hit && calls != b.N || !tc.hit && calls != 0 {
					b.Fatal(calls)
				}
			})
		}
	}
}
