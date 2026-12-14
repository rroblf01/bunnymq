package broker

import (
	"strconv"
	"testing"

	"github.com/rroblf01/bunnymq/internal/model"
)

// A queue with a soft limit keeps only its newest ready messages, as
// RabbitMQ's MQTT QoS 0 queue does for a client that does not keep up.
func TestQueueSoftLimit(t *testing.T) {
	_, v := newSemanticsBroker(t)
	q, err := v.DeclarePluginQueue("mqtt-subscription-sqos0", true, false, nil, "", "rabbit_mqtt_qos0_queue")
	if err != nil {
		t.Fatal(err)
	}
	q.SetSoftLimit(3)
	if err := v.BindQueue(q.Name, "amq.topic", "t", nil); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		if _, err := v.Publish("amq.topic", "t", &model.Message{Body: []byte(strconv.Itoa(i))}); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for {
		e, _, ok := q.Get(true)
		if !ok {
			break
		}
		got = append(got, string(e.Message.Body))
	}
	if len(got) != 3 || got[0] != "2" || got[2] != "4" {
		t.Fatalf("kept %v, want the newest three", got)
	}
}
