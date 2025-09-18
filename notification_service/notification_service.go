package main

import (
	"context"
	"encoding/json"
	"log"
	"os"

	"github.com/segmentio/kafka-go"
)

type Inventory struct {
	OrderID int64  `json:"order_id"`
	Status  string `json:"status"`
}

func getBroker() string {
	b := os.Getenv("KAFKA_BROKER")
	if b == "" {
		b = "localhost:9092"
	}
	return b
}

func main() {
	broker := getBroker()
	log.Println("[notification] Kafka broker:", broker)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       "inventory",
		GroupID:     "notification-group",
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	log.Println("[notification] started - waiting for inventory events...")
	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("[notification] error reading message:", err)
			continue
		}
		var ev Inventory
		if err := json.Unmarshal(m.Value, &ev); err != nil {
			log.Println("[notification] invalid payload:", err)
			continue
		}
		// In real app you'd call an email/SMS service; here we just log
		log.Printf("[notification] 📩 Order %d -> %s\n", ev.OrderID, ev.Status)
	}
}
