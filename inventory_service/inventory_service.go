package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

type Payment struct {
	OrderID int64  `json:"order_id"`
	Status  string `json:"status"`
}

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
	log.Println("[inventory] Kafka broker:", broker)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       "payments",
		GroupID:     "inventory-group",
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{broker},
		Topic:   "inventory",
	})
	defer writer.Close()

	log.Println("[inventory] started - waiting for payments...")
	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("[inventory] error reading message:", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var payment Payment
		if err := json.Unmarshal(m.Value, &payment); err != nil {
			log.Println("[inventory] invalid payment payload:", err)
			continue
		}

		log.Println("[inventory] received payment:", payment.OrderID, "status:", payment.Status)

		// simulate check & reserve
		time.Sleep(200 * time.Millisecond)
		status := "item_reserved"
		if payment.Status != "paid" {
			status = "item_unavailable"
		}

		inv := Inventory{OrderID: payment.OrderID, Status: status}
		payload, _ := json.Marshal(inv)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = writer.WriteMessages(ctx, kafka.Message{Value: payload})
		cancel()
		if err != nil {
			log.Println("[inventory] failed to write inventory event:", err)
			continue
		}
		log.Println("[inventory] emitted inventory event:", inv)
	}
}
