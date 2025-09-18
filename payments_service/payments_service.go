package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

type Order struct {
	OrderID int64  `json:"order_id"`
	Item    string `json:"item"`
}

type Payment struct {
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
	log.Println("[payments] Kafka broker:", broker)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       "orders",
		GroupID:     "payments-group",
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{broker},
		Topic:   "payments",
	})
	defer writer.Close()

	log.Println("[payments] started - waiting for orders...")
	for {
		m, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Println("[payments] error reading message:", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var order Order
		if err := json.Unmarshal(m.Value, &order); err != nil {
			log.Println("[payments] invalid order payload:", err)
			continue
		}

		log.Println("[payments] processing order:", order.OrderID, "item:", order.Item)

		// simulate processing
		time.Sleep(300 * time.Millisecond)

		payment := Payment{OrderID: order.OrderID, Status: "paid"}
		payload, _ := json.Marshal(payment)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = writer.WriteMessages(ctx, kafka.Message{Value: payload})
		cancel()
		if err != nil {
			log.Println("[payments] failed to write payment event:", err)
			continue
		}
		log.Println("[payments] emitted payment event:", payment)
	}
}
