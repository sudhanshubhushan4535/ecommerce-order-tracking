package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

type Order struct {
	OrderID int64  `json:"order_id"`
	Item    string `json:"item"`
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
	log.Println("[orders] Kafka broker:", broker)

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: []string{broker},
		Topic:   "orders",
	})
	defer writer.Close()

	r := gin.Default()

	r.POST("/order", func(c *gin.Context) {
		var req struct {
			Item string `json:"item"`
		}
		if err := c.BindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
			return
		}

		order := Order{
			OrderID: time.Now().UnixNano(),
			Item:    req.Item,
		}

		payload, err := json.Marshal(order)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "marshal failed"})
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err = writer.WriteMessages(ctx, kafka.Message{
			Value: payload,
		})
		if err != nil {
			log.Println("[orders] failed to write to kafka:", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to write to Kafka"})
			return
		}

		log.Println("[orders] Order placed:", order)
		c.JSON(http.StatusOK, gin.H{"status": "order placed", "order_id": order.OrderID})
	})

	port := os.Getenv("ORDERS_PORT")
	if port == "" {
		port = "5000"
	}
	addr := ":" + port
	log.Println("[orders] running on", addr)
	if err := r.Run(addr); err != nil {
		log.Fatal(err)
	}
}
