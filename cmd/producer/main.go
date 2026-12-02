package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"lab8_go/model"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare("video_tasks", true, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	for i := 1; i <= 6; i++ {
		task := model.VideoTask{
			ID:         uuid.NewString(),
			Filename:   fmt.Sprintf("video_%d.mp4", i),
			Resolution: "720p",
			CreatedAt:  time.Now(),
		}

		body, err := json.Marshal(task)
		if err != nil {
			log.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = ch.PublishWithContext(ctx, "", q.Name, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		})
		cancel()
		if err != nil {
			log.Fatal(err)
		}

		log.Printf("[PRODUCER] sent task id=%s file=%s", task.ID, task.Filename)
	}
}