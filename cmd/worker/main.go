package main

import (
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"lab8_go/model"

	amqp "github.com/rabbitmq/amqp091-go"
)

const workers = 3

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

	if err := ch.Qos(workers, 0, false); err != nil {
		log.Fatal(err)
	}

	msgs, err := ch.Consume(q.Name, "worker", false, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("[WORKER] starting pool with %d goroutines (prefetch=%d)", workers, workers)

	var wg sync.WaitGroup
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for msg := range msgs {
				var task model.VideoTask
				if err := json.Unmarshal(msg.Body, &task); err != nil {
					log.Printf("[WORKER-%d] [ERROR] bad json: %v -> nack", id, err)
					msg.Nack(false, false)
					continue
				}
				log.Printf("[WORKER-%d] got id=%s file=%s res=%s", id, task.ID, task.Filename, task.Resolution)
				time.Sleep(1 * time.Second)
				log.Printf("[WORKER-%d] [DONE] id=%s -> ack", id, task.ID)
				msg.Ack(false)
			}
			log.Printf("[WORKER-%d] stopped", id)
		}(i)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig

	log.Println("[WORKER] shutting down")
	ch.Cancel("worker", false)
	wg.Wait()
	log.Println("[WORKER] bye")
}