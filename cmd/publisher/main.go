// Command publisher sends demo jobs with publisher confirms.
//
//	go run ./cmd/publisher -n 10000 -bad 0.01
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/viktorpeters/reliable-worker/internal/broker"
	"github.com/viktorpeters/reliable-worker/internal/job"
)

func main() {
	n := flag.Int("n", 1000, "jobs to publish")
	bad := flag.Float64("bad", 0, "fraction of jobs with an invalid payload (they must end in the DLQ)")
	prefix := flag.String("prefix", fmt.Sprintf("run-%d", time.Now().Unix()), "job ID prefix")
	flag.Parse()

	url := os.Getenv("AMQP_URL")
	if url == "" {
		url = "amqp://guest:guest@localhost:5672/"
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	if err := broker.Declare(ch, []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}); err != nil {
		log.Fatal(err)
	}
	pub, err := broker.NewPublisher(conn)
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	badCount := 0
	for i := range *n {
		payload := json.RawMessage(fmt.Sprintf(`{"to":"user%d@example.com","subject":"Your results are ready"}`, i))
		if rand.Float64() < *bad {
			payload = json.RawMessage(`{"subject":"missing recipient"}`)
			badCount++
		}
		j := job.Job{ID: fmt.Sprintf("%s-%06d", *prefix, i), Type: "email.send", Payload: payload, CreatedAt: time.Now().UTC()}
		body, _ := json.Marshal(j)
		if err := pub.Publish(ctx, "work", body, nil, j.ID); err != nil {
			log.Fatalf("publish %s: %v", j.ID, err)
		}
	}
	fmt.Printf("published=%d invalid=%d prefix=%s\n", *n, badCount, *prefix)
}
