package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

type AckType string

const (
	Durable   SimpleQueueType = "durable"
	Transient SimpleQueueType = "transient"
)

const (
	Ack         AckType = "Ack"
	NackRequeue AckType = "NackRequeue"
	NackDiscard AckType = "NackDiscard"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	jsonBytes, err := json.Marshal(val)

	if err != nil {
		fmt.Println(err)
		return err
	}

	error := ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        jsonBytes,
	})

	return error

}

func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {
	ch, err := conn.Channel()

	if err != nil {
		fmt.Println(err)
		return nil, amqp.Queue{}, err
	}

	var durable = false
	var autoDelete = true
	var exclusive = true

	if queueType == Durable {
		durable = true
		autoDelete = false
		exclusive = false
	}

	queue, err := ch.QueueDeclare(queueName, durable, autoDelete, exclusive, false, amqp.Table{
		"x-dead-letter-exchange": "battleofworlds_dlx",
	})

	if err != nil {
		fmt.Println("queue declare error ", err)
		return nil, amqp.Queue{}, err
	}

	errorQueueBind := ch.QueueBind(queueName, key, exchange, false, nil)

	if errorQueueBind != nil {
		fmt.Println("pause test error ", errorQueueBind)
		return nil, amqp.Queue{}, errorQueueBind
	}

	return ch, queue, nil

}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
) error {
	ch, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)

	if err != nil {
		fmt.Println(err)
		return err
	}

	ampqDeliveryChan, err := ch.Consume(queueName, "", false, false, false, false, nil)

	if err != nil {
		fmt.Println(err)
		return err
	}

	go func() {
		var msg T
		for ampqDelivery := range ampqDeliveryChan {
			json.Unmarshal(ampqDelivery.Body, &msg)

			ackType := handler(msg)

			switch ackType {
			case Ack:
				ampqDelivery.Ack(false)
				fmt.Println("Message Acknowleged")
			case NackRequeue:
				ampqDelivery.Nack(false, true)
				fmt.Println("Message Rejected But Requeued")
			case NackDiscard:
				ampqDelivery.Nack(false, false)
				fmt.Println("Message Rejected")
			}

			ampqDelivery.Ack(false)
		}
	}()

	return nil
}
