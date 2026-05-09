package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"

	"github.com/akashbhardwaj23/battleofworlds/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishGob[T any](ch *amqp.Channel, key string, val T) error {
	var buff bytes.Buffer
	encoder := gob.NewEncoder(&buff)

	err := encoder.Encode(val)

	if err != nil {
		fmt.Println(err)
		return err
	}

	fmt.Println(string(buff.String()))

	fmt.Println("2nd time ", string(buff.String()))

	error := ch.PublishWithContext(context.Background(), routing.ExchangeBattleWorldsTopic, key, false, false, amqp.Publishing{
		ContentType: "application/gob",
		Body:        buff.Bytes(),
	})

	return error
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T) AckType,
	unmarshaller func([]byte) (T, error),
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
		for ampqDelivery := range ampqDeliveryChan {

			if ampqDelivery.ContentType == "application/gob" {
				resolvedMsg, err := unmarshaller(ampqDelivery.Body)

				if err != nil {
					fmt.Println("resolved message ", resolvedMsg)
					fmt.Println(err)
					return
				}

				ackType := handler(resolvedMsg)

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

		}
	}()

	return nil
}
