package main

import (
	"fmt"
	"os"
	"os/signal"

	"github.com/akashbhardwaj23/battleofworlds/internal/gamelogic"
	"github.com/akashbhardwaj23/battleofworlds/internal/pubsub"
	"github.com/akashbhardwaj23/battleofworlds/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

const ConnectionString = "amqp://guest:guest@localhost:5672/"

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")

	if err != nil {
		fmt.Print(err)
		return
	}

	defer conn.Close()

	fmt.Println("Connection Was Successfull")

	routingKey := fmt.Sprintf("%s.%s", "game_logs", "*")

	ch, _, err := pubsub.DeclareAndBind(conn, "battleofworlds_topic", "game_logs", routingKey, pubsub.Durable)

	if err != nil {
		fmt.Println(err)
		return
	}

	pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsDirect, routing.PauseKey, routing.PlayingState{
		IsPaused: true,
	})

	if err != nil {
		fmt.Println(err)
		return
	}

	gamelogic.PrintServerHelp()

	for {
		words := gamelogic.GetInput()

		if len(words) == 0 {
			continue
		}

		if words[0] == "pause" {
			fmt.Println("You are sending a pause message")

			pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: true,
			})
		} else if words[0] == "resume" {
			fmt.Println("You are sending a resume message")
			pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: false,
			})
		} else if words[0] == "quit" {
			fmt.Println("You are exiting")
			break
		} else {
			fmt.Println("Command is Invalid")
		}

	}

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	defer fmt.Println("Program Is Shutting down")
	<-signalChan

}
