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

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")

	if err != nil {
		fmt.Println("connection error", err)
		return
	}

	defer conn.Close()

	fmt.Println("Connection Was Successfull")

	username, err := gamelogic.ClientWelcome()

	if err != nil {
		fmt.Println("welcome error", err)
		return
	}

	// queueName := fmt.Sprintf("%s.%s", routing.PauseKey, username)

	gamestate := gamelogic.NewGameState(username)

	routingKeyMove := fmt.Sprintf("%s.%s", "army_moves", "*")

	armyMoveQueueName := fmt.Sprintf("%s.%s", "army_moves", username)

	// pubsub.SubscribeJSON(conn, routing.ExchangeBattleWorldsDirect, queueName, routing.PauseKey, pubsub.Transient, handlerPause(gamestate))

	pubsub.SubscribeJSON(conn, routing.ExchangeBattleWorldsTopic, armyMoveQueueName, routingKeyMove, pubsub.Transient, func(move gamelogic.ArmyMove) {
		gamestate.HandleMove(move)
		fmt.Print(">")
	})

	// ch, _, err := pubsub.DeclareAndBind(conn, routing.ExchangeBattleWorldsTopic, armyMoveQueueName, routingKeyMove, pubsub.Transient)

outer:
	for {
		words := gamelogic.GetInput()
		switch words[0] {
		case "spawn":
			gamestate.CommandSpawn(words)
		case "move":
			move, err := gamestate.CommandMove(words)
			if err != nil {
				fmt.Println(err)
				continue
			}
			fmt.Println("It worked", move)
			ch, _ := conn.Channel()
			pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsTopic, routingKeyMove, move)

		case "status":
			gamestate.CommandStatus()

		case "help":
			gamelogic.PrintClientHelp()

		case "spam":
			fmt.Println("Spamming Not Allowed Yet")

		case "quit":
			gamelogic.PrintQuit()
			break outer

		default:
			fmt.Println("Entered Wrong Command")
			continue
		}
	}

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	defer fmt.Println("Program Is Shutting down")
	<-signalChan
}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) {
	return func(ps routing.PlayingState) {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
	}
}
