package main

import (
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"time"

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

	//Move Handler In this handler we will handle the move and if the move is safe we will ack the message and if the move is not safe we will nack the message and requeue it and if the move is not valid we will nack the message and discard it
	pubsub.SubscribeJSON(conn, routing.ExchangeBattleWorldsTopic, armyMoveQueueName, routingKeyMove, pubsub.Transient, func(move gamelogic.ArmyMove) pubsub.AckType {
		ch, _ := conn.Channel()
		defer ch.Close()
		moveOutcome := gamestate.HandleMove(move, ch)

		if moveOutcome == gamelogic.MoveOutcomeMakeWar {
			routingKey := fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, username)
			err := pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsTopic, routingKey, gamelogic.RecognitionOfWar{
				Attacker: move.Player,
				Defender: gamestate.GetPlayerSnap(),
			})
			if err != nil {
				fmt.Println("Error publishing war recognition:", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		} else if moveOutcome == gamelogic.MoveOutComeSafe {
			fmt.Print("> ")
			return pubsub.Ack
		} else {
			fmt.Print("> ")
			fmt.Println("here")
			return pubsub.NackDiscard
		}

	})

	routingKeyWarHandler := fmt.Sprintf("%s.#", routing.WarRecognitionsPrefix)

	pubsub.SubscribeJSON(conn, routing.ExchangeBattleWorldsTopic, "war", routingKeyWarHandler, pubsub.Durable, func(rw gamelogic.RecognitionOfWar) pubsub.AckType {
		defer fmt.Print("> ")
		ch, _ := conn.Channel()
		defer ch.Close()
		fmt.Println("Here in gamestate handler for the war queue")
		outcome, winner, loser := gamestate.HandleWar(rw)
		fmt.Println("Outcome of the war is", outcome)

		routingKeyWarOutcome := fmt.Sprintf("%s.%s", routing.GameLogSlug, username)
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon:
			msg := fmt.Sprintf("%s won a war against %s", winner, loser)
			err := pubsub.PublishGob(ch, routingKeyWarOutcome, routing.GameLog{
				CurrentTime: time.Now(),
				Message:     msg,
				Username:    username,
			})

			if err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.WarOutcomeYouWon:
			msg := fmt.Sprintf("%s won a war against %s", winner, loser)
			err := pubsub.PublishGob(ch, routingKeyWarOutcome, routing.GameLog{
				CurrentTime: time.Now(),
				Message:     msg,
				Username:    username,
			})
			if err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.WarOutcomeDraw:
			msg := fmt.Sprintf("{A war between %s and %s resulted in a draw", winner, loser)
			err := pubsub.PublishGob(ch, routingKeyWarOutcome, routing.GameLog{
				CurrentTime: time.Now(),
				Message:     msg,
				Username:    username,
			})
			if err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		default:
			fmt.Println("Error No Gamelogic State")
			return pubsub.NackDiscard
		}
	})

	// ch, _, err := pubsub.DeclareAndBind(conn, routing.ExchangeBattleWorldsTopic, armyMoveQueueName, routingKeyMove, pubsub.Transient)

outer:
	for {
		words := gamelogic.GetInput()
		ch, _ := conn.Channel()
		defer ch.Close()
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

			pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsTopic, routingKeyMove, move)

		case "status":
			gamestate.CommandStatus()

		case "help":
			gamelogic.PrintClientHelp()

		case "spam":
			val := words[1]

			intVal, _ := strconv.Atoi(val)

			for intVal > 0 {
				routingKeyGameLog := fmt.Sprintf("%s.%s", routing.GameLogSlug, username)
				maliciousLog := gamelogic.GetMaliciousLog()
				pubsub.PublishJSON(ch, routing.ExchangeBattleWorldsTopic, routingKeyGameLog, routing.GameLog{
					CurrentTime: time.Now(),
					Username:    username,
					Message:     maliciousLog,
				})
				intVal--
			}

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

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	return func(ps routing.PlayingState) pubsub.AckType {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
		return pubsub.Ack
	}
}
