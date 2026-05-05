#!/bin/bash

start_or_run () {
    docker inspect battleofworlds_rabbitmq > /dev/null 2>&1

    if [ $? -eq 0 ]; then
        echo "Starting BattleOfWorlds RabbitMQ container..."
        docker start battleofworlds_rabbitmq
    else
        echo "BattleOfWorlds RabbitMQ container not found, creating a new one..."
        docker run -d --name battleofworlds_rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3.13-management
    fi
}

case "$1" in
    start)
        start_or_run
        ;;
    stop)
        echo "Stopping BattleOfWorlds RabbitMQ container..."
        docker stop battleofworlds_rabbitmq
        ;;
    logs)
        echo "Fetching logs for BattleOfWorlds RabbitMQ container..."
        docker logs -f battleofworlds_rabbitmq
        ;;
    *)
        echo "Usage: $0 {start|stop|logs}"
        exit 1
esac
