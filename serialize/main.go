package main

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"time"
)

type GameLog struct {
	CurrentTime time.Time
	Message     string
	Username    string
}

func main() {
	gl := GameLog{
		CurrentTime: time.Now(),
		Message:     "hi from game log",
		Username:    "gl",
	}
	encodedVal, _ := encode(gl)

	fmt.Println(encodedVal)

	val, _ := decode(encodedVal)

	fmt.Println("Decoded value ", val)
}

func encode(gl GameLog) ([]byte, error) {
	var buf bytes.Buffer
	encoder := gob.NewEncoder(&buf)

	encoder.Encode(&gl)
	return buf.Bytes(), nil
}

func decode(data []byte) (GameLog, error) {
	var gl GameLog
	decoder := gob.NewDecoder(bytes.NewBuffer(data))

	err := decoder.Decode(&gl)

	if err != nil {
		return gl, err
	}

	return gl, nil

}
