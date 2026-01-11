package main

import (
	"fmt"
	"time"

	"github.com/volkovra/eventbus"
)

func main() {
	// multi thread dispatcher
	var onUserCreated = eventbus.NewDispatcher[*UserCreatedEvent]("on_user_created")

	// listener 1
	go func() {
		ch, err := onUserCreated.On("listener_1", 10, eventbus.Error)
		if err != nil {
			fmt.Println(err)
			return
		}

		for {
			event := <-ch
			fmt.Printf("listener 1: user created: user_id=%d, user_name=%q\n", event.UserID, event.UserName)
		}
	}()

	// once listener 2
	go func() {
		ch, err := onUserCreated.Once("once_listener_2", 10, eventbus.Error)
		if err != nil {
			fmt.Println(err)
			return
		}

		for {
			event, ok := <-ch
			if !ok {
				fmt.Println("once listener 2 removed")
				return
			}

			fmt.Printf("once listener 2: user created: user_id=%d, user_name=%q\n", event.UserID, event.UserName)
		}
	}()

	time.Sleep(time.Second)

	// dispatch event 1

	if err := onUserCreated.Emit(&UserCreatedEvent{
		UserID:   1,
		UserName: "John Doe",
	}); err != nil {
		fmt.Println(err)
	}

	time.Sleep(time.Second)

	// dispatch event 2
	if err := onUserCreated.Emit(&UserCreatedEvent{
		UserID:   2,
		UserName: "Mohan Smith",
	}); err != nil {
		fmt.Println(err)
	}

	time.Sleep(time.Second)
}

type UserCreatedEvent struct {
	UserID   int
	UserName string
}
