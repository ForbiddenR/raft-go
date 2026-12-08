package main

import (
	"fmt"
)

func main() {
	n0 := NewNode(0)
	n1 := NewNode(1)
	n2 := NewNode(2)
	nodes := []*Node{n0, n1, n2}
	r0 := NewKVReplica(n0)
	r1 := NewKVReplica(n1)
	r2 := NewKVReplica(n2)

	replicas := []*KVReplica{r0, r1, r2}

	n0.StartElection(nodes)
	id := KVRequestID{ClientID: 1, Sequence: 0}
	result, err := CallKV(replicas, KVCommand{Kind: "put", Key: "color", Value: "blue", ID: id}, 2)
	if err != nil {
		panic("failed to propsoe value to leader")
	}
	id.Sequence++
	result, err = CallKV(replicas, KVCommand{Kind: "get", Key: "color", ID: id}, 12)
	if err != nil {
		panic(fmt.Errorf("failed to commit request: found: %t, %s", result.Found, err))
	}
	if !result.Found {
		panic("color key was not found")
	}
	fmt.Printf("result: %+v\n", result)
	n0.isolated = true
	id.Sequence++
	result, err = CallKV(replicas, KVCommand{Kind: "put", Key: "color", Value: "green", ID: id}, 12)
	if err != nil {
		panic(err)
	}
	id.Sequence++
	result, err = CallKV(replicas, KVCommand{Kind: "get", Key: "color", ID: id}, 12)
	if err != nil {
		panic(fmt.Errorf("failed to commit request: found: %t, %s", result.Found, err))
	}
	if !result.Found {
		panic("color key was not found")
	}
	fmt.Printf("result: %+v\n", result)
}
