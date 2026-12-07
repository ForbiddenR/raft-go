package main

import (
	"fmt"
	"time"
)

func main() {
	n0 := NewNode(0)
	n1 := NewNode(1)
	n2 := NewNode(2)

	ns := []*Node{n0, n1, n2}

	n0.StartElection(ns)
	_, ok := n0.Propose("a")
	if !ok {
		panic("failed to propsoe value to leader")
	}
	n0.Tick(10*time.Second, ns)
	n0.Tick(10*time.Second, ns)
	fmt.Printf("n1 node log: %+v\n", n1.applied)
	fmt.Printf("n2 node log: %+v\n", n2.applied)
	n0.isolated = true
	n0.Propose("isolated")
	if n0.commitIndex != 1 {
		panic(fmt.Errorf("commitIndex is %d, want 1", n0.commitIndex))
	}

	n1.Tick(10*time.Second, ns)
	n1.Propose("b")
	n1.Tick(10*time.Second, ns)
	fmt.Printf("n1 node log: %+v\n", n1.applied)
	fmt.Printf("n2 node log: %+v\n", n2.applied)

	n0.isolated =false
	n1.Tick(10*time.Second, ns)
	fmt.Printf("n0 status: %d\n", n0.role)
	fmt.Printf("n0 node log: %+v\n", n0.applied)
	fmt.Printf("n1 status: %d\n", n1.role)
	fmt.Printf("n1 node log: %+v\n", n1.applied)
	fmt.Printf("n2 status: %d\n", n2.role)
	fmt.Printf("n2 node log: %+v\n", n2.applied)
}
