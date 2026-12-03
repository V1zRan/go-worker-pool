package main

import (
	"cmp"
	"fmt"
	"slices"
	"sync"
)

type Order struct {
	ID       int
	Price    int
	Quantity int
}

type Result struct {
	OrderID int
	Total   int
}

func processOrder(order Order) Result {
	return Result{
		OrderID: order.ID,
		Total:   order.Price * order.Quantity,
	}

}

func worker(
	jobs <-chan Order,
	results chan<- Result,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for job := range jobs {
		results <- processOrder(job)
	}
}

func runWorkerPool(orders []Order, workerCount int) []Result {
	if workerCount <= 0 {
		return nil
	}
	jobs := make(chan Order)
	results := make(chan Result)

	var wg sync.WaitGroup

	wg.Add(workerCount)

	for i := 1; i <= workerCount; i++ {
		go worker(jobs, results, &wg)
	}

	go func() {
		defer close(jobs)

		for _, order := range orders {
			jobs <- order
		}
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	collectedResults := make([]Result, 0, len(orders))
	for result := range results {
		collectedResults = append(collectedResults, result)
	}
	return collectedResults
}

func main() {
	orders := []Order{
		{ID: 1, Price: 3500, Quantity: 2},
		{ID: 2, Price: 4000, Quantity: 2},
		{ID: 3, Price: 2000, Quantity: 1},
		{ID: 4, Price: 6000, Quantity: 3},
		{ID: 5, Price: 5555, Quantity: 4},
		{ID: 6, Price: 6355, Quantity: 5},
		{ID: 7, Price: 7000, Quantity: 6},
		{ID: 8, Price: 1250, Quantity: 1},
		{ID: 9, Price: 2900, Quantity: 2},
		{ID: 10, Price: 1111, Quantity: 1},
	}

	results := runWorkerPool(orders, 3)

	slices.SortFunc(results, func(a, b Result) int {
		return cmp.Compare(a.OrderID, b.OrderID)
	})

	for _, res := range results {
		fmt.Printf("Заказ %d, итоговая стоимость %d\n", res.OrderID, res.Total)
	}

	fmt.Println("Все заказы обработаны")
}
