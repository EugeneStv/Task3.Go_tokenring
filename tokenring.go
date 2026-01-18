package main

import (
	"crypto/sha3"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"
)

type Token struct {
	Data          string
	ReceiverHash  string
	TTL           int
	OriginalTTL   int
	SenderID      int
	ReceiverID    int
	MessageNumber int
}

type Node struct {
	ID             int
	HashID         string
	Input          chan Token
	Output         chan Token
	TotalNodes     int
	MessageCounter *int
	CounterMutex   *sync.Mutex
	WG             *sync.WaitGroup
	StopChan       chan struct{}
}

var messageGlobalCounter = 0
var counterMutex sync.Mutex

func computeHash(id int) string {
	hash := sha3.Sum256([]byte(strconv.Itoa(id)))
	return hex.EncodeToString(hash[:])
}

func NewNode(id int, totalNodes int, wg *sync.WaitGroup) *Node {
	return &Node{
		ID:             id,
		HashID:         computeHash(id),
		Input:          make(chan Token, 1),
		TotalNodes:     totalNodes,
		MessageCounter: &messageGlobalCounter,
		CounterMutex:   &counterMutex,
		WG:             wg,
		StopChan:       make(chan struct{}),
	}
}

func (n *Node) Run() {
	defer n.WG.Done()

	for {
		select {
		case token, ok := <-n.Input:
			if !ok {
				return
			}

			if token.TTL <= 0 {
				fmt.Printf("Узел %d: Сообщение #%d от узла %d истекло\n",
					n.ID, token.MessageNumber, token.SenderID)
				continue
			}

			if token.ReceiverHash == n.HashID {
				fmt.Printf("Узел %d: Получено сообщение #%d от узла %d: %s (TTL: %d/%d)\n",
					n.ID, token.MessageNumber, token.SenderID, token.Data, token.TTL, token.OriginalTTL)

				time.Sleep(time.Millisecond * 100)
				n.sendNewMessage()
			} else {
				token.TTL--
				fmt.Printf("Узел %d: Пересылка сообщения #%d (от %d к %d): TTL %d->%d\n",
					n.ID, token.MessageNumber, token.SenderID, token.ReceiverID, token.TTL+1, token.TTL)

				select {
				case n.Output <- token:
				case <-n.StopChan:
					return
				}
			}

		case <-n.StopChan:
			return
		}
	}
}

func (n *Node) sendNewMessage() {
	select {
	case <-n.StopChan:
		return
	default:
	}

	receiverID := rand.Intn(n.TotalNodes)
	for receiverID == n.ID {
		receiverID = rand.Intn(n.TotalNodes)
	}

	receiverHash := computeHash(receiverID)

	data := fmt.Sprintf("Сообщение от узла %d", n.ID)

	n.CounterMutex.Lock()
	*n.MessageCounter++
	msgNum := *n.MessageCounter
	n.CounterMutex.Unlock()

	ttl := n.TotalNodes

	token := Token{
		Data:          data,
		ReceiverHash:  receiverHash,
		TTL:           ttl,
		OriginalTTL:   ttl,
		SenderID:      n.ID,
		ReceiverID:    receiverID,
		MessageNumber: msgNum,
	}

	fmt.Printf("Узел %d: Отправка сообщения #%d узлу %d: %s (TTL: %d)\n",
		n.ID, msgNum, receiverID, data, ttl)

	select {
	case n.Output <- token:
	case <-n.StopChan:
	}
}

func (n *Node) Stop() {
	close(n.StopChan)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Использование: go run main.go <количество_узлов>")
		fmt.Println("Пример: go run main.go 5")
		os.Exit(1)
	}

	numNodes, err := strconv.Atoi(os.Args[1])
	if err != nil || numNodes < 2 {
		fmt.Println("Ошибка: укажите корректное количество узлов (минимум 2)")
		os.Exit(1)
	}

	fmt.Printf("Запуск TokenRing с %d узлами\n", numNodes)
	fmt.Println()

	rand.Seed(time.Now().UnixNano())

	nodes := make([]*Node, numNodes)
	var wg sync.WaitGroup

	for i := 0; i < numNodes; i++ {
		wg.Add(1)
		nodes[i] = NewNode(i, numNodes, &wg)
	}

	for i := 0; i < numNodes; i++ {
		nextNode := (i + 1) % numNodes
		nodes[i].Output = nodes[nextNode].Input
	}

	fmt.Println("Топология сети:")
	for i := 0; i < numNodes; i++ {
		nextNode := (i + 1) % numNodes
		fmt.Printf("  Узел %d -> Узел %d\n", i, nextNode)
	}
	fmt.Println()

	for i := 0; i < numNodes; i++ {
		go nodes[i].Run()
	}

	time.Sleep(time.Millisecond * 100)

	fmt.Println("Отправка первого сообщения узлу 1")
	fmt.Println()

	counterMutex.Lock()
	messageGlobalCounter++
	msgNum := messageGlobalCounter
	counterMutex.Unlock()

	initialToken := Token{
		Data:          "Начальное сообщение от главного потока",
		ReceiverHash:  computeHash(1),
		TTL:           numNodes * 2,
		OriginalTTL:   numNodes * 2,
		SenderID:      -1,
		ReceiverID:    1,
		MessageNumber: msgNum,
	}

	select {
	case nodes[0].Input <- initialToken:
	case <-time.After(time.Second):
		fmt.Println("Не удалось отправить начальное сообщение")
	}

	timeout := time.After(time.Second * 10)

	fmt.Println("Эмуляция запущена на 10 секунд")
	fmt.Println()

	<-timeout
	fmt.Println("Остановка эмуляции")

	for i := 0; i < numNodes; i++ {
		nodes[i].Stop()
		close(nodes[i].Input)
	}

	wg.Wait()

	fmt.Println()
	fmt.Printf("Эмуляция завершена. Всего сообщений: %d\n", messageGlobalCounter)
}