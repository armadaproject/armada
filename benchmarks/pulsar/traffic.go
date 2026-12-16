package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

type trafficMode int

const (
	modeProduce trafficMode = iota
	modeConsume
	modeConnections
)

func newClients(cfg config) ([]pulsar.Client, error) {
	clients := make([]pulsar.Client, 0, cfg.ClientInstances)
	for i := 0; i < cfg.ClientInstances; i++ {
		options := pulsar.ClientOptions{
			URL:                        cfg.ServiceURL,
			MaxConnectionsPerBroker:    cfg.MaxConnectionsPerBroker,
			OperationTimeout:           cfg.RequestTimeout,
			ConnectionTimeout:          10 * time.Second,
			KeepAliveInterval:          30 * time.Second,
			TLSTrustCertsFilePath:      cfg.TLSCA,
			TLSAllowInsecureConnection: cfg.TLSInsecure,
			ListenerName:               cfg.ListenerName,
		}
		if cfg.TokenFile != "" {
			options.Authentication = pulsar.NewAuthenticationTokenFromFile(cfg.TokenFile)
		}
		client, err := pulsar.NewClient(options)
		if err != nil {
			closeClients(clients)
			return nil, fmt.Errorf("create pulsar client %d: %w", i, err)
		}
		clients = append(clients, client)
		if (i+1)%1000 == 0 {
			log.Printf("created %d/%d client instances", i+1, cfg.ClientInstances)
		}
	}
	return clients, nil
}

func closeClients(clients []pulsar.Client) {
	for _, client := range clients {
		if client != nil {
			client.Close()
		}
	}
}

func runTraffic(ctx context.Context, cfg config, m *benchMetrics, mode trafficMode) error {
	start, end := cfg.bounds()
	n := end - start
	if n <= 0 {
		return fmt.Errorf("empty topic range [%d,%d)", start, end)
	}
	clients, err := newClients(cfg)
	if err != nil {
		return err
	}
	defer closeClients(clients)
	m.clientInstances.Set(float64(len(clients)))

	switch mode {
	case modeProduce:
		return runProduce(ctx, cfg, m, clients, start, n)
	case modeConsume:
		return runConsume(ctx, cfg, m, clients, start, n)
	case modeConnections:
		return runConnections(ctx, cfg, m, clients, start, n)
	default:
		return fmt.Errorf("unknown traffic mode %d", mode)
	}
}

func createProducers(ctx context.Context, cfg config, m *benchMetrics, clients []pulsar.Client, start, n, handles int) ([]pulsar.Producer, error) {
	if handles < 1 {
		handles = 1
	}
	producers := make([]pulsar.Producer, handles)
	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, max(1, cfg.Concurrency))
	for h := 0; h < handles; h++ {
		h := h
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			client := clients[h%len(clients)]
			producer, err := client.CreateProducer(pulsar.ProducerOptions{
				Topic:       topicName(cfg, start+h%n),
				SendTimeout: cfg.RequestTimeout,
			})
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("create producer %d: %w", h, err)
				}
				mu.Unlock()
				return
			}
			producers[h] = producer
			m.activeHandles.Inc()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		closeProducers(producers)
		return nil, firstErr
	}
	return producers, nil
}

func closeProducers(producers []pulsar.Producer) {
	for _, producer := range producers {
		if producer != nil {
			producer.Close()
		}
	}
}

func runProduce(ctx context.Context, cfg config, m *benchMetrics, clients []pulsar.Client, start, n int) error {
	producers, err := createProducers(ctx, cfg, m, clients, start, n, cfg.Handles)
	if err != nil {
		return err
	}
	defer closeProducers(producers)

	lim := newLimiter(cfg.Rate, cfg.Concurrency)
	payload := make([]byte, cfg.MessageSize)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}

	var wg sync.WaitGroup
	for _, producer := range producers {
		producer := producer
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if lim != nil {
					if err := lim.Wait(ctx); err != nil {
						return
					}
				}
				if ctx.Err() != nil {
					return
				}
				m.inFlight.Inc()
				begin := time.Now()
				_, err := producer.Send(ctx, &pulsar.ProducerMessage{Payload: payload})
				m.inFlight.Dec()
				m.produceLatency.Observe(time.Since(begin).Seconds())
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					m.produceErrors.Inc()
					log.Printf("produce: %v", err)
					continue
				}
				m.messagesProduced.Inc()
			}
		}()
	}
	wg.Wait()
	return nil
}

func createConsumers(ctx context.Context, cfg config, m *benchMetrics, clients []pulsar.Client, start, n, handles int) ([]pulsar.Consumer, error) {
	if handles < 1 {
		handles = 1
	}
	consumers := make([]pulsar.Consumer, handles)
	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, max(1, cfg.Concurrency))
	for h := 0; h < handles; h++ {
		h := h
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			client := clients[h%len(clients)]
			consumer, err := client.Subscribe(pulsar.ConsumerOptions{
				Topic:                       topicName(cfg, start+h%n),
				SubscriptionName:            cfg.Subscription,
				Type:                        pulsar.Shared,
				SubscriptionInitialPosition: initialPosition(cfg.InitialPosition),
				ReceiverQueueSize:           1000,
			})
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("create consumer %d: %w", h, err)
				}
				mu.Unlock()
				return
			}
			consumers[h] = consumer
			m.activeHandles.Inc()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		closeConsumers(consumers)
		return nil, firstErr
	}
	return consumers, nil
}

func closeConsumers(consumers []pulsar.Consumer) {
	for _, consumer := range consumers {
		if consumer != nil {
			consumer.Close()
		}
	}
}

func runConsume(ctx context.Context, cfg config, m *benchMetrics, clients []pulsar.Client, start, n int) error {
	consumers, err := createConsumers(ctx, cfg, m, clients, start, n, cfg.Handles)
	if err != nil {
		return err
	}
	defer closeConsumers(consumers)

	var wg sync.WaitGroup
	for _, consumer := range consumers {
		consumer := consumer
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				msg, err := consumer.Receive(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					log.Printf("consume: %v", err)
					select {
					case <-time.After(100 * time.Millisecond):
					case <-ctx.Done():
						return
					}
					continue
				}
				m.consumeLatency.Observe(time.Since(msg.PublishTime()).Seconds())
				m.messagesConsumed.Inc()
				if err := consumer.Ack(msg); err != nil {
					m.ackErrors.Inc()
				}
			}
		}()
	}
	wg.Wait()
	return nil
}

func runConnections(ctx context.Context, cfg config, m *benchMetrics, clients []pulsar.Client, start, n int) error {
	handles := cfg.Handles
	if handles < len(clients) {
		handles = len(clients)
	}
	producers, err := createProducers(ctx, cfg, m, clients, start, n, handles)
	if err != nil {
		return err
	}
	defer closeProducers(producers)
	log.Printf("holding %d producers across %d client instances (keepalive=%s)", len(producers), len(clients), cfg.ConnectionInterval)

	var wg sync.WaitGroup
	if cfg.ConnectionInterval > 0 {
		for _, producer := range producers {
			producer := producer
			wg.Add(1)
			go func() {
				defer wg.Done()
				ticker := time.NewTicker(cfg.ConnectionInterval)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if _, err := producer.Send(ctx, &pulsar.ProducerMessage{Payload: []byte("keepalive")}); err != nil && ctx.Err() == nil {
							m.produceErrors.Inc()
						}
					}
				}
			}()
		}
	}
	<-ctx.Done()
	wg.Wait()
	return nil
}

func runSubscribe(ctx context.Context, cfg config, m *benchMetrics) error {
	start, end := cfg.bounds()
	n := end - start
	if n <= 0 {
		return fmt.Errorf("empty topic range [%d,%d)", start, end)
	}
	clients, err := newClients(cfg)
	if err != nil {
		return err
	}
	defer closeClients(clients)
	m.clientInstances.Set(float64(len(clients)))

	lim := newLimiter(cfg.Rate, cfg.Concurrency)
	log.Printf("creating %d subscriptions in [%d,%d)", n, start, end)
	parallelRange(ctx, 0, n, cfg.Concurrency, lim, func(ctx context.Context, offset int) {
		idx := start + offset
		client := clients[offset%len(clients)]
		begin := time.Now()
		consumer, err := client.Subscribe(pulsar.ConsumerOptions{
			Topic:                       topicName(cfg, idx),
			SubscriptionName:            cfg.Subscription,
			Type:                        pulsar.Exclusive,
			SubscriptionInitialPosition: pulsar.SubscriptionPositionLatest,
		})
		m.subscribeLatency.Observe(time.Since(begin).Seconds())
		if err != nil {
			m.subscriptionErrors.Inc()
			log.Printf("subscribe %s: %v", topicShortName(cfg, idx), err)
			return
		}
		consumer.Close()
		m.subscriptionsCreated.Inc()
	})
	return ctx.Err()
}

func runChurn(ctx context.Context, cfg config, m *benchMetrics) error {
	start, end := cfg.bounds()
	n := end - start
	if n <= 0 {
		return fmt.Errorf("empty topic range [%d,%d)", start, end)
	}
	clients, err := newClients(cfg)
	if err != nil {
		return err
	}
	defer closeClients(clients)
	m.clientInstances.Set(float64(len(clients)))

	lim := newLimiter(cfg.Rate, cfg.Concurrency)
	workers := cfg.Concurrency
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(w)))
			for {
				if lim != nil {
					if err := lim.Wait(ctx); err != nil {
						return
					}
				}
				if ctx.Err() != nil {
					return
				}
				churnOne(ctx, cfg, m, clients[rng.Intn(len(clients))], start+rng.Intn(n))
			}
		}()
	}
	wg.Wait()
	return nil
}

// churnOne opens a producer on a topic, sends one message and closes it again.
// This exercises topic lookup, load and unload on a cold topic.
func churnOne(ctx context.Context, cfg config, m *benchMetrics, client pulsar.Client, idx int) {
	begin := time.Now()
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic:       topicName(cfg, idx),
		SendTimeout: cfg.RequestTimeout,
	})
	if err != nil {
		m.churnErrors.Inc()
		log.Printf("churn producer %s: %v", topicShortName(cfg, idx), err)
		return
	}
	defer producer.Close()
	if _, err := producer.Send(ctx, &pulsar.ProducerMessage{Payload: []byte("churn")}); err != nil {
		if ctx.Err() == nil {
			m.churnErrors.Inc()
			log.Printf("churn send %s: %v", topicShortName(cfg, idx), err)
		}
		return
	}
	m.churnLatency.Observe(time.Since(begin).Seconds())
	m.churnTotal.Inc()
}

func initialPosition(value string) pulsar.SubscriptionInitialPosition {
	if strings.EqualFold(value, "earliest") {
		return pulsar.SubscriptionPositionEarliest
	}
	return pulsar.SubscriptionPositionLatest
}
