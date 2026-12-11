package messaging

import (
	"fmt"
	"sync"
	"time"
)

// Subscription represents a topic subscription for a service instance.
type Subscription struct {
	ServiceID  string
	InstanceID string
	Topic      string
	CreatedAt  time.Time
	Generation uint64 // Generation at subscription time for isolation
}

// SubscriptionManager manages topic subscriptions across service instances.
type SubscriptionManager struct {
	mu             sync.RWMutex
	subscribers    map[string]map[instanceKey]uint64 // topic -> instance key -> generation
	instanceTopics map[instanceKey]map[string]bool   // instance key -> set of topics
}

// instanceKey uniquely identifies a service instance.
type instanceKey string

func makeInstanceKey(serviceID, instanceID string) instanceKey {
	return instanceKey(serviceID + ":" + instanceID)
}

// NewSubscriptionManager creates a new SubscriptionManager.
func NewSubscriptionManager() *SubscriptionManager {
	return &SubscriptionManager{
		subscribers:    make(map[string]map[instanceKey]uint64),
		instanceTopics: make(map[instanceKey]map[string]bool),
	}
}

// Subscribe registers an instance subscription to a topic.
// Idempotent: subscribing twice has no effect.
// If generation is provided, it's used for isolation; otherwise current generation is captured.
func (sm *SubscriptionManager) Subscribe(serviceID, instanceID, topic string, generation ...uint64) error {
	if topic == "" {
		return fmt.Errorf("topic is required")
	}

	key := makeInstanceKey(serviceID, instanceID)

	var gen uint64
	if len(generation) > 0 {
		gen = generation[0]
	} else {
		gen = 1 // Default to generation 1 if not provided
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Check if already subscribed with same generation
	if subs, ok := sm.subscribers[topic]; ok {
		if g, exists := subs[key]; exists && g == gen {
			return nil // Already subscribed with same generation (idempotent)
		}
	}

	// Add to topic's subscriber set with generation
	if sm.subscribers[topic] == nil {
		sm.subscribers[topic] = make(map[instanceKey]uint64)
	}
	sm.subscribers[topic][key] = gen

	// Add to instance's topic set
	if sm.instanceTopics[key] == nil {
		sm.instanceTopics[key] = make(map[string]bool)
	}
	sm.instanceTopics[key][topic] = true

	return nil
}

// Unsubscribe removes an instance subscription from a topic.
// Idempotent: unsubscribing twice has no effect.
func (sm *SubscriptionManager) Unsubscribe(serviceID, instanceID, topic string) error {
	key := makeInstanceKey(serviceID, instanceID)

	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Remove from instance's topic set
	if topics, ok := sm.instanceTopics[key]; ok {
		delete(topics, topic)
		if len(topics) == 0 {
			delete(sm.instanceTopics, key)
		}
	}

	// Remove from topic's subscriber set
	if subs, ok := sm.subscribers[topic]; ok {
		delete(subs, key)
		if len(subs) == 0 {
			delete(sm.subscribers, topic)
		}
	}

	return nil
}

// GetSubscribers returns all subscriptions for a topic.
func (sm *SubscriptionManager) GetSubscribers(topic string) []Subscription {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	var result []Subscription
	if subs, ok := sm.subscribers[topic]; ok {
		for key, generation := range subs {
			parts := splitInstanceKey(key)
			result = append(result, Subscription{
				ServiceID:  parts[0],
				InstanceID: parts[1],
				Topic:      topic,
				Generation: generation,
			})
		}
	}

	return result
}

// RemoveInstance removes all subscriptions for a specific instance.
// If generation is provided, only removes subscriptions created by that generation.
func (sm *SubscriptionManager) RemoveInstance(serviceID, instanceID string, generation ...uint64) {
	key := makeInstanceKey(serviceID, instanceID)

	var targetGen uint64
	if len(generation) > 0 {
		targetGen = generation[0]
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Get all topics for this instance
	topics, ok := sm.instanceTopics[key]
	if !ok {
		return
	}

	remainingTopics := make(map[string]bool)
	for topic := range topics {
		if subs, ok := sm.subscribers[topic]; ok {
			// If generation is specified, only remove if it matches
			if targetGen != 0 {
				if g, exists := subs[key]; exists && g != targetGen {
					remainingTopics[topic] = true
					continue // Skip subscriptions from different generation
				}
			}
			delete(subs, key)
			if len(subs) == 0 {
				delete(sm.subscribers, topic)
			}
		}
	}

	// Update instance's topic set to only remaining topics
	if len(remainingTopics) == 0 {
		delete(sm.instanceTopics, key)
	} else {
		sm.instanceTopics[key] = remainingTopics
	}
}

// ListSubscriptions returns all subscriptions.
func (sm *SubscriptionManager) ListSubscriptions() []Subscription {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	var result []Subscription
	for topic, subs := range sm.subscribers {
		for key, generation := range subs {
			parts := splitInstanceKey(key)
			result = append(result, Subscription{
				ServiceID:  parts[0],
				InstanceID: parts[1],
				Topic:      topic,
				Generation: generation,
			})
		}
	}

	return result
}

// ListTopics returns all topics that have subscribers.
func (sm *SubscriptionManager) ListTopics() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	topics := make([]string, 0, len(sm.subscribers))
	for topic := range sm.subscribers {
		topics = append(topics, topic)
	}

	return topics
}

// HasTopic checks if a topic has any subscribers.
func (sm *SubscriptionManager) HasTopic(topic string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	_, ok := sm.subscribers[topic]
	return ok
}

// splitInstanceKey splits an instance key back into serviceID and instanceID.
func splitInstanceKey(key instanceKey) [2]string {
	var parts [2]string
	str := string(key)
	for i, c := range str {
		if c == ':' {
			parts[0] = str[:i]
			parts[1] = str[i+1:]
			break
		}
	}
	return parts
}
