package kv

import (
	"slices"
	"sync"
)

// MessageKind classifies a message delivered between nodes, or a read issued
// to a node. Hooks use it to select the interleaving they want to inject.
type MessageKind int

const (
	// MsgRead is a read request from a client.
	MsgRead MessageKind = iota + 1
	// MsgWrite is a normal version write from a coordinator to a replica.
	MsgWrite
	// MsgHint is a hinted write to a spare node, or the delivery of such a
	// hint during Handoff.
	MsgHint
	// MsgRepair is a read-repair write after Get merged its replies.
	MsgRepair
)

func (k MessageKind) String() string {
	switch k {
	case MsgRead:
		return "read"
	case MsgWrite:
		return "write"
	case MsgHint:
		return "hint"
	case MsgRepair:
		return "repair"
	default:
		return "unknown"
	}
}

// Message describes one delivery. Key is the raw key so hooks can select on
// it; it is never written to diagnostic logs or error text.
type Message struct {
	Kind    MessageKind
	From    string
	To      string
	Key     string
	Version *Version
}

// Network is the injectable network view used by the cluster. It controls
// which nodes are up, which directed links are usable, and runs hooks around
// every delivery. Deliveries themselves are applied by the cluster, so a
// Network implementation never has to know about replica state.
//
// BeforeDeliver is called just before the message is applied and may block to
// hold that delivery; AfterDeliver is called once it has been applied. Both
// may be called concurrently from different goroutines.
type Network interface {
	// Online reports whether node is up.
	Online(node string) bool
	// Connected reports whether from can currently send to to.
	Connected(from, to string) bool
	// BeforeDeliver runs before msg is applied to its destination.
	BeforeDeliver(msg *Message)
	// AfterDeliver runs after msg has been applied to its destination.
	AfterDeliver(msg *Message)
}

// SimNetwork is the default in-process Network. It starts with every node
// online and every link up.
type SimNetwork struct {
	mu     sync.RWMutex
	nodes  map[string]bool
	links  map[linkKey]bool
	before []func(*Message)
	after  []func(*Message)
}

type linkKey struct{ from, to string }

// NewSimNetwork returns a network where all of nodes are online and fully
// connected.
func NewSimNetwork(nodes ...string) *SimNetwork {
	n := &SimNetwork{
		nodes: make(map[string]bool, len(nodes)),
		links: make(map[linkKey]bool),
	}
	for _, node := range nodes {
		n.nodes[node] = true
	}
	return n
}

// SetOnline brings node up or takes it down.
func (n *SimNetwork) SetOnline(node string, online bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[node] = online
}

// SetLink enables or cuts the link between a and b in both directions.
func (n *SimNetwork) SetLink(a, b string, up bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.links[linkKey{a, b}] = up
	n.links[linkKey{b, a}] = up
}

// SetDirectedLink enables or cuts a single direction of a link.
func (n *SimNetwork) SetDirectedLink(from, to string, up bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.links[linkKey{from, to}] = up
}

// AddBeforeHook registers a hook run before each delivery.
func (n *SimNetwork) AddBeforeHook(fn func(*Message)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.before = append(n.before, fn)
}

// AddAfterHook registers a hook run after each delivery.
func (n *SimNetwork) AddAfterHook(fn func(*Message)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.after = append(n.after, fn)
}

// ClearHooks removes every registered hook.
func (n *SimNetwork) ClearHooks() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.before = nil
	n.after = nil
}

// Online implements Network.
func (n *SimNetwork) Online(node string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	up, known := n.nodes[node]
	return known && up
}

// Connected implements Network.
func (n *SimNetwork) Connected(from, to string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	up, known := n.links[linkKey{from, to}]
	if !known {
		return true
	}
	return up
}

// BeforeDeliver implements Network.
func (n *SimNetwork) BeforeDeliver(msg *Message) {
	n.mu.RLock()
	hooks := slices.Clone(n.before)
	n.mu.RUnlock()
	for _, hook := range hooks {
		hook(msg)
	}
}

// AfterDeliver implements Network.
func (n *SimNetwork) AfterDeliver(msg *Message) {
	n.mu.RLock()
	hooks := slices.Clone(n.after)
	n.mu.RUnlock()
	for _, hook := range hooks {
		hook(msg)
	}
}
