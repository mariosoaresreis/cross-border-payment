// Package corridor models payment corridors and the graph used to find routes.
//
// A corridor is a directed edge in the payment network:
//   Node = (country, currency, rail)
//   Edge = a supported transfer between two nodes, with cost/speed/reliability
//
// Multi-hop routing works by finding shortest paths in this graph, where
// "shortest" is defined by a weighted score across cost, speed, and reliability.
package corridor

import (
	"fmt"
	"math"
	"time"
)

// --- Corridor model -----------------------------------------------------------

type ID string

type Rail string

const (
	RailSWIFT      Rail = "SWIFT"
	RailACH        Rail = "ACH"
	RailSEPA       Rail = "SEPA"
	RailMPesa      Rail = "M_PESA"
	RailGCash      Rail = "GCASH"
	RailAlipay     Rail = "ALIPAY"
	RailUSDC       Rail = "USDC"
	RailCashPickup Rail = "CASH_PICKUP"
)

// Corridor is an edge in the routing graph.
type Corridor struct {
	ID              ID
	FromCountry     string
	ToCountry       string
	FromCurrency    string
	ToCurrency      string
	Rail            Rail
	// Scoring inputs — refreshed from live metrics every minute.
	FeeFlat         float64   // fixed fee in USD
	FeeBps          int       // variable fee in basis points (1 bps = 0.01%)
	MedianTTFSec    int       // median time-to-fund in seconds
	SuccessRate7d   float64   // 0.0–1.0, rolling 7-day
	PrefundBalance  float64   // USD equivalent of available liquidity
	UpdatedAt       time.Time
}

// Score computes a single sortable float — lower is better.
//
// Weights are configurable per customer tier in production.
// These defaults optimise for a balanced consumer send:
//
//	Cost     40%  — most senders care about FX/fees
//	Speed    35%  — next-day vs real-time matters in EM corridors
//	Reliability 25% — silent failures are the worst UX
func (c *Corridor) Score(amount float64) float64 {
	const (
		wCost        = 0.40
		wSpeed       = 0.35
		wReliability = 0.25
		maxTTFSec    = 86400.0 // normalise against 24h
		maxCostUSD   = 20.0    // normalise cost against $20 cap
	)

	totalFee := c.FeeFlat + amount*float64(c.FeeBps)/10000.0
	normCost := math.Min(totalFee/maxCostUSD, 1.0)
	normSpeed := math.Min(float64(c.MedianTTFSec)/maxTTFSec, 1.0)
	normReliability := 1.0 - c.SuccessRate7d // lower success → higher score (worse)

	return wCost*normCost + wSpeed*normSpeed + wReliability*normReliability
}

// IsViable returns false if the corridor should never be offered to this payment.
// Hard gates — separate from soft scoring.
func (c *Corridor) IsViable(amountUSD float64) bool {
	// Never route to an underfunded corridor.
	if c.PrefundBalance < amountUSD*1.1 {
		return false
	}
	// Never route to a corridor with persistent failures.
	if c.SuccessRate7d < 0.80 {
		return false
	}
	return true
}

// --- Multi-hop graph ----------------------------------------------------------

// Node is a vertex in the routing graph: a (country, currency) pair.
type Node struct {
	Country  string
	Currency string
}

func (n Node) String() string { return n.Country + ":" + n.Currency }

// Hop is one segment in a multi-hop route.
type Hop struct {
	Corridor *Corridor
	From     Node
	To       Node
}

// Route is an ordered sequence of hops connecting sender to receiver.
// A direct route has one hop; multi-hop routes have 2–3.
type Route struct {
	Hops       []Hop
	TotalScore float64
}

func (r *Route) String() string {
	if len(r.Hops) == 0 {
		return "<empty route>"
	}
	s := r.Hops[0].From.String()
	for _, h := range r.Hops {
		s += " → " + h.To.String() + " [" + string(h.Corridor.Rail) + "]"
	}
	return s
}

// --- Graph & Dijkstra ---------------------------------------------------------

// Graph holds all active corridors indexed for fast lookup.
// In production this is rebuilt from the DB every 60s and swapped atomically.
type Graph struct {
	edges map[Node][]edge // adjacency list
}

type edge struct {
	hop    Hop
	weight float64
}

// Build constructs the graph from a flat corridor slice.
func Build(corridors []*Corridor, amountUSD float64) *Graph {
	g := &Graph{edges: make(map[Node][]edge)}
	for _, c := range corridors {
		if !c.IsViable(amountUSD) {
			continue
		}
		from := Node{Country: c.FromCountry, Currency: c.FromCurrency}
		to := Node{Country: c.ToCountry, Currency: c.ToCurrency}
		g.edges[from] = append(g.edges[from], edge{
			hop:    Hop{Corridor: c, From: from, To: to},
			weight: c.Score(amountUSD),
		})
	}
	return g
}

// FindRoutes returns up to maxResults routes from src to dst, sorted by score.
// Uses Dijkstra with a depth cap of 3 hops to avoid multi-hop explosion.
func (g *Graph) FindRoutes(src, dst Node, maxResults, maxHops int) ([]Route, error) {
	type state struct {
		node  Node
		hops  []Hop
		score float64
	}

	// Min-heap via simple priority queue (good enough at graph sizes ≤10k nodes).
	queue := []state{{node: src}}
	var results []Route

	for len(queue) > 0 && len(results) < maxResults*3 {
		// Pop lowest score.
		best := 0
		for i, s := range queue {
			if s.score < queue[best].score {
				best = i
			}
		}
		cur := queue[best]
		queue = append(queue[:best], queue[best+1:]...)

		if cur.node == dst {
			results = append(results, Route{Hops: cur.hops, TotalScore: cur.score})
			continue
		}
		if len(cur.hops) >= maxHops {
			continue
		}

		for _, e := range g.edges[cur.node] {
			// Don't revisit nodes (cycle guard).
			visited := false
			for _, h := range cur.hops {
				if h.From == e.hop.To || h.To == e.hop.To {
					visited = true
					break
				}
			}
			if visited {
				continue
			}
			newHops := make([]Hop, len(cur.hops)+1)
			copy(newHops, cur.hops)
			newHops[len(cur.hops)] = e.hop
			queue = append(queue, state{
				node:  e.hop.To,
				hops:  newHops,
				score: cur.score + e.weight,
			})
		}
	}

	if len(results) == 0 {
		return nil, fmt.Errorf("corridor: no viable route from %s to %s", src, dst)
	}

	// Sort by total score ascending.
	for i := 1; i < len(results); i++ {
		for j := i; j > 0 && results[j].TotalScore < results[j-1].TotalScore; j-- {
			results[j], results[j-1] = results[j-1], results[j]
		}
	}
	if len(results) > maxResults {
		results = results[:maxResults]
	}
	return results, nil
}
