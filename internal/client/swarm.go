package client

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"leasecanvas/internal/wire"
)

type SwarmClient struct {
	Name         string          `json:"name"`
	ClientID     string          `json:"client_id"`
	BindingID    string          `json:"binding_id"`
	Family       wire.Family     `json:"family"`
	Requested    string          `json:"requested,omitempty"`
	LeaseSeconds uint32          `json:"lease_seconds,omitempty"`
	Relay        []wire.RelayHop `json:"relay,omitempty"`
	Hold         time.Duration   `json:"-"`
	Renew        bool            `json:"renew"`
	Release      bool            `json:"release"`
}
type SwarmPlan struct {
	Address     string        `json:"address"`
	Timeout     time.Duration `json:"-"`
	Concurrency int           `json:"concurrency"`
	Clients     []SwarmClient `json:"clients"`
}
type SwarmResult struct {
	Name       string    `json:"name"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Offered    string    `json:"offered,omitempty"`
	Bound      string    `json:"bound,omitempty"`
	Renewed    bool      `json:"renewed"`
	Released   bool      `json:"released"`
	PoolID     string    `json:"pool_id,omitempty"`
	Error      string    `json:"error,omitempty"`
}
type SwarmReport struct {
	StartedAt          time.Time           `json:"started_at"`
	FinishedAt         time.Time           `json:"finished_at"`
	Results            []SwarmResult       `json:"results"`
	Successful         int                 `json:"successful"`
	Failed             int                 `json:"failed"`
	DuplicateResources map[string][]string `json:"duplicate_resources,omitempty"`
}

func RunSwarm(ctx context.Context, plan SwarmPlan) (SwarmReport, error) {
	if plan.Address == "" {
		return SwarmReport{}, fmt.Errorf("client: swarm address is required")
	}
	if plan.Timeout <= 0 {
		plan.Timeout = 2 * time.Second
	}
	if plan.Concurrency <= 0 {
		plan.Concurrency = 1
	}
	if plan.Concurrency > 256 {
		return SwarmReport{}, fmt.Errorf("client: concurrency exceeds 256")
	}
	report := SwarmReport{StartedAt: time.Now().UTC(), DuplicateResources: map[string][]string{}}
	jobs := make(chan SwarmClient)
	results := make(chan SwarmResult, len(plan.Clients))
	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()
		for spec := range jobs {
			select {
			case <-ctx.Done():
				results <- SwarmResult{Name: spec.Name, Error: ctx.Err().Error()}
				continue
			default:
			}
			results <- runSwarmClient(ctx, plan.Address, plan.Timeout, spec)
		}
	}
	for i := 0; i < plan.Concurrency; i++ {
		wg.Add(1)
		go worker()
	}
	go func() {
		defer close(jobs)
		for _, spec := range plan.Clients {
			select {
			case jobs <- spec:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { wg.Wait(); close(results) }()
	for result := range results {
		report.Results = append(report.Results, result)
		if result.Error == "" {
			report.Successful++
		} else {
			report.Failed++
		}
	}
	report.FinishedAt = time.Now().UTC()
	sort.Slice(report.Results, func(i, j int) bool { return report.Results[i].Name < report.Results[j].Name })
	owners := map[string][]string{}
	for _, result := range report.Results {
		if result.Bound != "" && !result.Released {
			owners[result.Bound] = append(owners[result.Bound], result.Name)
		}
	}
	for resource, names := range owners {
		if len(names) > 1 {
			sort.Strings(names)
			report.DuplicateResources[resource] = names
		}
	}
	if len(report.DuplicateResources) == 0 {
		report.DuplicateResources = nil
	}
	if ctx.Err() != nil {
		return report, ctx.Err()
	}
	return report, nil
}

func runSwarmClient(ctx context.Context, address string, timeout time.Duration, spec SwarmClient) SwarmResult {
	result := SwarmResult{Name: spec.Name, StartedAt: time.Now().UTC()}
	defer func() { result.FinishedAt = time.Now().UTC() }()
	transport, err := DialUDP(address, timeout)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	defer transport.Close()
	session := NewSession(transport, spec.Family, spec.ClientID, spec.BindingID)
	session.Relay = append([]wire.RelayHop(nil), spec.Relay...)
	offer, err := session.Discover(spec.Requested, spec.LeaseSeconds)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	result.Offered = offer.Assigned
	ack, err := session.Request(spec.LeaseSeconds)
	if err != nil {
		result.Error = err.Error()
		return result
	}
	result.Bound = ack.Assigned
	result.PoolID = ack.PoolID
	if spec.Hold > 0 {
		timer := time.NewTimer(spec.Hold)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			result.Error = ctx.Err().Error()
			return result
		}
	}
	if spec.Renew {
		if _, err := session.Renew(spec.LeaseSeconds); err != nil {
			result.Error = err.Error()
			return result
		}
		result.Renewed = true
	}
	if spec.Release {
		if err := session.Release(); err != nil {
			result.Error = err.Error()
			return result
		}
		result.Released = true
	}
	result.FinishedAt = time.Now().UTC()
	return result
}
