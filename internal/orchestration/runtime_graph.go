package orchestration

import (
	"github.com/vsinghania/workflow-engine/internal/task"
	"github.com/vsinghania/workflow-engine/internal/workflowrun"
)

type runtimeGraph struct {
	nodes        map[string]Node
	successors   map[string][]string
	predecessors map[string][]string
	transitions  []TaskTransition
}

func newRuntimeGraph(nodes []Node, edges []Edge) (runtimeGraph, error) {
	graph := runtimeGraph{
		nodes: make(map[string]Node, len(nodes)), successors: make(map[string][]string),
		predecessors: make(map[string][]string),
	}
	for _, node := range nodes {
		graph.nodes[node.ID] = node
	}
	for _, edge := range edges {
		_, predecessorExists := graph.nodes[edge.PredecessorID]
		_, successorExists := graph.nodes[edge.SuccessorID]
		if !predecessorExists || !successorExists {
			return runtimeGraph{}, InvalidState("runtime edge references a missing node")
		}
		graph.successors[edge.PredecessorID] = append(graph.successors[edge.PredecessorID], edge.SuccessorID)
		graph.predecessors[edge.SuccessorID] = append(graph.predecessors[edge.SuccessorID], edge.PredecessorID)
	}
	return graph, nil
}

func (graph *runtimeGraph) ready(nodeID string) bool {
	if graph.nodes[nodeID].Status != task.Blocked {
		return false
	}
	for _, predecessor := range graph.predecessors[nodeID] {
		if graph.nodes[predecessor].Status != task.Succeeded {
			return false
		}
	}
	return true
}

func (graph *runtimeGraph) transition(nodeID string, transition TaskTransition) {
	node := graph.nodes[nodeID]
	transition.TaskID = node.TaskID
	node.Status = transition.Status
	graph.nodes[nodeID] = node
	graph.transitions = append(graph.transitions, transition)
}

func (graph *runtimeGraph) skipDescendants(sourceID string) error {
	pending := append([]string(nil), graph.successors[sourceID]...)
	visited := make(map[string]bool)
	for len(pending) > 0 {
		nodeID := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if visited[nodeID] {
			continue
		}
		visited[nodeID] = true
		node := graph.nodes[nodeID]
		switch node.Status {
		case task.Blocked:
			graph.transition(nodeID, TaskTransition{Status: task.Skipped, ErrorCode: DependencyFailed})
		case task.Skipped, task.Succeeded, task.Failed:
			// Terminal tasks retain their outcomes.
		default:
			return InvalidState("descendant task %s has unexpected status %s", node.TaskID, node.Status)
		}
		pending = append(pending, graph.successors[nodeID]...)
	}
	return nil
}

func (graph *runtimeGraph) aggregate() workflowrun.Status {
	status := workflowrun.Succeeded
	for _, node := range graph.nodes {
		switch node.Status {
		case task.Succeeded:
		case task.Failed, task.Skipped:
			status = workflowrun.Failed
		default:
			return workflowrun.Running
		}
	}
	return status
}
