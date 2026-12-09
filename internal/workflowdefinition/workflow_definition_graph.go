package workflowdefinition

import (
	"fmt"
	"slices"
)

func graphAncestors(nodes []NodeSpec) (map[string]map[string]bool, error) {
	indegree := make(map[string]int, len(nodes))
	successors := make(map[string][]string, len(nodes))
	ancestors := make(map[string]map[string]bool, len(nodes))
	queue := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if _, exists := indegree[node.Key]; exists {
			return nil, fmt.Errorf("duplicate node %q: %w", node.Key, ErrInvalidGraph)
		}
		indegree[node.Key] = len(node.DependsOn)
		ancestors[node.Key] = make(map[string]bool)
		if len(node.DependsOn) == 0 {
			queue = append(queue, node.Key)
		}
	}
	for _, node := range nodes {
		for index, predecessor := range node.DependsOn {
			_, exists := indegree[predecessor]
			duplicate := index > 0 && node.DependsOn[index-1] == predecessor
			if !exists || duplicate || predecessor == node.Key {
				return nil, fmt.Errorf("invalid dependency %q on node %q: %w", predecessor, node.Key, ErrInvalidGraph)
			}
			successors[predecessor] = append(successors[predecessor], node.Key)
		}
	}

	// Kahn's algorithm proves acyclicity and accumulates the transitive
	// ancestors once all of each node's predecessors have been visited.
	for next := 0; next < len(queue); next++ {
		current := queue[next]
		for _, successor := range successors[current] {
			ancestors[successor][current] = true
			for ancestor := range ancestors[current] {
				ancestors[successor][ancestor] = true
			}
			indegree[successor]--
			if indegree[successor] == 0 {
				queue = append(queue, successor)
			}
		}
	}
	if len(queue) != len(nodes) {
		return nil, fmt.Errorf("workflow contains a cycle: %w", ErrInvalidGraph)
	}
	return ancestors, nil
}

func canonicalDependencies(dependencies []string) []string {
	sorted := append([]string{}, dependencies...)
	slices.Sort(sorted)
	return sorted
}
