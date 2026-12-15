package nodemigrate

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strings"
)

func replacementName(s *State, w *Workload) string {
	rs := w.Instance.ReplicaSet
	hash := sha256.Sum256([]byte(strings.Join([]string{s.ID, w.Namespace, rs.Name, string(rs.UID), string(w.Instance.Pod.UID)}, "\x00")))
	// Use Kubernetes' generated-name alphabet while keeping resume deterministic.
	const alphabet = "bcdfghjklmnpqrstvwxz2456789"
	value := binary.BigEndian.Uint64(hash[:8])
	var suffix [5]byte
	for i := range suffix {
		suffix[i] = alphabet[value%uint64(len(alphabet))]
		value /= uint64(len(alphabet))
	}
	prefix := rs.Name
	// Keep the Pod name within the hostname limit, including its stable suffix.
	if len(prefix) > 57 {
		prefix = prefix[:57]
	}
	prefix = strings.TrimRight(prefix, "-.")
	return prefix + "-" + string(suffix[:])
}

func validateReplacementNames(s *State) error {
	seen := make(map[string]string)
	for _, w := range s.Workloads {
		if w == nil {
			return fmt.Errorf("无效工作负载状态")
		}
		if w.Instance == nil || w.Instance.ReplicaSet == nil {
			continue
		}
		name := replacementName(s, w)
		if recorded := w.Instance.ReplacementName; recorded != "" && recorded != name {
			return fmt.Errorf("替换实例名称不符合本次 ReplicaSet 命名规则")
		}
		key := w.Namespace + "/" + name
		if previous, exists := seen[key]; exists {
			return fmt.Errorf("替换 Pod 名称冲突 %s（源实例 %s 与 %s），请重新生成迁移计划", key, previous, w.Instance.Pod.Name)
		}
		seen[key] = w.Instance.Pod.Name
	}
	return nil
}
