package client

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// mergePatch applies patch to target following JSON Merge Patch (RFC 7396): when patch is an
// object, its members are merged into target recursively (target is treated as {} if it isn't an
// object) and a null member removes that member; any other patch replaces target. A nil target
// means "absent". Members the patch doesn't mention are kept as they are, byte for byte apart from
// whitespace.
func mergePatch(target, patch json.RawMessage) (json.RawMessage, error) {
	if !isObject(patch) {
		return patch, nil
	}
	var p map[string]json.RawMessage
	if err := json.Unmarshal(patch, &p); err != nil {
		return nil, err
	}
	t := map[string]json.RawMessage{}
	if isObject(target) {
		if err := json.Unmarshal(target, &t); err != nil {
			return nil, err
		}
	}
	if err := applyPatch(t, p); err != nil {
		return nil, err
	}
	return json.Marshal(t)
}

// applyPatch merges patch into the members of target, as mergePatch does for an object patch.
func applyPatch(target, patch map[string]json.RawMessage) error {
	for k, v := range patch {
		if isNull(v) {
			delete(target, k)
			continue
		}
		merged, err := mergePatch(target[k], v)
		if err != nil {
			return fmt.Errorf("%s: %w", k, err)
		}
		target[k] = merged
	}
	return nil
}

func isObject(v json.RawMessage) bool {
	v = bytes.TrimSpace(v)
	return len(v) > 0 && v[0] == '{'
}

func isNull(v json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(v), []byte("null"))
}
