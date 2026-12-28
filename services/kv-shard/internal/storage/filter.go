package storage

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"veckv/gen/go/kvpb"
)

// MatchConditions evaluates all conditions against metadataJSON with AND semantics.
func MatchConditions(metadataJSON string, conditions []*kvpb.FilterCondition) bool {
	if len(conditions) == 0 {
		return true
	}
	if strings.TrimSpace(metadataJSON) == "" {
		return false
	}

	dec := json.NewDecoder(strings.NewReader(metadataJSON))
	dec.UseNumber()
	var meta map[string]any
	if err := dec.Decode(&meta); err != nil || meta == nil {
		return false
	}

	for _, cond := range conditions {
		if cond == nil {
			continue
		}
		rawVal, exists := meta[cond.GetField()]
		if !exists || rawVal == nil {
			return false
		}
		if !matchSingle(rawVal, cond.GetOp(), cond.GetValue()) {
			return false
		}
	}
	return true
}

func matchSingle(fieldVal any, op string, target string) bool {
	opNorm := strings.ToLower(strings.TrimSpace(op))

	switch opNorm {
	case "eq":
		return compareEq(fieldVal, target)
	case "ne":
		return !compareEq(fieldVal, target)
	case "gt":
		cmp, ok := compareOrder(fieldVal, target)
		return ok && cmp > 0
	case "gte":
		cmp, ok := compareOrder(fieldVal, target)
		return ok && cmp >= 0
	case "lt":
		cmp, ok := compareOrder(fieldVal, target)
		return ok && cmp < 0
	case "lte":
		cmp, ok := compareOrder(fieldVal, target)
		return ok && cmp <= 0
	case "contains":
		if arr, ok := fieldVal.([]any); ok {
			for _, item := range arr {
				if compareEq(item, target) || strings.Contains(formatValue(item), target) {
					return true
				}
			}
			return false
		}
		return strings.Contains(formatValue(fieldVal), target)
	default:
		return false
	}
}

func compareEq(fieldVal any, target string) bool {
	if fNum, ok1 := toFloat64(fieldVal); ok1 {
		if tNum, err := strconv.ParseFloat(strings.TrimSpace(target), 64); err == nil {
			return fNum == tNum
		}
	}
	return formatValue(fieldVal) == target
}

func compareOrder(fieldVal any, target string) (int, bool) {
	if fNum, ok1 := toFloat64(fieldVal); ok1 {
		if tNum, err := strconv.ParseFloat(strings.TrimSpace(target), 64); err == nil {
			switch {
			case fNum < tNum:
				return -1, true
			case fNum > tNum:
				return 1, true
			default:
				return 0, true
			}
		}
	}
	s := formatValue(fieldVal)
	switch {
	case s < target:
		return -1, true
	case s > target:
		return 1, true
	default:
		return 0, true
	}
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func formatValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case json.Number:
		return x.String()
	default:
		return fmt.Sprint(x)
	}
}
