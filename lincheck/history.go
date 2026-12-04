package lincheck

import (
	"encoding/json"
	"os"

	"github.com/anishathalye/porcupine"
)

// savedOp is the JSON form of one recorded operation.
type savedOp struct {
	Client int      `json:"client"`
	Op     string   `json:"op"`
	ID     string   `json:"id,omitempty"`
	Call   int64    `json:"call"`
	Return int64    `json:"return"`
	Output []string `json:"output,omitempty"`
}

// SaveHistory writes a history to path so a failing check can be rerun
// and inspected without rerunning the cluster.
func SaveHistory(path string, h []porcupine.Operation) error {
	out := make([]savedOp, len(h))
	for i, o := range h {
		in := o.Input.(Input)
		out[i] = savedOp{Client: o.ClientId, Op: in.Op, ID: in.ID, Call: o.Call, Return: o.Return}
		if ids, ok := o.Output.([]string); ok {
			out[i].Output = ids
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// LoadHistory reads a history written by SaveHistory.
func LoadHistory(path string) ([]porcupine.Operation, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var in []savedOp
	if err := json.Unmarshal(b, &in); err != nil {
		return nil, err
	}
	h := make([]porcupine.Operation, len(in))
	for i, o := range in {
		h[i] = porcupine.Operation{ClientId: o.Client, Input: Input{Op: o.Op, ID: o.ID}, Call: o.Call, Return: o.Return}
		if o.Op == "read" {
			out := o.Output
			if out == nil {
				out = []string{}
			}
			h[i].Output = out
		}
	}
	return h, nil
}
