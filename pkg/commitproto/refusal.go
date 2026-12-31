package commitproto

import "errors"

// Refusal is a definitive answer other than 200: repeating the request does
// not help.
type Refusal struct {
	Kind    string // Kind* of the ErrorResponse; empty for an answer that is not one
	Message string
}

func (e *Refusal) Error() string { return e.Message }

// KindOf returns the kind of the Refusal err wraps, empty if there is none.
func KindOf(err error) string {
	var r *Refusal
	if errors.As(err, &r) {
		return r.Kind
	}
	return ""
}
