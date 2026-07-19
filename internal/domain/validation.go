package domain

// KnownEventTypes is the set of event types the platform accepts. For the MVP a
// single simulated handler exists (email.notification); more can be added
// alongside their handlers (PLAN.md §13, §28).
var KnownEventTypes = map[string]bool{
	"email.notification": true,
}

// IsKnownType reports whether t is an accepted event type.
func IsKnownType(t string) bool { return KnownEventTypes[t] }

// ListFilter constrains an event listing. Zero values mean "no constraint".
type ListFilter struct {
	Status string
	Type   string
	Limit  int
	Offset int
}
