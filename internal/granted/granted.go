// Package granted is the context key an Operant's run holds its recorded
// grant under: lib/operant/v1 sets it, and lib/grant's Of reads it, so no
// client sets one.
package granted

// Key holds a grant.Grant.
type Key struct{}
