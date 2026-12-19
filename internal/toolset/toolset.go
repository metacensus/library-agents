// Package toolset is the rule for a toolset's name, which a Def offers and a sandbox type lists.
package toolset

import (
	"errors"
	"fmt"
	"regexp"
)

// CwdKey names Session state every toolset shares, so no toolset takes it.
const CwdKey = "cwd"

var name = regexp.MustCompile(`^[a-z0-9-]+$`)

func CheckName(s string) error {
	switch {
	case s == "":
		return errors.New("a toolset has no name")
	case !name.MatchString(s):
		return fmt.Errorf("toolset %q is not named in lower case, digits and -", s)
	case s == CwdKey:
		return fmt.Errorf("toolset %s is named for the Session key every toolset shares", s)
	}
	return nil
}
