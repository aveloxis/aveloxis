// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// noreplyPattern matches GitHub noreply email addresses:
//
//	12345+username@users.noreply.github.com  -> (username, 12345)
//	username@users.noreply.github.com        -> (username, 0)
var noreplyPattern = regexp.MustCompile(
	`^(?:(\d+)\+)?([a-zA-Z0-9][a-zA-Z0-9._-]*)@users\.noreply\.github\.com$`,
)

// NoreplyInfo holds the parsed result of a GitHub noreply email.
type NoreplyInfo struct {
	Login  string
	UserID int64 // 0 if not present in the email
	HasID  bool  // true if the numeric prefix was present
}

// ParseNoreplyEmail extracts GitHub login and optional user ID from a
// noreply email address. Returns nil if the email is not a noreply format.
//
// GitHub noreply emails come in two formats:
//
//	12345+username@users.noreply.github.com  (includes numeric user ID)
//	username@users.noreply.github.com        (login only)
//
// The numeric prefix is the gh_user_id, which is the stable identifier.
// The login can change (users can rename), but gh_user_id is permanent.
func ParseNoreplyEmail(email string) *NoreplyInfo {
	email = strings.TrimSpace(email)
	m := noreplyPattern.FindStringSubmatch(email)
	if m == nil {
		return nil
	}

	info := &NoreplyInfo{
		Login: m[2],
	}
	if m[1] != "" {
		id, err := strconv.ParseInt(m[1], 10, 64)
		if err == nil {
			info.UserID = id
			info.HasID = true
		}
	}
	return info
}

// IsNoreplyEmail returns true if the email is a GitHub noreply address.
// One spelling with the store (model.IsNoreplyEmail).
func IsNoreplyEmail(email string) bool { return model.IsNoreplyEmail(email) }

// IsAutomationEmail reports whether an email address belongs to an
// automated sender: everything IsBotEmail catches PLUS the Apache
// notification relays. The rule, its history and its SQL twin are at
// model.IsAutomationEmail, which this calls.
func IsAutomationEmail(email string) bool { return model.IsAutomationEmail(email) }

// IsBotEmail reports whether the email looks like an automated/bot
// email that shouldn't be resolved to a human contributor. Production
// gates use IsAutomationEmail (the superset); the rule is at
// model.IsBotEmail, which this calls.
func IsBotEmail(email string) bool { return model.IsBotEmail(email) }
