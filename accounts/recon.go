package accounts

import (
	"fmt"
	"time"

	"github.com/quagmt/udecimal"
)

// Recon report statuses.
const (
	ReconBalanced = "BALANCED"
	ReconMismatch = "MISMATCH"
)

type finding struct {
	scope    string
	expected string
	actual   string
	detail   string
	balanced bool
}

// Reconcile runs the three-layer audit and persists one report per finding:
//
//  1. journal balance — every journal_id must sum to zero per asset
//     (money is never created or destroyed)
//  2. projection consistency — account_balances must equal the re-aggregated
//     ledger_entries per (user, asset, sub-account)
//  3. solvency — no negative available or frozen balance
//
// Reconciliation is the audit backstop: it is deliberately periodic/offline,
// while the hash chain and seq guards catch problems at ingestion time.
func (l *Ledger) Reconcile() ([]string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Collect all findings first — report inserts must not run while a query
	// cursor is still open (single SQLite connection would deadlock).
	var findings []finding
	collect := func(scope, expected, actual, detail string, balanced bool) error {
		findings = append(findings, finding{scope, expected, actual, detail, balanced})
		return nil
	}

	if err := l.checkJournals(collect); err != nil {
		return nil, err
	}
	if err := l.checkBalances(collect); err != nil {
		return nil, err
	}
	if err := l.checkNegative(collect); err != nil {
		return nil, err
	}

	reports := make([]string, 0, len(findings))
	for _, f := range findings {
		status := ReconBalanced
		diff := ""
		if !f.balanced {
			status = ReconMismatch
			diff = fmt.Sprintf("expected %s, actual %s", f.expected, f.actual)
		}
		reports = append(reports, fmt.Sprintf("[%s] %s %s", status, f.scope, f.detail))
		if _, err := l.db.Exec(
			`INSERT INTO recon_reports (scope, expected, actual, diff, status, detail, created_at)
			 VALUES (?,?,?,?,?,?,?)`,
			f.scope, f.expected, f.actual, diff, status, f.detail, time.Now().UnixNano(),
		); err != nil {
			return nil, err
		}
	}
	return reports, nil
}

func (l *Ledger) checkJournals(add func(scope, expected, actual, detail string, balanced bool) error) error {
	rows, err := l.db.Query(`SELECT journal_id, asset, amount FROM ledger_entries`)
	if err != nil {
		return err
	}
	defer rows.Close()

	type key struct{ journal, asset string }
	sums := make(map[key]udecimal.Decimal)
	for rows.Next() {
		var k key
		var amountStr string
		if err := rows.Scan(&k.journal, &k.asset, &amountStr); err != nil {
			return err
		}
		amount, _ := udecimal.Parse(amountStr)
		sums[k] = sums[k].Add(amount)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for k, sum := range sums {
		if err := add("journal:"+k.journal+":"+k.asset, "0", decStr(sum), "journal entries must net to zero", sum.IsZero()); err != nil {
			return err
		}
	}
	return nil
}

func (l *Ledger) checkBalances(add func(scope, expected, actual, detail string, balanced bool) error) error {
	// Re-aggregate the truth from entries.
	rows, err := l.db.Query(`SELECT user_id, asset, sub_account, amount FROM ledger_entries`)
	if err != nil {
		return err
	}
	type acct struct {
		userID uint64
		asset  string
	}
	avail := make(map[acct]udecimal.Decimal)
	frozen := make(map[acct]udecimal.Decimal)
	for rows.Next() {
		var a acct
		var sub, amountStr string
		if err := rows.Scan(&a.userID, &a.asset, &sub, &amountStr); err != nil {
			rows.Close()
			return err
		}
		amount, _ := udecimal.Parse(amountStr)
		if sub == SubAvailable {
			avail[a] = avail[a].Add(amount)
		} else {
			frozen[a] = frozen[a].Add(amount)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	// Compare against the projection.
	balRows, err := l.db.Query(`SELECT user_id, asset, available, frozen FROM account_balances`)
	if err != nil {
		return err
	}
	defer balRows.Close()

	seen := make(map[acct]bool)
	for balRows.Next() {
		var a acct
		var availStr, frozenStr string
		if err := balRows.Scan(&a.userID, &a.asset, &availStr, &frozenStr); err != nil {
			return err
		}
		seen[a] = true
		pAvail, _ := udecimal.Parse(availStr)
		pFrozen, _ := udecimal.Parse(frozenStr)

		scope := fmt.Sprintf("balance:%d:%s", a.userID, a.asset)
		okA := pAvail.Equal(avail[a])
		okF := pFrozen.Equal(frozen[a])
		if err := add(scope, decStr(avail[a].Add(frozen[a])), decStr(pAvail.Add(pFrozen)),
			fmt.Sprintf("projection vs entries (available %s/%s, frozen %s/%s)",
				decStr(avail[a]), decStr(pAvail), decStr(frozen[a]), decStr(pFrozen)),
			okA && okF); err != nil {
			return err
		}
		delete(avail, a)
		delete(frozen, a)
	}
	if err := balRows.Err(); err != nil {
		return err
	}

	// Entries without a projection row at all.
	for a, v := range avail {
		if seen[a] || v.IsZero() {
			continue
		}
		if err := add(fmt.Sprintf("balance:%d:%s", a.userID, a.asset), "0", decStr(v),
			"entries exist but projection row is missing", false); err != nil {
			return err
		}
	}
	return nil
}

func (l *Ledger) checkNegative(add func(scope, expected, actual, detail string, balanced bool) error) error {
	rows, err := l.db.Query(`SELECT user_id, asset, available, frozen FROM account_balances`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var userID uint64
		var asset, availStr, frozenStr string
		if err := rows.Scan(&userID, &asset, &availStr, &frozenStr); err != nil {
			return err
		}
		if userID == SystemUserID {
			continue // faucet account is allowed to go negative
		}
		avail, _ := udecimal.Parse(availStr)
		frozen, _ := udecimal.Parse(frozenStr)
		ok := !avail.LessThan(udecimal.Zero) && !frozen.LessThan(udecimal.Zero)
		if err := add(fmt.Sprintf("solvency:%d:%s", userID, asset), ">= 0",
			fmt.Sprintf("available=%s frozen=%s", availStr, frozenStr),
			"negative balance detected", ok); err != nil {
			return err
		}
	}
	return rows.Err()
}
