package trie

import (
	"errors"
	"strings"
)

// ValidateSubject verifies NATS subject syntax (dot-separated non-empty tokens;
// if allowWildcards is false, '*' and '>' tokens are rejected).
func ValidateSubject(subj string, allowWildcards bool) ([]string, error) {
	trimmed := strings.TrimSpace(subj)
	if trimmed == "" {
		return nil, errors.New("subject cannot be empty")
	}
	if strings.ContainsAny(trimmed, " \t\r\n") {
		return nil, errors.New("subject cannot contain whitespace")
	}
	tokens := strings.Split(trimmed, ".")
	for i, tok := range tokens {
		if tok == "" {
			return nil, errors.New("subject contains empty token")
		}
		if !allowWildcards && (tok == "*" || tok == ">") {
			return nil, errors.New("wildcards not permitted in publish subject")
		}
		if tok == ">" && i != len(tokens)-1 {
			return nil, errors.New("'>' wildcard must appear only as final token")
		}
	}
	return tokens, nil
}

// SubEntry represents an indexed subscription inside the hierarchical subject trie.
type SubEntry struct {
	ClientID uint64
	SID      string
	Subject  string
	Queue    string
}

type node struct {
	exact    map[string]*node
	star     *node
	fullWild []SubEntry
	subs     []SubEntry
}

func newNode() *node {
	return &node{
		exact: make(map[string]*node),
	}
}

// Matcher indexes NATS subscriptions in a hierarchical token trie supporting '*' and '>'.
type Matcher struct {
	root *node
}

// New constructs an empty subject trie Matcher.
func New() *Matcher {
	return &Matcher{root: newNode()}
}

// Insert registers entry under its validated wildcard or exact subject pattern.
func (m *Matcher) Insert(entry SubEntry) error {
	tokens, err := ValidateSubject(entry.Subject, true)
	if err != nil {
		return err
	}
	cur := m.root
	for i, tok := range tokens {
		if tok == ">" {
			cur.fullWild = append(cur.fullWild, entry)
			return nil
		}
		if tok == "*" {
			if cur.star == nil {
				cur.star = newNode()
			}
			cur = cur.star
		} else {
			nxt, ok := cur.exact[tok]
			if !ok {
				nxt = newNode()
				cur.exact[tok] = nxt
			}
			cur = nxt
		}
		if i == len(tokens)-1 {
			cur.subs = append(cur.subs, entry)
		}
	}
	return nil
}

// Remove deletes a specific (clientID, sid) subscription from the trie.
func (m *Matcher) Remove(subject string, clientID uint64, sid string) {
	tokens, err := ValidateSubject(subject, true)
	if err != nil {
		return
	}
	removeRec(m.root, tokens, 0, clientID, sid)
}

func removeRec(cur *node, tokens []string, idx int, clientID uint64, sid string) {
	if cur == nil || idx >= len(tokens) {
		return
	}
	tok := tokens[idx]
	if tok == ">" {
		cur.fullWild = filterSubs(cur.fullWild, clientID, sid)
		return
	}

	var child *node
	if tok == "*" {
		child = cur.star
	} else {
		child = cur.exact[tok]
	}
	if child == nil {
		return
	}
	if idx == len(tokens)-1 {
		child.subs = filterSubs(child.subs, clientID, sid)
		return
	}
	removeRec(child, tokens, idx+1, clientID, sid)
}

func filterSubs(in []SubEntry, clientID uint64, sid string) []SubEntry {
	out := in[:0]
	for _, s := range in {
		if s.ClientID == clientID && s.SID == sid {
			continue
		}
		out = append(out, s)
	}
	return out
}

// Match returns all SubEntries matching an exact published subject.
func (m *Matcher) Match(pubSubject string) ([]SubEntry, error) {
	tokens, err := ValidateSubject(pubSubject, false)
	if err != nil {
		return nil, err
	}
	var matches []SubEntry
	matchRec(m.root, tokens, 0, &matches)
	return matches, nil
}

func matchRec(cur *node, tokens []string, idx int, out *[]SubEntry) {
	if cur == nil {
		return
	}
	if len(cur.fullWild) > 0 {
		*out = append(*out, cur.fullWild...)
	}
	if idx >= len(tokens) {
		return
	}

	tok := tokens[idx]
	isLast := idx == len(tokens)-1

	if exactChild, ok := cur.exact[tok]; ok {
		if isLast {
			*out = append(*out, exactChild.subs...)
			if len(exactChild.fullWild) > 0 {
				// Note: 'foo.>' only matches >=1 trailing token ('foo.bar'), NOT bare 'foo'!
			}
		} else {
			matchRec(exactChild, tokens, idx+1, out)
		}
	}

	if cur.star != nil {
		if isLast {
			*out = append(*out, cur.star.subs...)
		} else {
			matchRec(cur.star, tokens, idx+1, out)
		}
	}
}
