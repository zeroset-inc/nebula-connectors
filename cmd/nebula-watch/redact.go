package main

import "regexp"

// rules run in order, specific formats before the general assignment, whose
// value cannot start with "[" and so never matches an earlier replacement.
// Patterns miss secrets with no recognizable shape.
var rules = []struct {
	pattern *regexp.Regexp
	with    string
}{
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|\z)`), "[REDACTED:private_key]"},
	{regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{16,}`), "[REDACTED:api_key]"},
	{regexp.MustCompile(`\b[rs]k_(?:live|test)_[A-Za-z0-9]{16,}`), "[REDACTED:api_key]"},
	{regexp.MustCompile(`\bAIza[A-Za-z0-9_-]{30,}`), "[REDACTED:api_key]"},
	{regexp.MustCompile(`\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{16,}|npm_[A-Za-z0-9]{30,})`), "[REDACTED:token]"},
	{regexp.MustCompile(`\bxox[a-z]-[A-Za-z0-9-]{10,}`), "[REDACTED:token]"},
	{regexp.MustCompile(`\b(?:AKIA|ASIA)[A-Z0-9]{16}\b`), "[REDACTED:aws_key]"},
	{regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*`), "[REDACTED:jwt]"},
	{regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/-]{16,}=*`), "$1 [REDACTED:token]"},
	{regexp.MustCompile(`\b([a-zA-Z][a-zA-Z0-9+.-]*://[^\s:/@]*):[^\s/@\[][^\s/@]*@`), "$1:[REDACTED:password]@"},
	{regexp.MustCompile(`(?i)([a-z0-9_-]*(?:api[_-]?key|secret|token|passwd|password|access[_-]?key)[a-z0-9_-]*["']?\s*[:=]\s*)(?:"[^"\s\[][^"\n]{5,}"|'[^'\s\[][^'\n]{5,}'|[^\s"'\[(<{$][^\s"',;]{7,})`), "$1[REDACTED:value]"},
}

func redact(text string) (string, int) {
	count := 0
	for _, rule := range rules {
		if n := len(rule.pattern.FindAllStringIndex(text, -1)); n > 0 {
			count += n
			text = rule.pattern.ReplaceAllString(text, rule.with)
		}
	}
	return text, count
}
