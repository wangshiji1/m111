package masker

import (
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"distributed-log-tracing/pkg/config"
)

type MaskingRule struct {
	Name        string
	Pattern     *regexp.Regexp
	Replacement string
	Enabled     bool
}

type MaskerMetrics struct {
	TotalProcessed    uint64
	TotalMasked     uint64
	RuleMaskedCount map[string]uint64
}

type Masker struct {
	cfg     *config.DataMaskingConfig
	rules   []*MaskingRule
	metrics  *MaskerMetrics
	mu       sync.RWMutex
}

func NewMasker(cfg *config.DataMaskingConfig) (*Masker, error) {
	m := &Masker{
		cfg: cfg,
		metrics: &MaskerMetrics{
			RuleMaskedCount: make(map[string]uint64),
		},
	}

	if err := m.compileRules(); err != nil {
		return nil, err
	}

	return m, nil
}

func (m *Masker) compileRules() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.rules = make([]*MaskingRule, 0, len(m.cfg.Rules))

	for _, ruleCfg := range m.cfg.Rules {
		if !ruleCfg.Enabled {
			continue
		}

		pattern, err := regexp.Compile(ruleCfg.Pattern)
		if err != nil {
			return fmt.Errorf("invalid regexp for rule '%s': %w", ruleCfg.Name, err)
		}

		m.rules = append(m.rules, &MaskingRule{
			Name:        ruleCfg.Name,
			Pattern:     pattern,
			Replacement: ruleCfg.Replacement,
			Enabled:     true,
		})
	}

	return nil
}

func (m *Masker) Mask(text string) string {
	if !m.cfg.Enabled || len(m.rules) == 0 || text == "" {
		return text
	}

	atomic.AddUint64(&m.metrics.TotalProcessed, 1)

	result := text

	for _, rule := range m.rules {
		if !rule.Enabled {
			continue
		}

		maskedCount := uint64(0)

		if rule.Replacement != "" {
			result = rule.Pattern.ReplaceAllStringFunc(result, func(match string) string {
				maskedCount++
				return rule.Pattern.ReplaceAllString(match, rule.Replacement)
			})
		} else {
			result = rule.Pattern.ReplaceAllStringFunc(result, func(match string) string {
				maskedCount++
				return m.maskText(match)
			})
		}

		if maskedCount > 0 {
			atomic.AddUint64(&m.metrics.TotalMasked, maskedCount)
			atomic.AddUint64(&m.metrics.RuleMaskedCount[rule.Name], maskedCount)
		}
	}

	return result
}

func (m *Masker) maskText(text string) string {
	runes := []rune(text)
	length := len(runes)

	if length <= m.cfg.PreservePrefix+m.cfg.PreserveSuffix {
		return strings.Repeat(m.cfg.MaskCharacter, length)
	}

	prefix := string(runes[:m.cfg.PreservePrefix])
	suffix := string(runes[length-m.cfg.PreserveSuffix:])
	maskLen := length - m.cfg.PreservePrefix - m.cfg.PreserveSuffix

	return prefix + strings.Repeat(m.cfg.MaskCharacter, maskLen) + suffix
}

func (m *Masker) MaskMap(data map[string]interface{}) {
	if !m.cfg.Enabled || len(data) == 0 {
		return
	}

	for key, value := range data {
		switch v := value.(type) {
		case string:
			data[key] = m.Mask(v)
		case map[string]interface{}:
			m.MaskMap(v)
		case []interface{}:
			for i, item := range v {
				if s, ok := item.(string); ok {
					v[i] = m.Mask(s)
				}
			}
		}
	}
}

func (m *Masker) GetMetrics() *MaskerMetrics {
	m.mu.RLock()
	defer m.mu.RUnlock()

	metrics := &MaskerMetrics{
		TotalProcessed:    atomic.LoadUint64(&m.metrics.TotalProcessed),
		TotalMasked:     atomic.LoadUint64(&m.metrics.TotalMasked),
		RuleMaskedCount: make(map[string]uint64),
	}

	for name, count := range m.metrics.RuleMaskedCount {
		metrics.RuleMaskedCount[name] = atomic.LoadUint64(&count)
	}

	return metrics
}

func (m *Masker) ResetMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()

	atomic.StoreUint64(&m.metrics.TotalProcessed, 0)
	atomic.StoreUint64(&m.metrics.TotalMasked, 0)

	for name := range m.metrics.RuleMaskedCount {
		atomic.StoreUint64(&m.metrics.RuleMaskedCount[name], 0)
	}
}

func (m *Masker) ReloadConfig(cfg *config.DataMaskingConfig) error {
	m.cfg = cfg
	return m.compileRules()
}

func (m *Masker) IsEnabled() bool {
	return m.cfg.Enabled
}

func (m *Masker) GetRuleNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.rules))
	for _, rule := range m.rules {
		names = append(names, rule.Name)
	}

	return names
}
