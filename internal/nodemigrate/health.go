package nodemigrate

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"
)

// HealthCheck is an operator-selected HTTP endpoint, stable across Pod replacement.
type HealthCheck struct {
	Name               string `json:"name"`
	URL                string `json:"url"`
	ExpectedStatus     int    `json:"expectedStatus,omitempty"`
	InsecureSkipVerify bool   `json:"insecureSkipVerify,omitempty"`
}

func validateHealthChecks(checks []HealthCheck) error {
	seen := map[string]bool{}
	for _, check := range checks {
		u, err := url.Parse(check.URL)
		if check.Name == "" || strings.ContainsAny(check.Name, "\r\n\t") || seen[check.Name] || err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("健康检查名称或 HTTP URL 无效；URL 不允许凭据、查询参数和 fragment")
		}
		if check.ExpectedStatus != 0 && (check.ExpectedStatus < 100 || check.ExpectedStatus > 599) {
			return fmt.Errorf("健康检查 %s 的 expectedStatus 无效", check.Name)
		}
		seen[check.Name] = true
	}
	return nil
}

func (e *Engine) checkHealth(ctx context.Context) error {
	if len(e.State.Options.HealthChecks) == 0 {
		e.logf("未配置额外 HTTP 健康检查；工作负载仍按 Pod Ready 验证")
		e.observe(progress.Event{Level: progress.Info, Kind: "message", Message: "健康检查范围为 Pod Ready，未配置额外 HTTP 检查"})
		return nil
	}
	for _, check := range e.State.Options.HealthChecks {
		e.observe(progress.Event{Level: progress.Info, Kind: "message", Message: "执行额外 HTTP 健康检查", Fields: map[string]string{"name": check.Name}})
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: check.InsecureSkipVerify} // Explicit per-endpoint operator choice for private certificates.
		httpClient := &http.Client{Timeout: 10 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		expected := check.ExpectedStatus
		if expected == 0 {
			expected = http.StatusOK
		}
		lastStatus := ""
		err := e.Wait(ctx, "健康检查 "+check.Name, func(ctx context.Context) (bool, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, check.URL, nil)
			if err != nil {
				return false, err
			}
			response, err := httpClient.Do(req)
			if err != nil {
				e.logf("健康检查等待 name=%s url=%s error=%v", check.Name, check.URL, err)
				if lastStatus != "request-failed" {
					e.observe(progress.Event{Level: progress.Wait, Kind: "wait", Message: "HTTP 健康检查请求暂未成功", Fields: map[string]string{"name": check.Name, "reason": "request-failed"}, Err: err})
					lastStatus = "request-failed"
				}
				return false, nil
			}
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
			closeReadOnly(response.Body)
			e.logf("健康检查 name=%s url=%s status=%d expected=%d", check.Name, check.URL, response.StatusCode, expected)
			status := strconv.Itoa(response.StatusCode)
			if status != lastStatus {
				level, message := progress.Wait, "等待 HTTP 健康检查通过"
				if response.StatusCode == expected {
					level, message = progress.Info, "HTTP 健康检查通过"
				}
				e.observe(progress.Event{Level: level, Kind: "message", Message: message, Fields: map[string]string{"name": check.Name, "status": status, "expected": strconv.Itoa(expected)}})
				lastStatus = status
			}
			return response.StatusCode == expected, nil
		})
		transport.CloseIdleConnections()
		if err != nil {
			return err
		}
	}
	return nil
}
