package dbos

// Transact Enterprise entitlements

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos/internal/models"
)

type enterpriseFeature struct {
	entitlement string
	description string
}

var autoUpgradeFeature = enterpriseFeature{entitlement: "autoUpgrade", description: "Auto-upgrading workflows"}

var shardingFeature = enterpriseFeature{entitlement: "sharding", description: "Using a sharded system database"}

var suspendFeature = enterpriseFeature{entitlement: "suspendWorkflows", description: "Suspending workflows on recv and sleep"}

var externalStorageFeature = enterpriseFeature{entitlement: "externalStorage", description: "Using external storage"}

var messageQueueIntegrationFeature = enterpriseFeature{entitlement: "messageQueueIntegration", description: "Consuming Kafka messages"}

const conductorFeature = "Connecting to DBOS Conductor"

func enabledFeatures(config *Config) []enterpriseFeature {
	var features []enterpriseFeature
	if config.AutoUpgrade {
		features = append(features, autoUpgradeFeature)
	}
	// A client runs no workflows, so it needs the module but no entitlement.
	if config.Sharding && !config.isClient {
		features = append(features, shardingFeature)
	}
	if config.SuspendMode {
		features = append(features, suspendFeature)
	}
	if len(config.ExternalStores) > 0 && !config.isClient {
		features = append(features, externalStorageFeature)
	}
	return features
}

const (
	_ENTITLEMENTS_PATH    = "/v2/entitlements"
	_ENTITLEMENT_TIMEOUT  = 10 * time.Second
	_ERROR_CODE_HEADER    = "X-DBOS-Error"
	_PAST_LIMIT_CODE      = "past_limit"
	_HOSTED_CONDUCTOR_URL = "wss://cloud.dbos.dev/conductor/v1alpha1"
	_KEY_HINT             = "Set TransactEnterpriseKey or ConductorAPIKey in your DBOS configuration."
)

func defaultConductorURL() string {
	domain := os.Getenv("DBOS_DOMAIN")
	if domain == "" {
		domain = _DBOS_DOMAIN
	}
	return fmt.Sprintf("wss://%s/conductor/v1alpha1", domain)
}

func parseEntitlementURL(conductorURL string) (*url.URL, error) {
	parsed, err := url.Parse(conductorURL)
	if err != nil {
		// Never return *url.Error or its inner parseHost error verbatim:
		// both can embed plaintext credentials from conductorURL.
		return nil, fmt.Errorf("unable to parse URL")
	}
	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "wss":
		scheme = "https"
	case "ws":
		scheme = "http"
	case "https", "http":
	default:
		return nil, fmt.Errorf("unsupported scheme (expected wss, https, ws, or http)")
	}
	hostname := parsed.Hostname()
	if parsed.Opaque != "" || parsed.Host == "" || hostname == "" {
		return nil, fmt.Errorf("URL has no host")
	}
	// Go's url.Parse only rejects colons in non-IP-literal hosts for http/https,
	// not ws/wss. Reject them here so malformed credential URLs such as
	// "wss://user:secret:1234#x@host" never leak into route or http.NewRequest errors.
	if !strings.HasPrefix(parsed.Host, "[") && strings.Contains(hostname, ":") {
		return nil, fmt.Errorf("unable to parse URL")
	}
	// Trim the API version from the hosted websocket URL
	path := strings.TrimSuffix(strings.TrimRight(parsed.Path, "/"), "/v1alpha1")
	route := &url.URL{Scheme: scheme, Host: parsed.Host, Path: path + _ENTITLEMENTS_PATH}
	if _, err := url.Parse(route.String()); err != nil {
		return nil, fmt.Errorf("unable to parse URL")
	}
	return route, nil
}

func entitlementURL(conductorURL string) (string, error) {
	route, err := parseEntitlementURL(conductorURL)
	if err != nil {
		return "", err
	}
	return route.String(), nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func parseEntitlements(body []byte) (map[string]bool, error) {
	var answer struct {
		Entitlements map[string]any `json:"entitlements"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return nil, fmt.Errorf("the response is not JSON: %w", err)
	}
	if answer.Entitlements == nil {
		return nil, fmt.Errorf("the response has no entitlements")
	}
	granted := make(map[string]bool, len(answer.Entitlements))
	for name, value := range answer.Entitlements {
		granted[name] = value == true
	}
	return granted, nil
}

func problemDetail(body []byte) string {
	var problem struct {
		Detail  string `json:"detail"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &problem); err != nil {
		return ""
	}
	if problem.Detail != "" {
		return problem.Detail
	}
	return problem.Message
}

func joinFeatures(features []enterpriseFeature, name func(enterpriseFeature) string) string {
	names := make([]string, 0, len(features))
	for _, f := range features {
		names = append(names, name(f))
	}
	return strings.Join(names, " and ")
}

func requireEnterprise(features []enterpriseFeature, enterpriseKey, conductorKey, conductorURL string) error {
	if len(features) == 0 || os.Getenv("DBOS__CLOUD") == "true" {
		return nil
	}
	names := joinFeatures(features, func(f enterpriseFeature) string { return f.description })
	entitlements := joinFeatures(features, func(f enterpriseFeature) string { return f.entitlement })
	key := enterpriseKey
	if key == "" {
		key = conductorKey
	}
	target := conductorURL
	if target == "" {
		target = defaultConductorURL()
	}
	// Only a Conductor named explicitly is asked without a key, and never DBOS's hosted one.
	if key == "" && (conductorURL == "" || target == _HOSTED_CONDUCTOR_URL) {
		return models.NewInitializationError(fmt.Sprintf("%s requires a DBOS key. %s", names, _KEY_HINT))
	}
	routeURL, err := parseEntitlementURL(target)
	if err != nil {
		return models.NewInitializationError(fmt.Sprintf("%s requires an entitled DBOS key, but the Conductor URL is invalid: %v", names, err))
	}
	route := routeURL.String()
	if key != "" && routeURL.Scheme != "https" && !isLoopbackHost(routeURL.Hostname()) {
		return models.NewInitializationError(fmt.Sprintf(
			"%s requires TLS (wss:// or https://) when sending a DBOS key to a non-loopback Conductor URL (%s).",
			names, route))
	}
	req, err := http.NewRequest(http.MethodGet, route, nil)
	if err != nil {
		return models.NewInitializationError(fmt.Sprintf("%s requires an entitled DBOS key, but the Conductor URL is invalid: unable to construct request", names))
	}
	req.Header.Set("User-Agent", "dbos-transact-golang/"+getDBOSVersion())
	req.Header.Set("Accept", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	client := &http.Client{
		Timeout: _ENTITLEMENT_TIMEOUT,
		// Refuse redirects
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	var failure string
	resp, err := client.Do(req)
	if err != nil {
		failure = err.Error()
	} else {
		defer resp.Body.Close()
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		switch {
		case readErr != nil:
			failure = readErr.Error()
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			granted, parseErr := parseEntitlements(body)
			if parseErr != nil {
				failure = parseErr.Error()
				break
			}
			var missing []enterpriseFeature
			for _, f := range features {
				if !granted[f.entitlement] {
					missing = append(missing, f)
				}
			}
			if len(missing) > 0 {
				return models.NewInitializationError(fmt.Sprintf(
					"Your DBOS organization is not entitled to %s (%s): its plan does not include it. Contact DBOS to enable it.",
					joinFeatures(missing, func(f enterpriseFeature) string { return f.entitlement }),
					joinFeatures(missing, func(f enterpriseFeature) string { return f.description })))
			}
			return nil
		default:
			detail := problemDetail(body)
			reason := detail
			if reason == "" {
				reason = http.StatusText(resp.StatusCode)
			}
			code := resp.StatusCode
			switch {
			case code == http.StatusForbidden && resp.Header.Get(_ERROR_CODE_HEADER) == _PAST_LIMIT_CODE:
				return models.NewInitializationError(fmt.Sprintf(
					"Your DBOS organization is past its plan limit, so it is not entitled to %s (%s). Upgrade its plan to continue.",
					entitlements, names))
			case code == http.StatusNotFound && detail == "":
				// A bare 404 is a missing route: a Conductor predating per-feature entitlements.
				return models.NewInitializationError(fmt.Sprintf(
					"%s requires an entitled DBOS key, but Conductor at %s has no entitlements route (HTTP 404). Upgrade Conductor, or check its URL.",
					names, route))
			case code == http.StatusUnauthorized && key == "":
				return models.NewInitializationError(fmt.Sprintf(
					"%s requires a DBOS key: Conductor at %s refused to check without one (HTTP 401): %s. %s",
					names, route, reason, _KEY_HINT))
			case code == http.StatusUnauthorized:
				// An unknown key, or a user credential instead of an API key.
				return models.NewInitializationError(fmt.Sprintf(
					"%s requires a valid DBOS key. Conductor at %s rejected the key (HTTP 401): %s",
					names, route, reason))
			case code < 500:
				// Any other refusal, such as the key's organization being gone, or a redirect.
				return models.NewInitializationError(fmt.Sprintf(
					"%s requires an entitled DBOS key, but Conductor at %s refused the check (HTTP %d): %s",
					names, route, code, reason))
			case detail != "":
				failure = fmt.Sprintf("HTTP %d: %s", code, detail)
			default:
				failure = fmt.Sprintf("HTTP %d", code)
			}
		}
	}
	// Fail closed, so an unreachable URL cannot stand in for a key.
	return models.NewInitializationError(fmt.Sprintf(
		"%s requires an entitled DBOS key, but checking it with Conductor at %s failed (%s). Retry once Conductor is reachable.",
		names, route, failure))
}
