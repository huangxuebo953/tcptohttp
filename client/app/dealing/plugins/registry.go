package plugins

import (
	"fmt"
	"os"
	"strings"
)

func DefaultVersion() string {
	for _, k := range []string{"CANTEEN_VERSION"} {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return "yhcv3"
}

func ResolveProvider(version string) (Provider, error) {
	target := strings.TrimSpace(version)
	if target == "" {
		target = DefaultVersion()
	}

	switch strings.ToLower(target) {
	case "v3", "yhcv3":
		return DefaultClient()
	case "v2", "yhcv2":
		return nil, fmt.Errorf("yhcv2 provider not implemented yet")
	case "v1", "yhcv1":
		return nil, fmt.Errorf("yhcv1 provider not implemented yet")
	default:
		return nil, fmt.Errorf("unsupported canteen version: %s", target)
	}
}
