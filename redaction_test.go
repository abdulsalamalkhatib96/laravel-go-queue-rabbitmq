package rabbitmq

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestRedactedConfiguration(t *testing.T) {
	mgmt := ManagementConfig{Username: "token-secret", Password: "token-secret", BaseURL: "token-secret"}
	for _, cfg := range []any{mgmt, &mgmt, Config{URI: "token-secret", FailoverURIs: []string{"token-secret"}}} {
		b, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range []string{string(b), fmt.Sprintf("%v", cfg), fmt.Sprintf("%+v", cfg), fmt.Sprintf("%#v", cfg)} {
			if strings.Contains(s, "token-secret") || !strings.Contains(s, "redacted") {
				t.Fatal("configuration was not redacted")
			}
		}
	}
}
