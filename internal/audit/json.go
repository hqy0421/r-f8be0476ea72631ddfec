package audit

import (
	"encoding/json"
	"fmt"
)

func jsonDecode(value string, target any) error {
	if err := json.Unmarshal([]byte(value), target); err != nil {
		return fmt.Errorf("invalid persisted json: %w", err)
	}
	return nil
}
