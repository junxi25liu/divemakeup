package config

import (
	"encoding/json"
	"errors"
	"strings"
)

var ErrMiniCPMModelMismatch = errors.New("minicpm: backend model does not match the selected model")

// VerifyMiniCPMSessionModel checks the explicit model IDs in session.created.
// Older single-model servers omit the ID. A successful handshake alone cannot
// prove which weights are loaded. Never include the server response in errors.
func VerifyMiniCPMSessionModel(requested string, data []byte) error {
	type modelRecord struct {
		Model   string `json:"model"`
		ModelID string `json:"model_id"`
	}
	var msg struct {
		modelRecord
		Payload modelRecord `json:"payload"`
		Session modelRecord `json:"session"`
	}
	if err := json.Unmarshal(data, &msg); err != nil {
		return errors.New("minicpm: invalid model identity in session.created")
	}
	requested = strings.TrimSpace(requested)
	if requested == "" {
		requested = DefaultMiniCPMModel
	}
	for _, r := range []modelRecord{msg.modelRecord, msg.Payload, msg.Session} {
		for _, v := range []string{r.Model, r.ModelID} {
			if id := strings.TrimSpace(v); id != "" && !strings.EqualFold(requested, id) {
				return ErrMiniCPMModelMismatch
			}
		}
	}
	return nil
}
