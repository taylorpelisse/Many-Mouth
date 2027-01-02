package upstream

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/many-mouth/many-mouth/internal/backends/trae/account"
	"github.com/many-mouth/many-mouth/internal/core/config"
)

func encryptEventContentForTest(t *testing.T, plain, nonce []byte) string {
	t.Helper()
	key, err := base64.StdEncoding.DecodeString(EventEncryptionProtocolKeyB64)
	if err != nil {
		t.Fatalf("decode protocol key: %v", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatalf("aes: %v", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatalf("gcm: %v", err)
	}
	if len(nonce) != gcm.NonceSize() {
		t.Fatalf("nonce size = %d", len(nonce))
	}
	sealed := gcm.Seal(nil, nonce, plain, nil)
	raw := append(append([]byte{}, nonce...), sealed...)
	return base64.StdEncoding.EncodeToString(raw)
}

func TestDecryptEventEncryptedContent(t *testing.T) {
	nonce := []byte("0123456789ab")
	plain := []byte(`{"messages":"ok","history_id":"h1"}`)
	encoded := encryptEventContentForTest(t, plain, nonce)
	got, err := DecryptEventEncryptedContent(encoded)
	if err != nil || string(got) != string(plain) {
		t.Fatalf("decrypt got=%q err=%v", got, err)
	}
	raw, _ := base64.StdEncoding.DecodeString(encoded)
	raw[len(raw)-1] ^= 0xff
	if _, err := DecryptEventEncryptedContent(base64.StdEncoding.EncodeToString(raw)); err == nil || err.Error() != "ciphertext authentication failed" {
		t.Fatalf("tampered err = %v", err)
	}
	if _, err := DecryptEventEncryptedContent("!!!"); err == nil || err.Error() != "invalid ciphertext encoding" {
		t.Fatalf("bad base64 err = %v", err)
	}
	if _, err := DecryptEventEncryptedContent(base64.StdEncoding.EncodeToString([]byte("short"))); err == nil || err.Error() != "truncated ciphertext" {
		t.Fatalf("short err = %v", err)
	}
	badUTF8 := encryptEventContentForTest(t, []byte{0xff, 0xfe}, nonce)
	if _, err := DecryptEventEncryptedContent(badUTF8); err == nil || err.Error() != "decrypted content is not UTF-8" {
		t.Fatalf("utf8 err = %v", err)
	}
}

func TestDecryptEncryptedHistoryAndModelExtraConfig(t *testing.T) {
	nonce := []byte("abcdefghijkl")
	historyPlain := []byte(`{"history_id":"h1","messages":["m"]}`)
	encoded := encryptEventContentForTest(t, historyPlain, nonce)
	obj := map[string]any{"history_id": "h1", "encrypted_content": encoded, "encryption_version": float64(1)}
	if !IsEncryptedHistory(obj) {
		t.Fatal("encrypted history not detected")
	}
	restored, err := DecryptEncryptedHistory(obj)
	if err != nil || restored["history_id"] != "h1" {
		t.Fatalf("restored = %#v err=%v", restored, err)
	}
	if _, err := DecryptEncryptedHistory(map[string]any{"encrypted_content": encoded, "encryption_version": float64(2)}); err == nil || !strings.Contains(err.Error(), "unsupported encryption version") {
		t.Fatalf("version err = %v", err)
	}
	if _, err := DecryptEncryptedHistory(map[string]any{"encrypted_content": encoded}); err == nil {
		t.Fatal("expected missing version error")
	}
}

func TestV5AdaptEncryptedHistoryPassthrough(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: context_config\ndata: {\"context_id\":\"ctx-enc\"}\n\n")
		fmt.Fprint(w, "event: history\ndata: {\"history\":{\"history_id\":\"h-enc\",\"encrypted_content\":\"ENC\",\"encryption_version\":1}}\n\n")
		fmt.Fprint(w, "event: request_completion\ndata: {\"status\":\"completed\",\"finish_reason\":\"stop\"}\n\n")
	}))
	defer server.Close()
	cfg := &config.Config{ModelGateway: server.URL, UsageAPIHost: server.URL}
	ep := Endpoints{ModelGateway: server.URL}
	turn := &NativeTurn{ConversationID: "conv-enc", Protocol: "v5", UserMessageID: "m1", RequestSeq: 1}
	body := map[string]any{"input": map[string]any{"user_message": map[string]any{"messages": []any{}}}}
	ch := V5AdaptFull(context.Background(), server.Client(), cfg, ep, "token", "user", account.DeviceProfile{DeviceID: "dev"}, turn, body, nil, 0, V5AdaptOptions{})
	for range ch {
	}
	if len(turn.Histories) != 1 {
		t.Fatalf("histories = %#v", turn.Histories)
	}
	stored := turn.Histories[0]
	if stored["history_id"] != "h-enc" || stored["encrypted_content"] != "ENC" || stored["encryption_version"] != float64(1) {
		t.Fatalf("stored history = %#v", stored)
	}
	if _, ok := stored["messages"]; ok {
		t.Fatalf("plaintext messages mixed into encrypted history: %#v", stored)
	}
	next := V5BuildNewBody(&ResolvedModel{ConfigName: "cfg", ModelName: "m"}, nil, "hi", turn, V5BodyOptions{Histories: turn.Histories})
	histories, ok := next["histories"].([]map[string]any)
	if !ok || len(histories) != 1 || histories[0]["encrypted_content"] != "ENC" {
		t.Fatalf("next histories = %#v", next["histories"])
	}
	if _, ok := histories[0]["messages"]; ok {
		t.Fatalf("plaintext messages mixed in next request: %#v", histories[0])
	}
}
