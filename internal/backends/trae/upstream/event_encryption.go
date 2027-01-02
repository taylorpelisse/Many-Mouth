package upstream

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// 事件加密对齐官方客户端（shared/event_encryption.rs，SSE 事件加密）。
const (
	// EventEncryptionVersion 是官方 event_encryption 当前协议版本。
	EventEncryptionVersion = 1

	eventEncryptionMaxInputChars   = 22370172
	eventEncryptionMaxPlaintextLen = 16 << 20
	eventEncryptionNonceSize       = 12
	eventEncryptionTagSize         = 16
)

func eventEncryptionProtocolKey() ([]byte, error) {
	key, err := base64.StdEncoding.DecodeString(EventEncryptionProtocolKeyB64)
	if err != nil {
		return nil, fmt.Errorf("invalid protocol key: %w", err)
	}
	if len(key) != 32 {
		return nil, errors.New("invalid protocol key length")
	}
	return key, nil
}

// DecryptEventEncryptedContent 解密 event_encryption 的字段载荷：
// base64(nonce 12B || AES-256-GCM 密文 || tag 16B)，AAD 为空。
func DecryptEventEncryptedContent(encoded string) ([]byte, error) {
	if len(encoded) > eventEncryptionMaxInputChars {
		return nil, errors.New("encrypted content exceeds size limit")
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("invalid ciphertext encoding")
	}
	if len(raw) < eventEncryptionNonceSize+eventEncryptionTagSize {
		return nil, errors.New("truncated ciphertext")
	}
	key, err := eventEncryptionProtocolKey()
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := raw[:eventEncryptionNonceSize]
	sealed := raw[eventEncryptionNonceSize:]
	plain, err := gcm.Open(nil, nonce, sealed, nil)
	if err != nil {
		return nil, errors.New("ciphertext authentication failed")
	}
	if len(plain) > eventEncryptionMaxPlaintextLen {
		return nil, errors.New("decrypted content exceeds size limit")
	}
	if !utf8.Valid(plain) {
		return nil, errors.New("decrypted content is not UTF-8")
	}
	return plain, nil
}

// IsEncryptedHistory 判断 history/history_data 对象是否携带密文包装。
// 命中时应原样透传，禁止与明文 history 混拼。
func IsEncryptedHistory(obj map[string]any) bool {
	if obj == nil {
		return false
	}
	if s, ok := obj["encrypted_content"].(string); ok && s != "" {
		return true
	}
	if _, ok := obj["encryption_version"]; ok {
		return true
	}
	if nested, ok := obj["history_data"].(map[string]any); ok {
		return IsEncryptedHistory(nested)
	}
	return false
}

// DecryptEncryptedHistory 解密加密 history 对象并恢复为 JSON 对象。
func DecryptEncryptedHistory(obj map[string]any) (map[string]any, error) {
	if obj == nil {
		return nil, errors.New("missing encrypted history")
	}
	source := obj
	if nested, ok := obj["history_data"].(map[string]any); ok {
		source = nested
	}
	version, hasVersion := firstInt(source, "encryption_version", "encryptionVersion")
	if !hasVersion {
		return nil, errors.New("encrypted history missing version")
	}
	if version != EventEncryptionVersion {
		return nil, fmt.Errorf("unsupported encryption version: %d", version)
	}
	encoded := firstString(source, "encrypted_content", "encryptedContent")
	if encoded == "" {
		return nil, errors.New("missing encrypted history")
	}
	plain, err := DecryptEventEncryptedContent(encoded)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(plain, &out); err != nil {
		return nil, errors.New("invalid decrypted history")
	}
	return out, nil
}

// EncryptedEventFieldNames 是官方 event_encryption 列出的附加加密字段。
var EncryptedEventFieldNames = []string{
	"model_extra_config",
	"intent_config",
	"experience_config",
	"experience_embedding_model",
	"intent_model_name",
	"experience_viking_model_name",
	"v3_sub_agent_model_config_names",
}

var encryptedEventFieldSet = func() map[string]bool {
	m := make(map[string]bool, len(EncryptedEventFieldNames))
	for _, name := range EncryptedEventFieldNames {
		m[name] = true
	}
	return m
}()

// IsEncryptedEventField 判断字段名是否属于官方加密字段清单。
func IsEncryptedEventField(name string) bool {
	return encryptedEventFieldSet[name]
}

func decryptEncryptedEventFieldValue(encoded string) (any, bool) {
	plain, err := DecryptEventEncryptedContent(encoded)
	if err != nil {
		return nil, false
	}
	var out any
	if err := json.Unmarshal(plain, &out); err == nil {
		return out, true
	}
	return string(plain), true
}

func decryptEncryptedEventFieldsNode(node any) {
	switch value := node.(type) {
	case map[string]any:
		for key, child := range value {
			if IsEncryptedEventField(key) {
				if encoded, ok := child.(string); ok && strings.TrimSpace(encoded) != "" {
					if decoded, ok := decryptEncryptedEventFieldValue(encoded); ok {
						value[key] = decoded
						continue
					}
				}
			}
			decryptEncryptedEventFieldsNode(child)
		}
	case []any:
		for _, child := range value {
			decryptEncryptedEventFieldsNode(child)
		}
	case []map[string]any:
		for _, child := range value {
			decryptEncryptedEventFieldsNode(child)
		}
	}
}

// DecryptEncryptedEventFields 递归解密 SSE 事件负载中的官方加密字段；
// 解密失败保持原值透传（对齐官方 decrypt_failed_passthrough）。
func DecryptEncryptedEventFields(obj map[string]any) map[string]any {
	if obj == nil {
		return nil
	}
	decryptEncryptedEventFieldsNode(obj)
	return obj
}
