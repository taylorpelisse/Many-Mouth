package account

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/bits"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/egress"
)

const (
	RegisterURL = "https://log.snssdk.com/service/2/desktop/device_register/"
	AID         = 787976
	AppName     = "Trae CN"
	PackageName = "com.trae.app"
	Channel     = "stable"
)

var tcMagic = []byte{'t', 'c', 5, 16, 0, 0}

var tcKDFSalt = mustHex("4dd4c2e6b83162090e52b3c7a6733ba41cb2462b829ab58a196b39db57177524f49baf7f08e8d68d26a72e37c1a95a2f1f05a51892aef2949732b62a38aadd58")

func mustHex(s string) []byte {
	b, _ := hex.DecodeString(s)
	return b
}

func tcKDF(random32 []byte) ([]byte, []byte) {
	first := sha512.Sum512(random32)
	h := sha512.New()
	h.Write(first[:])
	h.Write(tcKDFSalt)
	second := h.Sum(nil)
	return second[:16], second[16:32]
}

func pkcs7Pad(data []byte) []byte {
	pad := aes.BlockSize - len(data)%aes.BlockSize
	out := make([]byte, len(data)+pad)
	copy(out, data)
	for i := len(data); i < len(out); i++ {
		out[i] = byte(pad)
	}
	return out
}

// EncryptTC 加密 AHA 客户端 tc 信封：gzip（对应 zlib wbits=31） + sha512 前缀 + AES-128-CBC。
func EncryptTC(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	compressed := buf.Bytes()
	digest := sha512.Sum512(compressed)
	payload := append(append([]byte{}, digest[:]...), compressed...)
	random32 := make([]byte, 32)
	if _, err := rand.Read(random32); err != nil {
		return nil, err
	}
	key, iv := tcKDF(random32)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	padded := pkcs7Pad(payload)
	ciphertext := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, padded)
	out := append(append([]byte{}, tcMagic...), random32...)
	out = append(out, ciphertext...)
	return out, nil
}

func ahaIdentity(d DeviceProfile) (pcUUID, pcSerial, mac string) {
	seed := strings.Join([]string{d.MachineID, d.DeviceName, firstNonEmpty(d.DeviceModel, d.Brand)}, "|")
	digest := sha256.Sum256([]byte(seed))
	raw := append([]byte{}, digest[:16]...)
	raw[6] = (raw[6] & 0x0F) | 0x40
	raw[8] = (raw[8] & 0x3F) | 0x80
	pcUUID = strings.ToUpper(formatUUID(raw))
	h := sha256.Sum256(append([]byte("serial|"), []byte(seed)...))
	hex32 := strings.ToUpper(hex.EncodeToString(h[:])[:32])
	var parts []string
	for i := 0; i < 32; i += 4 {
		parts = append(parts, hex32[i:i+4])
	}
	pcSerial = strings.Join(parts, "_") + "."
	mh := sha256.Sum256(append([]byte("mac|"), []byte(seed)...))
	macBytes := append([]byte{}, mh[:6]...)
	macBytes[0] = (macBytes[0] & 0xFE) | 0x02
	var macParts []string
	for _, b := range macBytes {
		macParts = append(macParts, fmt.Sprintf("%02X", b))
	}
	mac = strings.Join(macParts, ":")
	return
}

func formatUUID(b []byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// registerTimezone 对齐官方 SDK：time_zone 为小时数，tz_offset 为秒数，tz_name 为小写时区名。
func registerTimezone(now time.Time) (int, string, int) {
	_, offset := now.Zone()
	name := "asia/shanghai"
	if loc := now.Location(); loc != nil {
		if label := strings.TrimSpace(loc.String()); label != "" && !strings.EqualFold(label, "Local") {
			name = strings.ToLower(label)
		} else if env := strings.TrimSpace(os.Getenv("TZ")); env != "" {
			name = strings.ToLower(env)
		} else if offset == 0 {
			name = "utc"
		}
	}
	return offset / 3600, name, offset
}

// BuildRegisterPayload 构造 AHA 设备注册请求体，对齐 @byted/device-register 0.0.2 SDK。
func BuildRegisterPayload(d DeviceProfile, now time.Time) (map[string]string, map[string]string, []byte, error) {
	appVersion := firstNonEmpty(d.AppVersion, config.DefaultTraeProfile().NativeAppVersion)
	osVersion := firstNonEmpty(d.OSRelease, "10.0.26300")
	deviceModel := firstNonEmpty(d.DeviceModel, d.Brand, "83DG")
	language := firstNonEmpty(d.Language, "zh-CN")
	pcUUID, pcSerial, mac := ahaIdentity(d)
	resolution := "0x0"
	if d.ScreenWidth > 0 && d.ScreenHeight > 0 {
		resolution = fmt.Sprintf("%dx%d", d.ScreenWidth, d.ScreenHeight)
	}
	timeZone, tzName, tzOffset := registerTimezone(now)
	header := map[string]any{
		"device_id": 0, "install_id": 0, "os": "Windows", "device_platform": "PC",
		"sdk_version": "0.0.2", "sdk_version_code": 2, "aid": AID, "mc": mac,
		"channel": Channel, "package": PackageName, "language": language,
		"app_version": appVersion, "os_version": osVersion, "device_model": deviceModel,
		"time_zone": timeZone, "tz_name": tzName, "tz_offset": tzOffset, "resolution": resolution,
		"app_region": "cn", "app_language": language, "display_name": AppName, "new_user_mode": 0,
		"pc_uuid": pcUUID, "pc_serial": pcSerial,
	}
	body := map[string]any{"header": header, "_gen_time": now.Unix(), "magic_tag": "ss_app_log"}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, nil, nil, err
	}
	encrypted, err := EncryptTC(raw)
	if err != nil {
		return nil, nil, nil, err
	}
	params := map[string]string{
		"aid": strconv.Itoa(AID), "channel": Channel, "os": "Windows", "os_version": osVersion,
		"device_platform": "PC", "version_code": appVersion, "pc_uuid": pcUUID, "pc_serial": pcSerial,
	}
	headers := map[string]string{
		"Content-Type": "application/json", "User-Agent": "TTNetwork PC",
	}
	return params, headers, encrypted, nil
}

// RegisterDevice 为模拟设备向上游 AHA 注册接口换回合法 device_id。
func RegisterDevice(ctx context.Context, d DeviceProfile, client *http.Client) (string, error) {
	if client == nil {
		client = egress.NewHTTPClient(10 * time.Second)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	params, headers, encrypted, err := BuildRegisterPayload(d, time.Now())
	if err != nil {
		return "", err
	}
	q := url.Values{}
	for k, v := range params {
		q.Set(k, v)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, RegisterURL+"?"+q.Encode(), bytes.NewReader(encrypted))
	if err != nil {
		return "", err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := decodeRegisterResponse(resp)
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return "", fmt.Errorf("device register HTTP %d: %s", resp.StatusCode, string(data))
	}
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		return "", err
	}
	deviceID := strings.TrimSpace(firstNonEmptyStr(parsed["device_id_str"], parsed["device_id"]))
	if !regexp.MustCompile(`^\d{10,16}$`).MatchString(deviceID) || strings.Trim(deviceID, "0") == "" {
		return "", fmt.Errorf("upstream device register rejected: %s", string(data))
	}
	return deviceID, nil
}

// decodeRegisterResponse 读取响应并按 Content-Encoding 解压。
// 显式发送 Accept-Encoding 时 Go 不会自动解压，需要手动处理 gzip/deflate。
func decodeRegisterResponse(resp *http.Response) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	encoding := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	if strings.Contains(encoding, "gzip") || (len(raw) >= 2 && raw[0] == 0x1f && raw[1] == 0x8b) {
		zr, gerr := gzip.NewReader(bytes.NewReader(raw))
		if gerr != nil {
			return nil, gerr
		}
		defer zr.Close()
		return io.ReadAll(io.LimitReader(zr, 4<<20))
	}
	if strings.Contains(encoding, "deflate") {
		if zr, zerr := zlib.NewReader(bytes.NewReader(raw)); zerr == nil {
			defer zr.Close()
			return io.ReadAll(io.LimitReader(zr, 4<<20))
		}
		fr := flate.NewReader(bytes.NewReader(raw))
		defer fr.Close()
		return io.ReadAll(io.LimitReader(fr, 4<<20))
	}
	return raw, nil
}

var blake2sIV = [8]uint32{
	0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
	0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19,
}

var blake2sSigma = [10][16]uint8{
	{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
	{14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3},
	{11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4},
	{7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8},
	{9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13},
	{2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9},
	{12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11},
	{13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10},
	{6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5},
	{10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0},
}

func blake2sG(v *[16]uint32, a, b, c, d int, x, y uint32) {
	v[a] = v[a] + v[b] + x
	v[d] = bits.RotateLeft32(v[d]^v[a], -16)
	v[c] = v[c] + v[d]
	v[b] = bits.RotateLeft32(v[b]^v[c], -12)
	v[a] = v[a] + v[b] + y
	v[d] = bits.RotateLeft32(v[d]^v[a], -8)
	v[c] = v[c] + v[d]
	v[b] = bits.RotateLeft32(v[b]^v[c], -7)
}

func blake2sCompress(h *[8]uint32, block []byte, counter uint64, last bool) {
	var m [16]uint32
	for i := 0; i < 16; i++ {
		m[i] = binary.LittleEndian.Uint32(block[i*4:])
	}
	var v [16]uint32
	copy(v[:8], h[:])
	copy(v[8:], blake2sIV[:])
	v[12] ^= uint32(counter)
	v[13] ^= uint32(counter >> 32)
	if last {
		v[14] ^= 0xFFFFFFFF
	}
	for r := 0; r < 10; r++ {
		s := blake2sSigma[r]
		blake2sG(&v, 0, 4, 8, 12, m[s[0]], m[s[1]])
		blake2sG(&v, 1, 5, 9, 13, m[s[2]], m[s[3]])
		blake2sG(&v, 2, 6, 10, 14, m[s[4]], m[s[5]])
		blake2sG(&v, 3, 7, 11, 15, m[s[6]], m[s[7]])
		blake2sG(&v, 0, 5, 10, 15, m[s[8]], m[s[9]])
		blake2sG(&v, 1, 6, 11, 12, m[s[10]], m[s[11]])
		blake2sG(&v, 2, 7, 8, 13, m[s[12]], m[s[13]])
		blake2sG(&v, 3, 4, 9, 14, m[s[14]], m[s[15]])
	}
	for i := 0; i < 8; i++ {
		h[i] ^= v[i] ^ v[i+8]
	}
}

// Blake2sSum8 对应 hashlib.blake2s(data, digest_size=8).digest()。
func Blake2sSum8(data []byte) [8]byte {
	h := blake2sIV
	h[0] ^= 0x01010008
	var counter uint64
	for len(data) > 64 {
		counter += 64
		blake2sCompress(&h, data[:64], counter, false)
		data = data[64:]
	}
	var block [64]byte
	copy(block[:], data)
	counter += uint64(len(data))
	blake2sCompress(&h, block[:], counter, true)
	var out [8]byte
	binary.LittleEndian.PutUint32(out[0:4], h[0])
	binary.LittleEndian.PutUint32(out[4:8], h[1])
	return out
}

// CheckinDeviceID 根据账号身份与代数生成 16 位签到设备号（blake2s digest_size=8）。
func CheckinDeviceID(identity string, generation int) string {
	seed := identity
	if generation > 0 {
		seed = fmt.Sprintf("%s|%d", identity, generation)
	}
	sum := Blake2sSum8([]byte(seed))
	var value uint64
	for i := 0; i < 8; i++ {
		value = value<<8 | uint64(sum[i])
	}
	const space = uint64(10_000_000_000_000_000)
	return fmt.Sprintf("%016d", value%space)
}
