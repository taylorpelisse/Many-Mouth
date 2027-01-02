package account

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"errors"
	"github.com/many-mouth/many-mouth/internal/core/config"
	"github.com/many-mouth/many-mouth/internal/core/devicespec"
)

// DeviceSpec 是模拟设备规格，与 Xhx 后端共用同一份规格表。
type DeviceSpec = devicespec.Spec

var DeviceSpecs = devicespec.Specs

func specFor(model string) DeviceSpec {
	for _, spec := range DeviceSpecs {
		if strings.EqualFold(spec.Model, model) {
			return spec
		}
	}
	idx, _ := rand.Int(rand.Reader, big.NewInt(int64(len(DeviceSpecs))))
	return DeviceSpecs[idx.Int64()]
}

func newMachineID() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func randomDecimal(lo, hi int64) string {
	n, _ := rand.Int(rand.Reader, big.NewInt(hi-lo))
	return strconv.FormatInt(lo+n.Int64(), 10)
}

func newDeviceID() string { return randomDecimal(1_000_000_000_000_000, 10_000_000_000_000_000) }

func newWebID() string { return randomDecimal(100_000_000_000_000_000, 1_000_000_000_000_000_000) }

func newDeviceName(manufacturer string) string {
	prefix := "DESKTOP"
	if fields := strings.Fields(manufacturer); len(fields) > 0 {
		var b strings.Builder
		for _, ch := range strings.ToUpper(fields[0]) {
			if (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') {
				b.WriteRune(ch)
			}
		}
		if b.Len() > 0 {
			prefix = b.String()
		}
	}
	return prefix + "-" + randomAlphaNum(5)
}

// GenerateKeypair 生成 SECP256R1 公私钥 PEM，参考 models.py generate_keypair。
func GenerateKeypair() (publicPEM, privatePEM string) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", ""
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return "", ""
	}
	pubDER, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	if err != nil {
		return "", ""
	}
	privatePEM = string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	publicPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER}))
	return publicPEM, privatePEM
}

// BuildDevice 生成一份新的模拟设备档案。
func BuildDevice(appVersion, ideVersion, ideVersionCode, webID, brand string) DeviceProfile {
	def := config.DefaultTraeProfile()
	if appVersion == "" {
		appVersion = def.NativeAppVersion
	}
	if ideVersion == "" {
		ideVersion = def.IDEVersion
	}
	if ideVersionCode == "" {
		ideVersionCode = def.IDEVersionCode
	}
	var spec DeviceSpec
	if brand != "" {
		spec = specFor(brand)
	} else {
		idx, _ := rand.Int(rand.Reader, big.NewInt(int64(len(DeviceSpecs))))
		spec = DeviceSpecs[idx.Int64()]
	}
	pub, priv := GenerateKeypair()
	return DeviceProfile{
		MachineID:          newMachineID(),
		DeviceID:           newDeviceID(),
		Brand:              spec.Model,
		CPU:                spec.CPUManufacturer,
		DeviceType:         "windows",
		OSVersion:          spec.OSVersion,
		AppVersion:         appVersion,
		IDEVersion:         ideVersion,
		IDEVersionCode:     ideVersionCode,
		WebID:              webID,
		DeviceName:         newDeviceName(spec.Manufacturer),
		DeviceModel:        spec.Model,
		DeviceManufacturer: spec.Manufacturer,
		CPUManufacturer:    spec.CPUManufacturer,
		CPUBrand:           spec.CPUBrand,
		CPUModel:           spec.CPUBrand,
		CPUFamily:          spec.CPUFamily,
		CPUStepping:        "0",
		CPUSpeed:           spec.CPUSpeed,
		CPUCount:           spec.CPUCount,
		Memory:             int64(spec.MemoryGB) * 1024 * 1024 * 1024,
		OSName:             "windows",
		OSRelease:          spec.OSRelease,
		OSKernel:           spec.OSRelease,
		Platform:           "electron",
		PlatformCode:       "IDE_PC",
		DeviceClass:        "PC",
		ScreenWidth:        spec.ScreenWidth,
		ScreenHeight:       spec.ScreenHeight,
		Language:           "zh-CN",
		PublicKey:          pub,
		PrivateKeyPEM:      priv,
	}
}

// NormalizeDevice 补全缺失字段，参考 models.py normalize_device。
func NormalizeDevice(d *DeviceProfile, appVersion, ideVersion, ideVersionCode string) DeviceProfile {
	def := config.DefaultTraeProfile()
	if appVersion == "" {
		appVersion = def.NativeAppVersion
	}
	if ideVersion == "" {
		ideVersion = def.IDEVersion
	}
	if ideVersionCode == "" {
		ideVersionCode = def.IDEVersionCode
	}
	var out DeviceProfile
	if d != nil {
		out = *d
	}
	if out.MachineID == "" {
		out.MachineID = newMachineID()
	}
	if out.DeviceID == "" {
		out.DeviceID = newDeviceID()
	}
	model := out.DeviceModel
	if model == "" {
		model = out.Brand
	}
	spec := specFor(model)
	if out.Brand == "" {
		out.Brand = spec.Model
	}
	if out.DeviceModel == "" {
		out.DeviceModel = out.Brand
	}
	if out.DeviceName == "" {
		out.DeviceName = newDeviceName(spec.Manufacturer)
	}
	if out.DeviceManufacturer == "" {
		out.DeviceManufacturer = spec.Manufacturer
	}
	if out.CPU == "" {
		out.CPU = spec.CPUManufacturer
	}
	if out.CPUManufacturer == "" {
		out.CPUManufacturer = spec.CPUManufacturer
	}
	if out.CPUBrand == "" {
		out.CPUBrand = spec.CPUBrand
	}
	if out.CPUModel == "" {
		out.CPUModel = out.CPUBrand
	}
	if out.CPUFamily == "" {
		out.CPUFamily = spec.CPUFamily
	}
	if out.CPUStepping == "" {
		out.CPUStepping = "0"
	}
	if out.CPUSpeed == 0 {
		out.CPUSpeed = spec.CPUSpeed
	}
	if out.CPUCount == 0 {
		out.CPUCount = spec.CPUCount
	}
	if out.Memory == 0 {
		out.Memory = int64(spec.MemoryGB) * 1024 * 1024 * 1024
	}
	if out.OSName == "" {
		out.OSName = "windows"
	}
	if out.DeviceType == "" {
		out.DeviceType = out.OSName
	}
	if out.OSVersion == "" {
		out.OSVersion = spec.OSVersion
	}
	if out.OSRelease == "" {
		out.OSRelease = spec.OSRelease
	}
	if out.OSKernel == "" {
		out.OSKernel = out.OSRelease
	}
	if out.Platform == "" {
		out.Platform = "electron"
	}
	if out.PlatformCode == "" {
		out.PlatformCode = "IDE_PC"
	}
	if out.DeviceClass == "" {
		out.DeviceClass = "PC"
	}
	if out.ScreenWidth == 0 {
		out.ScreenWidth = spec.ScreenWidth
	}
	if out.ScreenHeight == 0 {
		out.ScreenHeight = spec.ScreenHeight
	}
	if out.Language == "" {
		out.Language = "zh-CN"
	}
	if out.AppVersion == "" {
		out.AppVersion = appVersion
	}
	if out.IDEVersion == "" {
		out.IDEVersion = ideVersion
	}
	if out.IDEVersionCode == "" {
		out.IDEVersionCode = ideVersionCode
	}
	if out.PublicKey == "" {
		out.PublicKey, out.PrivateKeyPEM = GenerateKeypair()
	}
	return out
}

// EnsureSimulatedDevice 把导入设备整理为可注册的模拟设备档案：
// 保留已有可用字段与密钥，只修正不合规的 machine_id/device_id 并补齐生成字段。
func EnsureSimulatedDevice(d DeviceProfile, appVersion, ideVersion, ideVersionCode string) DeviceProfile {
	out := NormalizeDevice(&d, appVersion, ideVersion, ideVersionCode)
	if !isHexLength(out.MachineID, 64) {
		out.MachineID = newMachineID()
	}
	if !isDigitRange(out.DeviceID, 10, 16) {
		out.DeviceID = newDeviceID()
	}
	if out.PublicKey == "" || out.PrivateKeyPEM == "" {
		out.PublicKey, out.PrivateKeyPEM = GenerateKeypair()
	}
	return out
}

func isHexLength(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func isDigitRange(s string, minLen, maxLen int) bool {
	if len(s) < minLen || len(s) > maxLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// CommonParams 返回设备通用参数（请求体用）。
func (d DeviceProfile) CommonParams() map[string]any {
	cpu := d.CPUManufacturer
	if cpu == "" {
		cpu = d.CPU
	}
	osName := d.OSName
	if osName == "" {
		osName = d.DeviceType
	}
	platform := d.Platform
	if platform == "" {
		platform = "electron"
	}
	lang := d.Language
	if lang == "" {
		lang = "zh-CN"
	}
	return map[string]any{
		"device_id": d.DeviceID, "machine_id": d.MachineID, "device_name": d.DeviceName,
		"device_model": firstNonEmpty(d.DeviceModel, d.Brand), "device_manufacturer": d.DeviceManufacturer,
		"cpu": cpu, "cpu_brand": d.CPUBrand, "cpu_family": d.CPUFamily,
		"cpu_model": firstNonEmpty(d.CPUModel, d.CPUBrand), "cpu_speed": d.CPUSpeed,
		"cpu_stepping": d.CPUStepping, "cpu_vendor": cpu, "memory": d.Memory,
		"os_name": osName, "os_version": d.OSVersion, "os_release": d.OSRelease, "os_build": d.OSRelease,
		"platform": platform, "language": lang, "screen_width": d.ScreenWidth, "screen_height": d.ScreenHeight,
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// BuildDeviceInfo 构造 ExchangeToken 的 DeviceInfo。
func BuildDeviceInfo(d DeviceProfile) map[string]any {
	return map[string]any{
		"DeviceID": d.DeviceID, "MachineID": d.MachineID,
		"PlatformCode":  firstNonEmpty(d.PlatformCode, "IDE_PC"),
		"DeviceType":    firstNonEmpty(d.DeviceClass, "PC"),
		"DeviceName":    d.DeviceName,
		"DeviceModel":   firstNonEmpty(d.DeviceModel, d.Brand),
		"ClientVersion": d.AppVersion, "DevicePublicKey": d.PublicKey,
		"DeviceBrand": d.DeviceManufacturer, "DeviceCPU": d.CPUBrand,
		"OSInfo": firstNonEmpty(d.OSName, "windows"), "OSVersion": d.OSVersion,
	}
}

// BuildDeviceProof 用设备私钥对 ExchangeToken 请求签名。
func BuildDeviceProof(method, path, clientID, refreshToken, privateKeyPEM string) (map[string]any, error) {
	if privateKeyPEM == "" {
		return nil, errors.New("device private key is empty")
	}
	block, _ := pem.Decode([]byte(privateKeyPEM))
	if block == nil {
		return nil, errors.New("invalid device private key")
	}
	var priv *ecdsa.PrivateKey
	if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		var ok bool
		priv, ok = key.(*ecdsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("device key is not ECDSA")
		}
	} else if key2, err2 := x509.ParseECPrivateKey(block.Bytes); err2 == nil {
		priv = key2
	} else {
		return nil, err
	}
	timestamp := time.Now().Unix()
	nonce := randomHex(16)
	message := strings.Join([]string{method, path, clientID, refreshToken, strconv.FormatInt(timestamp, 10), nonce}, "\n")
	digest := sha256.Sum256([]byte(message))
	sig, err := ecdsa.SignASN1(rand.Reader, priv, digest[:])
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"Signature": base64.StdEncoding.EncodeToString(sig),
		"Timestamp": timestamp,
		"Nonce":     nonce,
	}, nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
