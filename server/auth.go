package server

import (
	"log/slog"
	"strings"
	"sync"

	"github.com/kcmvp/redisx/internal/naming"
	"github.com/kcmvp/redisx/internal/proto"
	"github.com/tidwall/buntdb"
	"github.com/tidwall/redcon"
)

type portRole uint8

const (
	portRoleUnknown portRole = iota
	portRoleApp
	portRoleCtrl
)

func (p portRole) string() string {
	switch p {
	case portRoleApp:
		return "app"
	case portRoleCtrl:
		return "ctrl"
	}
	return "unknown"
}

var (
	connRoleMu  sync.RWMutex
	connRoleMap = map[redcon.Conn]portRole{}
)

func setConnPortRole(conn redcon.Conn, role portRole) {
	if conn == nil {
		return
	}
	connRoleMu.Lock()
	connRoleMap[conn] = role
	connRoleMu.Unlock()
}

func clearConnPortRole(conn redcon.Conn) {
	if conn == nil {
		return
	}
	connRoleMu.Lock()
	delete(connRoleMap, conn)
	connRoleMu.Unlock()
}

func connPortRole(conn redcon.Conn) portRole {
	if conn == nil {
		return portRoleCtrl
	}
	connRoleMu.RLock()
	r, ok := connRoleMap[conn]
	connRoleMu.RUnlock()
	if !ok || r == portRoleUnknown {
		return portRoleCtrl
	}
	return r
}

// loadAllAuthPortKeys scans the _auth_ namespace for all account slots that
// follow the `_auth_:app_N` / `_auth_:ctrl_N` naming convention (N zero or
// more decimal digits — account sequence IDs). It returns:
//
//   - `appValues`: all VALUES stored under `_auth_:app_*` slots → AUTH keys
//     allowed on the app data port.
//   - `ctrlValues`: same for `_auth_:ctrl_*` slots → AUTH keys allowed on the
//     ctrl admin port.
//   - `defaultApp` / `defaultCtrl`: the values specifically under the default
//     account-0 keys (`_auth_:app_0` / `_auth_:ctrl_0`) — used for the startup
//     banner and the WRONGPASS diagnostic hint.
//
// `_auth_:ext-<name>` keys (external per-key connection limits) are NOT part
// of either set; they continue to flow through the separate refreshAuthLimit
// path with per-key conn counting.
func loadAllAuthPortKeys(db *DB) (appValues, ctrlValues map[string]struct{}, defaultApp, defaultCtrl string, err error) {
	if db == nil || db.disk == nil {
		return nil, nil, "", "", nil
	}
	appPrefix := naming.AuthStorageKey("app_")
	ctrlPrefix := naming.AuthStorageKey("ctrl_")
	app0 := naming.AuthStorageKey(installedAppAuth)
	ctrl0 := naming.AuthStorageKey(installedCtrlAuth)
	appValues = map[string]struct{}{}
	ctrlValues = map[string]struct{}{}
	terr := db.disk.View(func(tx *buntdb.Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			switch {
			case strings.HasPrefix(key, appPrefix):
				appValues[value] = struct{}{}
				if key == app0 {
					defaultApp = value
				}
			case strings.HasPrefix(key, ctrlPrefix):
				ctrlValues[value] = struct{}{}
				if key == ctrl0 {
					defaultCtrl = value
				}
			}
			return true
		})
	})
	if terr != nil {
		return nil, nil, "", "", terr
	}
	return appValues, ctrlValues, defaultApp, defaultCtrl, nil
}

// denyAuthKeyPortMismatch 拒绝那些已通过 AUTH（AUTH/HELLO/CLIENT 命令自身放行）
// 但所用 key 与该连接所在端口不匹配的连接。
//
// Rules:
//   - IPC internal key: always pass, any port.
//   - app port: only AUTH keys whose value was stored under ANY `_auth_:app_N`
//     slot are accepted. Even if the key IS a valid ctrl key, further cmds
//     on the app port are rejected with WRONGPASS.
//   - ctrl port: symmetric — only values under `_auth_:ctrl_N` slots accepted.
func denyAuthKeyPortMismatch(conn redcon.Conn, cmdName string, db *DB) (reject bool) {
	cmdLower := cmdName
	if len(cmdName) > 0 {
		cmdLower = toLowerInPlace(cmdName)
	}
	switch cmdLower {
	case proto.LowerCmdAuth, proto.LowerCmdHello, proto.LowerCmdClient:
		return false
	}
	appValues, ctrlValues, defaultApp, defaultCtrl, err := loadAllAuthPortKeys(db)
	if err != nil {
		slog.Warn("AUTH key/port-role mismatch: failed to read _auth_ port-role keys from storage",
			"port_role", connPortRole(conn).string(), "remote", conn.RemoteAddr(), "cmd", cmdName, "error", err)
		conn.WriteError("ERR internal auth state unavailable")
		return true
	}
	configured := len(appValues) > 0 || len(ctrlValues) > 0
	if !configured {
		return false
	}
	ctx := conn.Context()
	var authedKey string
	if ctx != nil {
		authedKey, _ = ctx.(string)
	}
	if authedKey != "" && authedKey == internalAuthKey {
		return false
	}
	if authedKey == "" {
		return false
	}
	// If the key the client used for AUTH does NOT match ANY port-role-bound
	// value set (i.e. it's an external limit-based key or a legacy key), we
	// don't enforce role binding via denyAuthKeyPortMismatch (role binding is for _auth_:app_N /
	// ctrl_N values only). In that case let the request through and let later
	// gates (command-word, mtls, internal write-guard) enforce if needed.
	_, inApp := appValues[authedKey]
	_, inCtrl := ctrlValues[authedKey]
	if !inApp && !inCtrl {
		return false
	}
	role := connPortRole(conn)
	switch role {
	case portRoleApp:
		if !inApp {
			slog.Warn("AUTH key/port-role mismatch: app-port conn authenticated with wrong-role key",
				"port_role", role.string(), "remote", conn.RemoteAddr(), "cmd", cmdName)
			msg := "WRONGPASS invalid or wrong auth key for app port"
			if defaultCtrl != "" && authedKey == defaultCtrl {
				msg += " (looks like you supplied the ctrl_0 key to the app port)"
			}
			conn.WriteError(msg)
			return true
		}
	case portRoleCtrl:
		if !inCtrl {
			slog.Warn("AUTH key/port-role mismatch: ctrl-port conn authenticated with wrong-role key",
				"port_role", role.string(), "remote", conn.RemoteAddr(), "cmd", cmdName)
			msg := "WRONGPASS invalid or wrong auth key for ctrl port"
			if defaultApp != "" && authedKey == defaultApp {
				msg += " (looks like you supplied the app_0 key to the ctrl port)"
			}
			conn.WriteError(msg)
			return true
		}
	}
	return false
}

// connAuthenticated reports whether the connection has already completed AUTH
// (or the equivalent HELLO ... AUTH). The identity lives in the connection
// context, so its scope is one connection: a reconnect starts anonymous and
// must authenticate again, exactly like native Redis.
func connAuthenticated(conn redcon.Conn) bool {
	ctx := conn.Context()
	if ctx == nil {
		return false
	}
	key, _ := ctx.(string)
	return key != ""
}

// portAuthRequired reports whether the listener role the connection arrived on
// has any AUTH key configured — i.e. whether anonymous commands must be refused.
// A storage read failure fails closed (authRequired=true), so unauthenticated
// clients cannot slip through on a transient storage I/O hiccup.
func portAuthRequired(db *DB, role portRole) (authRequired bool, err error) {
	appValues, ctrlValues, _, _, err := loadAllAuthPortKeys(db)
	if err != nil {
		return true, err
	}
	switch role {
	case portRoleCtrl:
		return len(ctrlValues) > 0, nil
	case portRoleApp:
		return len(appValues) > 0, nil
	default:
		return len(appValues) > 0 || len(ctrlValues) > 0, nil
	}
}

// denyAuthNamespaceAccessOnAppPort 是命令管道的第一道闸。
// 连接来自 app 端口且命令触及任一 `_auth_:*` 键时拒绝 —— 无论是字面键
// （Arg1 带 _auth_: 前缀）还是带通配符的 KEYS/SCAN 扫描模式，都立即
// 以 "No Privilege" 拒绝。
func denyAuthNamespaceAccessOnAppPort(conn redcon.Conn, cmd redcon.Command) bool {
	if connPortRole(conn) != portRoleApp {
		return false
	}
	// Case A: literal key command with at least one key argument (GET/SET/DEL/...)
	if len(cmd.Args) >= 2 && strings.HasPrefix(string(cmd.Args[1]), naming.AuthNsPrefix()+naming.StorageKeySeparator()) {
		conn.WriteError("No Privilege")
		return true
	}
	// Case B: KEYS or SCAN pattern commands that could sweep the _auth_
	// namespace (any glob wildcards). App port is data-only, not admin-scan.
	switch len(cmd.Args) {
	case 0, 1:
		return false
	}
	switch toLowerInPlace(string(cmd.Args[0])) {
	case "keys":
		if len(cmd.Args) < 2 {
			return false
		}
		if strings.ContainsAny(string(cmd.Args[1]), "*?[") {
			conn.WriteError("No Privilege")
			return true
		}
	case "scan":
		if len(cmd.Args) < 4 || toLowerInPlace(string(cmd.Args[2])) != "match" {
			return false
		}
		if strings.ContainsAny(string(cmd.Args[3]), "*?[") {
			conn.WriteError("No Privilege")
			return true
		}
	}
	return false
}

func toLowerInPlace(s string) string {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			out := make([]byte, len(s))
			copy(out, s)
			out[i] = c + 32
			for j := i + 1; j < len(s); j++ {
				c2 := out[j]
				if c2 >= 'A' && c2 <= 'Z' {
					out[j] = c2 + 32
				}
			}
			return string(out)
		}
	}
	return s
}

// denyCtrlOnlyCommandsOnAppPort 拦截仅限 ctrl 的命令词进入 app 端口监听器。
// 失败即拒（fail-closed）：app 端口只放行白名单（13 个握手 + 共享业务命令），
// ctrl 端口则全部放行。
//
// MVP（D3 双端口落地前）：默认连接角色 = ctrl 端口 → 每条命令都放行。
func denyCtrlOnlyCommandsOnAppPort(conn redcon.Conn, cmdName string) (reject bool) {
	role := connPortRole(conn) // ctrl/app; MVP defaults to "ctrl"
	if role == portRoleCtrl {
		return false
	}
	// app-port → only allow allowlist. Build once at init time from proto.
	if !appPortCmdAllowlist[cmdName] {
		slog.Warn("app-port attempted ctrl-only command",
			"remote", conn.RemoteAddr(), "cmd", cmdName)
		conn.WriteError("ERR No Privilege: '" + cmdName + "' is a Meta Management command, only allowed on the ctrl port. Connect via the ctrl port and use --ctrl-auth, or run equivalent data operations on this app port.")
		return true
	}
	return false
}

// denyUntrustedSourceOrMTLS 校验 Caddy 转发的 PROXY v2 真实源 IP + 证书
// OU/CN。仅 MVP 结构占位：在 D3+mTLS 接通前恒返回 reject=false。
func denyUntrustedSourceOrMTLS(conn redcon.Conn, cmdName string) (reject bool) {
	return false
}

// appPortCmdAllowlist is the set of command words (lowercase) allowed through
// denyCtrlOnlyCommandsOnAppPort when a connection's role == portRoleApp. Built once at init().
// Commands intentionally omitted from here are rejected on the app port
// (fail-closed security).
var appPortCmdAllowlist = map[string]bool{}

func init() {
	combined := []string{
		// Handshake & base transport commands
		proto.LowerCmdAuth, proto.LowerCmdHello, proto.LowerCmdClient, proto.LowerCmdPing, proto.LowerCmdQuit, proto.LowerCmdSelect, proto.LowerCmdCommand, proto.LowerCmdReset,
		proto.LowerCmdSubscribe, proto.LowerCmdUnsubscribe, proto.LowerCmdPSubscribe, proto.LowerCmdPUnsubscribe, proto.LowerCmdPublish,
		// Shared business commands: KV, KV-extensions
		proto.LowerCmdSet, proto.LowerCmdSetEx, proto.LowerCmdSetNX, proto.LowerCmdGet, proto.LowerCmdDel, proto.LowerCmdExists,
		proto.LowerCmdSearchKey, proto.LowerCmdSearchIndex, proto.LowerCmdUpdate,
	}
	for _, c := range combined {
		appPortCmdAllowlist[c] = true
	}
}
