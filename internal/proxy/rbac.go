package proxy

import "github.com/mhutchinson/meshcore-proxy/internal/framing"

// RBAC Privilege Roles.
const (
	RoleObserver = "observer"
	RoleChat     = "chat"
	RoleOperator = "operator"
	RoleAdmin    = "admin"
)

// Action defines how an incoming client opcode should be handled.
type Action int

const (
	// ActionDenied indicates the opcode is rejected with [RESP_CODE_DISABLED (15)].
	ActionDenied Action = iota

	// ActionPermitted indicates the opcode is permitted and routed to upstream radio.
	ActionPermitted

	// ActionVirtualized indicates the opcode is intercepted and answered locally by the proxy.
	ActionVirtualized
)

// EvaluateOpcode determines the action for a given opcode under the specified role and flags.
func EvaluateOpcode(role string, opcode byte, allowPrivateKeyExport bool, allowFactoryReset bool) Action {
	// Virtualized opcodes across all roles
	switch opcode {
	case framing.CMD_APP_START,
		framing.CMD_SYNC_NEXT_MESSAGE,
		framing.CMD_DEVICE_QUERY,
		framing.CMD_GET_ADVERT_PATH:
		return ActionVirtualized
	}

	switch role {
	case RoleObserver:
		if isObserverPermitted(opcode) {
			return ActionPermitted
		}
		return ActionDenied

	case RoleChat:
		if isObserverPermitted(opcode) || isChatPermitted(opcode) {
			return ActionPermitted
		}
		return ActionDenied

	case RoleOperator:
		if isObserverPermitted(opcode) || isChatPermitted(opcode) || isOperatorPermitted(opcode) {
			return ActionPermitted
		}
		return ActionDenied

	case RoleAdmin:
		if opcode == framing.CMD_EXPORT_PRIVATE_KEY {
			if allowPrivateKeyExport {
				return ActionPermitted
			}
			return ActionDenied
		}
		if opcode == framing.CMD_FACTORY_RESET {
			if allowFactoryReset {
				return ActionPermitted
			}
			return ActionDenied
		}
		// Admin is permitted all opcodes (1..66)
		if opcode >= 1 && opcode <= 66 {
			return ActionPermitted
		}
		return ActionDenied

	default:
		return ActionDenied
	}
}

func isObserverPermitted(opcode byte) bool {
	switch opcode {
	case framing.CMD_GET_CONTACTS,
		framing.CMD_GET_DEVICE_TIME,
		framing.CMD_GET_BATT_AND_STORAGE,
		framing.CMD_HAS_CONNECTION,
		framing.CMD_GET_CONTACT_BY_KEY,
		framing.CMD_GET_CUSTOM_VARS,
		framing.CMD_GET_ADVERT_PATH,
		framing.CMD_GET_TUNING_PARAMS,
		framing.CMD_GET_STATS,
		framing.CMD_GET_AUTOADD_CONFIG,
		framing.CMD_GET_ALLOWED_REPEAT_FREQ,
		framing.CMD_GET_DEFAULT_FLOOD_SCOPE:
		return true
	default:
		return false
	}
}

func isChatPermitted(opcode byte) bool {
	switch opcode {
	case framing.CMD_SEND_TXT_MSG,
		framing.CMD_SEND_CHANNEL_TXT_MSG,
		framing.CMD_GET_CHANNEL, // returns the raw channel PSK, so never exposed to observer ports
		framing.CMD_SEND_SELF_ADVERT,
		framing.CMD_SHARE_CONTACT,
		framing.CMD_EXPORT_CONTACT,
		framing.CMD_SEND_LOGIN,
		framing.CMD_SEND_STATUS_REQ,
		framing.CMD_LOGOUT,
		framing.CMD_SEND_TRACE_PATH,
		framing.CMD_SEND_TELEMETRY_REQ,
		framing.CMD_SEND_PATH_DISCOVERY_REQ,
		framing.CMD_SEND_CHANNEL_DATA:
		return true
	default:
		return false
	}
}

func isOperatorPermitted(opcode byte) bool {
	switch opcode {
	case framing.CMD_SET_DEVICE_TIME,
		framing.CMD_ADD_UPDATE_CONTACT,
		framing.CMD_RESET_PATH,
		framing.CMD_REMOVE_CONTACT,
		framing.CMD_IMPORT_CONTACT,
		framing.CMD_SEND_RAW_DATA,
		framing.CMD_SET_CHANNEL,
		framing.CMD_SEND_BINARY_REQ,
		framing.CMD_SEND_CONTROL_DATA,
		framing.CMD_SEND_ANON_REQ,
		framing.CMD_SET_AUTOADD_CONFIG:
		return true
	default:
		return false
	}
}
