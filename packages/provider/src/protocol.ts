/** Query parameter that marks a request of the HTTP fallback and names its session. */
export const SESSION_PARAMETER = "hp_sid";
export const OPEN_EVENT = "hp-open";
export const CLOSE_EVENT = "hp-close";
/** Payload of the `hp-open` event. */
export interface OpenPayload {
	key: string;
	heartbeatInterval: number;
	maxPayload: number;
}
