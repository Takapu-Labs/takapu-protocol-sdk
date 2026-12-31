package transport

import "testing"

func TestCredentialSocket(t *testing.T) {
	for _, raw := range []string{"ws://127.0.0.1:8546", "ws://localhost/ws/maker", "ws://[::1]:8080", "wss://market.example.invalid/ws/maker"} {
		if !ValidSocket(raw) {
			t.Error("rejected configured transport", raw)
		}
	}
	for _, raw := range []string{"wss://", "ws://localhost.example.invalid", "ws://192.0.2.1:8546", "http://localhost", ""} {
		if ValidSocket(raw) {
			t.Error("accepted invalid transport", raw)
		}
	}
}

func TestMissingSessionIsNotSent(t *testing.T) {
	_, unknown, err := ViaMarketstream(nil).Send(t.Context(), Message{})
	if err == nil || unknown {
		t.Fatal(unknown, err)
	}
}
