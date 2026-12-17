package config

import "testing"

func TestNonStreamChatKeepAliveIsScoped(t *testing.T) {
	cfg, err := ParseConfigBytes([]byte("requests:\n  nonstream-keepalive-interval: 0\n  nonstream-chat-keepalive-interval: 60\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NonStreamChatKeepAliveInterval != 60 || cfg.NonStreamKeepAliveInterval != 0 {
		t.Fatal("chat interval lost or applied globally")
	}
}
