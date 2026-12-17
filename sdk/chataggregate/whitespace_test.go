package chataggregate

import "testing"

func TestWhitespaceIsNotProgress(t *testing.T) {
	if Progress(false, []byte(`{"choices":[{"delta":{"content":"  ","reasoning_content":"\n","tool_calls":[{"function":{"arguments":" "}}]}}]}`)) || Progress(true, []byte(`{"type":"response.output_text.delta","delta":" "}`)) || MessagesProgressKind([]byte(`{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":" "}}`)) != "" {
		t.Fatal("whitespace reset deadline")
	}
}
