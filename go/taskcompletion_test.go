package agenthub

import (
	"strings"
	"testing"
)

func TestGenerateTaskUUID(t *testing.T) {
	t.Run("generates valid UUID v4", func(t *testing.T) {
		uuid := GenerateTaskUUID()
		if !ValidateUUIDv4(uuid) {
			t.Errorf("generated UUID is not valid v4: %s", uuid)
		}
	})

	t.Run("generates unique UUIDs", func(t *testing.T) {
		uuid1 := GenerateTaskUUID()
		uuid2 := GenerateTaskUUID()
		if uuid1 == uuid2 {
			t.Errorf("generated UUIDs are not unique: %s == %s", uuid1, uuid2)
		}
	})

	t.Run("has correct format", func(t *testing.T) {
		uuid := GenerateTaskUUID()
		parts := strings.Split(uuid, "-")
		if len(parts) != 5 {
			t.Errorf("UUID should have 5 parts separated by hyphens, got %d", len(parts))
		}
		if len(parts[0]) != 8 || len(parts[1]) != 4 || len(parts[2]) != 4 || len(parts[3]) != 4 || len(parts[4]) != 12 {
			t.Errorf("UUID parts have incorrect lengths: %v", parts)
		}
		// version bit (4xxx)
		if parts[2][0] != '4' {
			t.Errorf("UUID version bit should be 4, got %c", parts[2][0])
		}
		// variant bit ([89ab]xxx)
		variantChar := parts[3][0]
		if variantChar != '8' && variantChar != '9' && variantChar != 'a' && variantChar != 'b' {
			t.Errorf("UUID variant bit should be 8/9/a/b, got %c", variantChar)
		}
	})
}

func TestValidateUUIDv4(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{
			name:  "valid lowercase",
			input: "550e8400-e29b-41d4-a716-446655440000",
			want:  true,
		},
		{
			name:  "valid uppercase",
			input: "550E8400-E29B-41D4-A716-446655440000",
			want:  true,
		},
		{
			name:  "valid mixed case",
			input: "550e8400-E29B-41d4-A716-446655440000",
			want:  true,
		},
		{
			name:  "valid with version 4",
			input: "123e4567-e89b-42d3-a456-426614174000",
			want:  true,
		},
		{
			name:  "invalid version (not 4)",
			input: "550e8400-e29b-11d4-a716-446655440000",
			want:  false,
		},
		{
			name:  "invalid variant (not 8/9/a/b)",
			input: "550e8400-e29b-41d4-c716-446655440000",
			want:  false,
		},
		{
			name:  "too short",
			input: "550e8400-e29b-41d4-a716-44665544000",
			want:  false,
		},
		{
			name:  "too long",
			input: "550e8400-e29b-41d4-a716-4466554400000",
			want:  false,
		},
		{
			name:  "missing hyphens",
			input: "550e8400e29b41d4a716446655440000",
			want:  false,
		},
		{
			name:  "wrong hyphen positions",
			input: "550e84-00e29b-41d4a-716446-655440000",
			want:  false,
		},
		{
			name:  "non-hex characters",
			input: "550e8400-e29b-41d4-a716-44665544000g",
			want:  false,
		},
		{
			name:  "empty string",
			input: "",
			want:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ValidateUUIDv4(tt.input)
			if got != tt.want {
				t.Errorf("ValidateUUIDv4(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}

func TestExtractCompletionUUID(t *testing.T) {
	tests := []struct {
		name       string
		output     string
		wantUUID   string
		wantFound  bool
	}{
		{
			name:      "valid marker with UUID",
			output:    "Task completed successfully.\nTASK_COMPLETION_UUID: 550e8400-e29b-41d4-a716-446655440000\n",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "valid marker with UUID (no spaces)",
			output:    "TASK_COMPLETION_UUID:550e8400-e29b-41d4-a716-446655440000",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "valid marker with multiple spaces",
			output:    "TASK_COMPLETION_UUID:    550e8400-e29b-41d4-a716-446655440000",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "valid marker case insensitive",
			output:    "task_completion_uuid: 550e8400-e29b-41d4-a716-446655440000",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "UUID uppercase",
			output:    "TASK_COMPLETION_UUID: 550E8400-E29B-41D4-A716-446655440000",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "marker in middle of output",
			output:    "Starting task...\nProcessing...\nTASK_COMPLETION_UUID: 550e8400-e29b-41d4-a716-446655440000\nAll done.",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "first marker when multiple exist",
			output:    "TASK_COMPLETION_UUID: 550e8400-e29b-41d4-a716-446655440000\nTASK_COMPLETION_UUID: 123e4567-e89b-42d3-a456-426614174000",
			wantUUID:  "550e8400-e29b-41d4-a716-446655440000",
			wantFound: true,
		},
		{
			name:      "no marker",
			output:    "Task completed without marker.",
			wantUUID:  "",
			wantFound: false,
		},
		{
			name:      "marker with invalid UUID (wrong version)",
			output:    "TASK_COMPLETION_UUID: 550e8400-e29b-11d4-a716-446655440000",
			wantUUID:  "",
			wantFound: false,
		},
		{
			name:      "marker with invalid UUID (wrong variant)",
			output:    "TASK_COMPLETION_UUID: 550e8400-e29b-41d4-c716-446655440000",
			wantUUID:  "",
			wantFound: false,
		},
		{
			name:      "marker with malformed UUID",
			output:    "TASK_COMPLETION_UUID: not-a-valid-uuid",
			wantUUID:  "",
			wantFound: false,
		},
		{
			name:      "empty output",
			output:    "",
			wantUUID:  "",
			wantFound: false,
		},
		{
			name:      "marker without UUID",
			output:    "TASK_COMPLETION_UUID:",
			wantUUID:  "",
			wantFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotUUID, gotFound := ExtractCompletionUUID(tt.output)
			if gotUUID != tt.wantUUID {
				t.Errorf("ExtractCompletionUUID() UUID = %q, want %q", gotUUID, tt.wantUUID)
			}
			if gotFound != tt.wantFound {
				t.Errorf("ExtractCompletionUUID() found = %v, want %v", gotFound, tt.wantFound)
			}
		})
	}
}

func TestGenerateAndValidate(t *testing.T) {
	// 生成した UUID が必ず検証をパスすることを確認
	for i := 0; i < 100; i++ {
		uuid := GenerateTaskUUID()
		if !ValidateUUIDv4(uuid) {
			t.Errorf("iteration %d: generated UUID %s failed validation", i, uuid)
		}
	}
}

func TestExtractGeneratedUUID(t *testing.T) {
	// 生成した UUID をマーカー付き出力から抽出できることを確認
	uuid := GenerateTaskUUID()
	output := "Task result\nTASK_COMPLETION_UUID: " + uuid + "\nEnd"

	extracted, found := ExtractCompletionUUID(output)
	if !found {
		t.Errorf("failed to extract generated UUID from output")
	}
	if extracted != strings.ToLower(uuid) {
		t.Errorf("extracted UUID %q != original UUID %q", extracted, strings.ToLower(uuid))
	}
}
